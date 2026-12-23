# -------------------------
# Imports: Standard Library
# -------------------------
import json
import time
from pathlib import Path
from datetime import datetime, timezone
import pandas as pd
import logging
import gspread

# -------------------------
# Imports: Airflow
# -------------------------
from airflow.sdk import Variable

# -------------------------
# Custom imports
# -------------------------
from include.s3_connector import (
    get_s3_client,
    list_parquet_files,
    read_parquet_file,
    upload_eventsfiles_to_s3,
    extract_partition_metadata
)

from include.postgres_connector import (
    get_ssm_credentials,
    get_postgres_connection,
    create_table_metrics,
    upload_to_s3,
)

from include.common_utils import (
    get_checkpoint,
    get_watermark,
    save_watermark,
    filter_incremental_data,
    get_latest_watermark,
    extract_postgres_incremental
)

# -------------------------
# Path
# -------------------------
PROJECT_ROOT = Path(__file__).resolve().parent.parent
with open(PROJECT_ROOT / "config" / "tables.json") as file:
    config = json.load(file)

logger = logging.getLogger(__name__)


# -------------------------
# VARIABLES
# -------------------------
DESTINATION_BUCKET = Variable.get("DESTINATION_BUCKET")
DESTINATION_PREFIX = Variable.get("DESTINATION_PREFIX")
SOURCE_BUCKET = Variable.get("SOURCE_BUCKET")


# ------------------------------------------------------------------
# DATA SOURCE:  Postgres Extract
# ------------------------------------------------------------------
def postgres_extraction():
    start_time = time.perf_counter()

    logger.info("=" * 60)
    logger.info("STARTING POSTGRESQL EXTRACTION")

    connection = None
    metrics = []

    try:
        credentials = get_ssm_credentials()
        connection = get_postgres_connection(credentials)

        checkpoint = get_checkpoint(
            DESTINATION_BUCKET
        )

        # Use one read-only transaction for the extraction.
        connection.set_session(readonly=True, isolation_level="REPEATABLE READ")

        source_config = config["sources"]["postgres"]
        schema = source_config["schema"]
        tables = source_config["tables"]

        logger.info("Tables to extract: %s", list(tables.keys()))

        for table, table_config in tables.items():
            table_start = time.perf_counter()
            with connection.cursor() as cursor:
                cursor.execute("SAVEPOINT table_extract")

            try:
                logger.info("Processing table: %s", table)
                columns = table_config["columns"]
                watermark_column = table_config["watermark_column"]

                last_watermark = get_watermark(
                    checkpoint,
                    "postgres",
                    table
                )

                if not isinstance(checkpoint, dict):
                    raise TypeError(
                        f"Expected checkpoint dictionary, got {type(checkpoint).__name__}"
                    )
                                

                df = extract_postgres_incremental(
                    connection=connection,
                    schema=schema,
                    table=table,
                    columns=columns,
                    watermark_column=watermark_column,
                    watermark=last_watermark
                )

                if df.empty:
                    logger.info("No new records for %s", table)
                    continue

                new_watermark = get_latest_watermark(
                    df,
                    watermark_column
                )

                # checkpoint[table] = new_watermark

                # Extract records using configured columns
                # rows = extract_table(connection, table, schema, columns)
                # df = pd.DataFrame(rows, columns=columns)

                # Add metadata columns
                df["load_time"] = datetime.now(timezone.utc).isoformat()
                df["source"] = "postgres"

                logger.info("Table: %s | Column count: %s", table, len(df.columns))
                row_count = len(df)

                load_datetime = datetime.now(timezone.utc)
                load_timestamp = load_datetime.strftime("%Y%m%dT%H%M%S%fZ")

                duration = time.perf_counter() - table_start

                s3_key, file_size = upload_to_s3(
                    df, "postgres", table, DESTINATION_BUCKET, load_timestamp
                )
                logger.info("Uploaded %s rows to S3: %s", row_count, s3_key)

                # Update the specific table's watermark
                if new_watermark is not None:
                    checkpoint.setdefault("postgres", {})
                    checkpoint["postgres"][table] = new_watermark

                    # Save the entire checkpoint dictionary
                    save_watermark(
                        DESTINATION_BUCKET,
                        checkpoint
                    )
                
                # Collect metrics
                table_metrics = create_table_metrics(
                    table, row_count, columns, duration, file_size
                )
                metrics.append(table_metrics)
                with connection.cursor() as cursor:
                    cursor.execute("RELEASE SAVEPOINT table_extract")

            except Exception:
                logger.exception(f"FAILED to extract table: {table}")
                if not connection.closed:
                    connection.rollback()

                metrics.append(
                    {
                        "table": table,
                        "status": "failed",
                        "error": "Extraction failed; see extraction.log",
                    }
                )

        total_duration = time.perf_counter() - start_time

        successful = [metric for metric in metrics if metric["status"] == "success"]
        failed = [metric for metric in metrics if metric["status"] == "failed"]
        total_rows = sum(metric["row_count"] for metric in successful)

        logger.info("=" * 60)
        logger.info("EXTRACTION SUMMARY")

        for metric in metrics:
            logger.info(
                "%s | %s | Rows: %s",
                metric["table"],
                metric["status"],
                metric.get("row_count", 0),
            )

        logger.info("Total rows extracted: %s", total_rows)
        logger.info("Successful tables: %s", len(successful))
        logger.info("Failed tables: %s", len(failed))

        logger.info("Total duration: %.3f seconds", total_duration)
        logger.info("Extraction completed")

        if failed:
            raise RuntimeError(f"{len(failed)} table(s) failed extraction")

    except Exception:
        logger.exception("FAILED to extract table: %s", table)
        metrics.append({"table": table, "status": "failed", "error": str(Exception)})
        raise

    finally:
        if connection:
            connection.rollback()
            connection.close()
            logger.info("PostgreSQL connection closed")


# ------------------------------------------------------------------
# DATA SOURCE:  s3 Extract
# ------------------------------------------------------------------
def events_extraction():
    source_s3_client = get_s3_client()

    source = config["sources"]["s3"]
    entities = source["tables"]
    prefix = source["prefix"]

    successful_files = 0
    total_files = 0

    checkpoint = get_checkpoint(
        DESTINATION_BUCKET
    )
   
    for entity, table_config in entities.items():
        logger.info("Extracting entity: %s", entity)

        watermark_column = table_config["watermark_column"]
        last_watermark = get_watermark(
            checkpoint,
            "events_streams",
            entity
        )

        source_prefix = f"{prefix}{entity}/"
        
        files = list_parquet_files(source_s3_client, SOURCE_BUCKET, source_prefix)
        total_files += len(files)

        latest_watermark = None
        failed_files = False

        logger.info("Found %s Parquet files for %s", len(files), entity)

        for file_number, file_key in enumerate(files, start=1):
            source_key = file_key

            metadata = extract_partition_metadata(source_key)
            filename = metadata["filename"]
            
            load_datetime = datetime.now(timezone.utc)
            load_timestamp = (
                f"{load_datetime.strftime('%Y%m%dT%H%M%S%fZ')}"
                f"_file_{file_number:02d}"
            )
            try:
                parquet_buffer = read_parquet_file(
                    source_s3_client, SOURCE_BUCKET, source_key
                )
                df = pd.read_parquet(parquet_buffer, engine="pyarrow")

                incremental_df = filter_incremental_data(
                    df,
                    watermark_column,
                    last_watermark
                )

                if incremental_df.empty:
                    continue

                file_watermark = get_latest_watermark(
                    incremental_df,
                    watermark_column
                )

                if (
                    latest_watermark is None
                    or file_watermark > latest_watermark
                ):
                    latest_watermark = file_watermark

                
                incremental_df["load_time"] = datetime.now(timezone.utc).isoformat()
                incremental_df["source"] = "s3"

                destination_key, file_size = upload_eventsfiles_to_s3(
                    incremental_df, "events_streams", entity, DESTINATION_BUCKET, load_timestamp, filename  
                )
                successful_files += 1

            except Exception:
                failed_files = True
                logger.exception("Failed to process %s", source_key)
                raise

        if not failed_files and latest_watermark is not None:
            checkpoint.setdefault("events_streams", {})
            checkpoint["events_streams"][entity] = latest_watermark

            # Save the entire checkpoint dictionary
            save_watermark(
                DESTINATION_BUCKET,
                checkpoint
            )

        elif failed_files:
            logger.warning(
                "Watermark not updated for %s because files failed",
                entity
            )

        else:
            logger.info("No new records for %s", entity)



# ------------------------------------------------------------------
# DATA SOURCE:  Spreadsheets Extract
# ------------------------------------------------------------------

# Spreadsheet Configuration
PROJECT_ROOT = Path(__file__).resolve().parent.parent
SERVICE_ACCOUNT_FILE = PROJECT_ROOT / "credentials" / "google-service-account.json"


def spreadsheets_extraction():
    client = gspread.service_account(filename=str(SERVICE_ACCOUNT_FILE))
    files = client.list_spreadsheet_files()
    logger.info(f"Found {len(files)} spreadsheet")
    source = "google_api"
    tables = config["sources"]["google_api"]["tables"]

    for table_name in tables:
        spreadsheet = next((file for file in files if file["name"] == table_name), None)

        if not spreadsheet:
            logger.warning("Spreadsheet not found: %s", table_name)
            continue

        logger.info("=" * 70)
        logger.info("SPREADSHEET: %s", table_name)
        logger.info("SPREADSHEET ID: %s", spreadsheet["id"])

        spreadsheet_data = client.open_by_key(spreadsheet["id"])
        for worksheet in spreadsheet_data.worksheets():
            logger.info("-" * 70)
            logger.info("WORKSHEET: %s", worksheet.title)

            records = worksheet.get_all_values()
            if not records:
                logger.warning("Worksheet is empty: %s", worksheet.title)
                continue

            df = pd.DataFrame(records[1:], columns=records[0])
            df["load_time"] = datetime.now(timezone.utc).isoformat()
            df["source"] = "google_api"

            load_datetime = datetime.now(timezone.utc)
            load_timestamp = load_datetime.strftime("%Y%m%dT%H%M%S%fZ")

            logger.info("Total rows: %s", len(df))
            logger.info("Total columns: %s", len(df.columns))
            logger.info("Column names: %s", df.columns.tolist())

            s3_key, _ = upload_to_s3(
                df, source, table_name, DESTINATION_BUCKET, load_timestamp
            )
            logger.info("Uploaded %s rows to S3: %s", len(records), s3_key)

            logger.info("Successfully inspected: %s", table_name)


# if __name__ == "__main__":
#     # postgres_extraction()
#     # events_extraction()
#     spreadsheets_extract()
