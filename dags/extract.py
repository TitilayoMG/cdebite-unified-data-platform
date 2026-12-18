
# -------------------------
# Imports: Standard Library
# -------------------------
import json
import time
from pathlib import Path
from datetime import datetime, timezone
import pandas as pd
import logging
import io
import gspread
from airflow.sdk import Variable



# -------------------------
# Custom imports
# -------------------------
from include.s3_connector import (
    get_s3_client,
    list_parquet_files,
    read_parquet_file,
    group_files_by_month,
)

from include.postgres_connector import (
    get_ssm_credentials, 
    get_postgres_connection, 
    extract_table, 
    create_table_metrics, 
    upload_to_s3,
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
# DESTINATION_BUCKET = os.getenv("DESTINATION_BUCKET")
# DESTINATION_PREFIX = os.getenv("DESTINATION_PREFIX")
# SOURCE_BUCKET = os.getenv("SOURCE_BUCKET")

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
    table = "unknown"
    metrics = []

    try:
        credentials = get_ssm_credentials()
        connection = get_postgres_connection(credentials)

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

                # Get column names from config
                columns = table_config["columns"]
                # columns = list(table_config["columns"].keys())

                # Extract records using configured columns
                rows = extract_table(connection, table, schema, columns)
                df = pd.DataFrame(rows, columns=columns)
                source= "postgres"

                # Add metadata columns
                df["load_time"] = datetime.now(timezone.utc).isoformat()
                df["source"] = source

                logger.info("Table: %s | Column count: %s", table, len(df.columns))
                row_count = len(df)

                load_datetime = datetime.now(timezone.utc)
                load_timestamp = load_datetime.strftime("%Y%m%dT%H%M%S%fZ")

                duration = time.perf_counter() - table_start

                s3_key, file_size = upload_to_s3(df, source, table, DESTINATION_BUCKET, load_timestamp)
                logger.info("Uploaded %s rows to S3: %s", row_count, s3_key)

                # Collect metrics
                table_metrics = create_table_metrics(
                    table_name=table,
                    row_count=row_count,
                    columns=columns,
                    duration=duration,
                    file_size=file_size
                )
                metrics.append(table_metrics)
                with connection.cursor() as cursor:
                    cursor.execute("RELEASE SAVEPOINT table_extract")

            except Exception:
                logger.exception(f"FAILED to extract table: {table}")
                if not connection.closed:
                    connection.rollback()
                
                metrics.append({
                    "table": table,
                    "status": "failed",
                    "error": "Extraction failed; see extraction.log"
                })

        total_duration = time.perf_counter() - start_time

        successful = [metric for metric in metrics if metric["status"] == "success"]
        failed = [metric for metric in metrics if metric["status"] == "failed"]
        total_rows = sum(metric["row_count"]
            for metric in successful
        )

        logger.info("=" * 60)
        logger.info("EXTRACTION SUMMARY")

        for metric in metrics:
            logger.info(
                "%s | %s | Rows: %s",
                metric["table"],
                metric["status"],
                metric.get("row_count", 0)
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
        metrics.append({
            "table": table,
            "status": "failed",
            "error": str(Exception)
        })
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
    failed_files = 0
    total_files = 0

    for entity in entities:
        logger.info("Extracting entity: %s", entity)
        source_prefix = f"{prefix}{entity}/"

        files = list_parquet_files(source_s3_client, SOURCE_BUCKET, source_prefix)
        total_files += len(files)

        logger.info("Found %s Parquet files for %s", len(files), entity)
        monthly_files = group_files_by_month(files)

        for (year, month), month_files in sorted(monthly_files.items()):
            month_start = time.perf_counter()
            logger.info(
                "Processing %s | Year: %s | Month: %s | Files: %s",
                entity, year, month, len(month_files)
            )

            for file_number, file_info in enumerate(month_files, start=1):
                source_key = file_info["source_key"]

                load_datetime = datetime.now(timezone.utc)
                # load_timestamp = load_datetime.strftime("%Y%m%dT%H%M%S%fZ")[:-4] + "Z"
                load_timestamp = (
                    f"{load_datetime.strftime('%Y%m%dT%H%M%S%fZ')}"
                    f"_file_{file_number:02d}"
                )
                try:
                    parquet_buffer = read_parquet_file(source_s3_client, SOURCE_BUCKET,source_key)
                    df = pd.read_parquet(parquet_buffer, engine="pyarrow")

                    df["load_time"] = datetime.now(timezone.utc).isoformat()
                    df["source"] = "s3"

                    destination_key, file_size = upload_to_s3(df, "events_streams", entity, DESTINATION_BUCKET, load_timestamp)
                    successful_files += 1

                    # logger.info(
                    #     "Uploaded %s | Size: %s bytes",
                    #     destination_key,
                    #     file_size
                    # )

                except Exception:
                    failed_files += 1
                    logger.exception("Failed to process %s", source_key)

            logger.info(
                "Completed %s | Year: %s | Month: %s | Duration: %.2f seconds",
                entity,
                year,
                month,
                time.perf_counter() - month_start
            )

    logger.info(
        "S3 EXTRACTION SUMMARY | Total: %s | Successful: %s | Failed: %s",
        total_files,
        successful_files,
        failed_files
    )










# ------------------------------------------------------------------
# DATA SOURCE:  Spreadsheets Extract
# ------------------------------------------------------------------

# Spreadsheet Configuration
PROJECT_ROOT = Path(__file__).resolve().parent.parent
SERVICE_ACCOUNT_FILE = (PROJECT_ROOT / "credentials" / "google-service-account.json")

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

            s3_key, _ = upload_to_s3(df, source, table_name, DESTINATION_BUCKET, load_timestamp)
            logger.info("Uploaded %s rows to S3: %s", len(records), s3_key)
            
            logger.info("Successfully inspected: %s", table_name)




# if __name__ == "__main__":
#     # postgres_extraction()
#     # events_extraction()
#     spreadsheets_extract()