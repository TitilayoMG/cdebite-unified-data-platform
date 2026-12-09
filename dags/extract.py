

import json
import time

from pathlib import Path
from datetime import datetime, timezone

import pandas as pd
import io
import pyarrow as pa
import pyarrow.parquet as pq

from services.postgres_connector import get_logger, get_ssm_credentials, get_postgres_connection, extract_table, create_table_metrics, upload_to_s3

logger = get_logger("extraction")

def run_extraction():

    start_time = time.perf_counter()

    ingestion_timestamp = datetime.now(
        timezone.utc
    ).strftime("%Y%m%dT%H%M%SZ")

    logger.info("=" * 60)
    logger.info("STARTING POSTGRESQL EXTRACTION")
    logger.info("Ingestion ID: %s", ingestion_timestamp)

    connection = None

    metrics = []
    schema_metadata = {}

    try:

        # 1. Retrieve credentials

        logger.info("STEP 1: Retrieving AWS credentials")

        credentials = get_ssm_credentials()

        # 2. Connect to PostgreSQL

        logger.info("STEP 2: Connecting to PostgreSQL")

        connection = get_postgres_connection(credentials)

        # Use one read-only transaction for the extraction.
        connection.set_session(
            readonly=True,
            isolation_level="REPEATABLE READ"
        )

        # 3. Load table configuration

        PROJECT_ROOT = Path(__file__).resolve().parent.parent
       
        with open(PROJECT_ROOT / "config" / "tables.json") as file:
            config = json.load(file)

        source_config = config["sources"]["postgres"]

        schema = source_config["schema"]
        tables = source_config["tables"]

        logger.info("STEP 3: Tables to extract: %s", list(tables.keys()))

        # 4. Extract each table

        for table, table_config in tables.items():

            table_start = time.perf_counter()
            with connection.cursor() as cursor:
                cursor.execute("SAVEPOINT table_extract")

            try:

                logger.info("-" * 50)
                logger.info("Processing table: %s", table)

                # Get column names from config
                columns = list(table_config["columns"].keys())

                logger.info("Table: %s | Column count: %s", table, len(columns))

                # Extract records using configured columns
                rows = extract_table(
                    connection,
                    table,
                    schema,
                    columns
                )
                df = pd.DataFrame(rows, columns=columns)

                # Add metadata columns
                df["load_time"] = datetime.now(timezone.utc).isoformat()
                df["file_name"] = table

                # Calculate metrics
                row_count = len(df)

                null_counts = {
                    column: int(count)
                    for column, count in
                    df.isna().sum().items()
                }

                duration = time.perf_counter() - table_start

                s3_key, file_size = upload_to_s3(
                    df,
                    table,
                    "cdebite-unified-bucket"
                )

                logger.info("Uploaded %s rows to S3: %s", row_count, s3_key)


                # Save raw data locally

                # output_dir = (
                #     Path("data/raw")
                #     / ingestion_timestamp
                # )

                # output_dir.mkdir(
                #     parents=True,
                #     exist_ok=True
                # )

                # output_file = (
                #     output_dir / f"{table}.parquet"
                # )

                # df.to_parquet(
                #     output_file,
                #     index=False,
                #     compression="snappy"
                # )


                # Collect metrics

                table_metrics = create_table_metrics(
                    table_name=table,
                    row_count=row_count,
                    columns=columns,
                    null_counts=null_counts,
                    duration=duration,
                    file_size=file_size
                )

                metrics.append(table_metrics)

                # Save column metadata

                schema_metadata[table] = {
                    "schema": schema,
                    "columns": columns
                }

                logger.info(
                    "SUCCESS | Table: %s | Rows: %s | Columns: %s",
                    table,
                    row_count,
                    len(columns)
                )

                logger.info(
                    "Duration: %.3fs | Throughput: %.2f rows/sec",
                    duration,
                    table_metrics["rows_per_second"]
                )

                logger.info(
                    "File size: %s bytes",
                    file_size
                )

                logger.info(
                    "Column names: %s",
                    columns
                )

                logger.info(
                    "Null counts: %s",
                    null_counts
                )

                with connection.cursor() as cursor:
                    cursor.execute("RELEASE SAVEPOINT table_extract")

            except Exception:
                with connection.cursor() as cursor:
                    cursor.execute(
                        "ROLLBACK TO SAVEPOINT table_extract"
                    )
                    cursor.execute(
                        "RELEASE SAVEPOINT table_extract"
                    )

                logger.exception(
                    "FAILED to extract table: %s",
                    table
                )

                metrics.append({
                    "table": table,
                    "status": "failed",
                    "error": "Extraction failed; see extraction.log"
                })

        
        # 5. Save reports

        total_duration = time.perf_counter() - start_time

        successful = [
            metric for metric in metrics
            if metric["status"] == "success"
        ]

        failed = [
            metric for metric in metrics
            if metric["status"] == "failed"
        ]

        total_rows = sum(
            metric["row_count"]
            for metric in successful
        )

        

        # 6. Final summary

        logger.info("=" * 60)
        logger.info("EXTRACTION SUMMARY")
        logger.info("=" * 60)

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

        logger.info(
            "Total duration: %.3f seconds",
            total_duration
        )

        logger.info("Extraction completed")

        if failed:
            raise RuntimeError(
                f"{len(failed)} table(s) failed extraction"
            )

    except Exception:
        

        logger.exception(
            "FAILED to extract table: %s",
            table
        )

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


if __name__ == "__main__":

    run_extraction()