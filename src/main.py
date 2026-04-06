import argparse
import logging

# Import your newly refactored job functions
from src.jobs.ingest_raw_cdc_stream import ingest_raw_cdc_stream
from src.jobs.process_enriched_stream import process_enriched_stream
from src.utils.config import (  # Assuming you have a module that loads your YAML/JSON
    CONFIG,
)
from src.utils.logging_utils import setup_logging
from src.utils.spark_session import get_spark_session


def main():
    # 1. Setup Argument Parsing
    parser = argparse.ArgumentParser(description="Run PySpark Streaming Jobs")
    parser.add_argument(
        "--job",
        type=str,
        choices=["kafka", "spark-streaming", "all"],
        default="all",
        help="Which part of the pipeline to run (default: all)",
    )
    args = parser.parse_args()

    # 2. Initialize Shared Resources ONCE
    setup_logging()
    logging.info(f"Starting pipeline orchestrator with mode: {args.job.upper()}")

    spark = get_spark_session(spark_config=CONFIG["spark"])

    # Keep track of active streams so we can manage them
    active_queries = []

    try:
        # 3. Route based on arguments
        if args.job in ["kafka", "all"]:
            logging.info("Booting up Kafka Ingestion...")
            l1_queries = ingest_raw_cdc_stream(spark, CONFIG)
            active_queries.extend(l1_queries)

        if args.job in ["spark-streaming", "all"]:
            logging.info("Booting up Spark Streaming...")
            l2_query = process_enriched_stream(spark, CONFIG)
            active_queries.append(l2_query)

        # 4. The Global Wait Block
        if not active_queries:
            logging.warning("No streams were started. Exiting.")
            return

        logging.info(
            f"All requested jobs started. Awaiting termination of {len(active_queries)} streams..."
        )

        # This blocks the main thread and keeps the cluster alive until a stream crashes or is killed
        spark.streams.awaitAnyTermination()

    except Exception as e:
        logging.error(f"Pipeline crashed: {e}")
        raise
    finally:
        # Graceful shutdown if needed
        spark.stop()


if __name__ == "__main__":
    main()
