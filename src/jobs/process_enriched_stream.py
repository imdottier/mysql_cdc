import logging

from src.utils.spark_streaming_utils import process_streaming


def process_enriched_stream(spark, config):
    """Processes the enriched streaming data and writes to Iceberg tables"""
    # 1. Extract configs
    checkpoint_base_path = config["spark_streaming"]["checkpoint_base_path"]

    iceberg_catalog = config["iceberg"]["catalog"]
    # should change into source schema later
    source_schema = config["mysql"]["schema"]
    target_schema = config["spark_streaming"]["target_schema"]

    spark_streaming_tables = config["spark_streaming"]["tables"]

    table_name = "current_balance"  # hardcoded for now
    table = next(
        (table for table in spark_streaming_tables if table["name"] == table_name), None
    )
    columns_config = table["columns"] if table else []

    # 2. Execute streaming
    query = process_streaming(
        spark=spark,
        iceberg_catalog=iceberg_catalog,
        source_schema=source_schema,
        target_schema=target_schema,
        table_name=table_name,
        checkpoint_base_dir=checkpoint_base_path,
        columns_config=columns_config,
    )

    logging.info("Spark streaming process started.")
    return query
