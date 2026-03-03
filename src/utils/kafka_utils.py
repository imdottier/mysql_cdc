import logging

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

from src.utils.debezium_utils import process_debezium_batch


def process_kafka_topics(
    catalog: str,
    spark: SparkSession,
    kafka_servers: str,
    topic_prefix: str,
    table_schema: str,
    table_dict: dict,
    checkpoint_base_dir: str,
):
    """Process 1 Kafka topic for each table in the table dict"""
    logging.info(f"Processing {len(table_dict)} tables in schema: {table_schema}")
    queries = []

    try:
        for idx, (table_name, pk_columns) in enumerate(table_dict.items()):
            logging.info(
                f"[{idx + 1}/{len(table_dict)}] Processing table: {table_name} with PK columns: {pk_columns}"
            )

            checkpoint_location = f"{checkpoint_base_dir}/{table_schema}/{table_name}"

            streaming_df = (
                spark.readStream.format("kafka")
                .option("kafka.bootstrap.servers", kafka_servers)
                .option("subscribe", f"{topic_prefix}.{table_schema}.{table_name}")
                .option("startingOffsets", "earliest")
                .option("failOnDataLoss", "false")
                .option("kafka.session.timeout.ms", "60000")
                .option("kafka.request.timeout.ms", "70000")
                .option("kafka.metadata.max.age.ms", "10000")
                .load()
                .selectExpr("CAST(key AS STRING)", "CAST(value AS STRING)", "topic")
            )

            query = (
                streaming_df.writeStream.format("console")
                .foreachBatch(
                    lambda df, epoch_id, ts=table_schema, tn=table_name, pk=pk_columns: process_debezium_batch(
                        catalog=catalog,
                        batch_df=df,
                        batch_id=epoch_id,
                        topic_prefix=topic_prefix,
                        table_schema=ts,
                        table_name=tn,
                        pk_columns=pk,
                    )
                )
                .option("checkpointLocation", checkpoint_location)
                .start()
            )

            logging.info(
                f"[{idx + 1}/{len(table_dict)}] Streaming started for table: {table_name}..."
            )

            queries.append(query)

        logging.info(f"All streaming queries started for schema: {table_schema}.")
        return queries
    except Exception as e:
        logging.error(
            f"Error processing Kafka topics for schema {table_schema}: {str(e)}"
        )
        raise


def process_kafka_topics_unified(
    spark, kafka_servers, topic_prefix, table_schema, table_dict
):
    """Process all tables in a single topic"""
    topic_list = [f"{topic_prefix}.{table_schema}.{t}" for t in table_dict.keys()]
    topic_list_str = ",".join(topic_list)
    logging.info(f"Subscribing to topics: {topic_list_str}")

    try:
        streaming_df = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", kafka_servers)
            .option("subscribe", topic_list_str)
            .option("startingOffsets", "earliest")
            .option("failOnDataLoss", "false")
            .option("kafka.session.timeout.ms", "60000")
            .option("kafka.request.timeout.ms", "70000")
            .option("kafka.metadata.max.age.ms", "10000")
            .load()
            .selectExpr("CAST(key AS STRING)", "CAST(value AS STRING)", "topic")
        )

        # process each micro-batch
        def _batch_router(batch_df, batch_id):
            # process each table individually
            for idx, (table_name, pk_columns) in enumerate(table_dict.items()):
                logging.info(
                    f"[{idx + 1}/{len(table_dict)}] Processing batch {batch_id} for table: {table_name} with PK columns: {pk_columns}"
                )

                table_topic = f"{topic_prefix}.{table_schema}.{table_name}"

                filtered_df = batch_df.filter(col("topic") == table_topic)

                # process if there are records for this table
                if not filtered_df.isEmpty():
                    process_debezium_batch(
                        batch_df=filtered_df,
                        batch_id=batch_id,
                        topic_prefix=topic_prefix,
                        table_schema=table_schema,
                        table_name=table_name,
                        pk_columns=pk_columns,
                    )

        # Start 1 streaming query
        query = (
            streaming_df.writeStream.foreachBatch(
                lambda df, epoch_id: _batch_router(df, epoch_id)
            )
            .option(
                "checkpointLocation",
                f"s3a://warehouse/checkpoints/{table_schema}/unified_sync",
            )
            .start()
        )

        return query
    except Exception as e:
        logging.error(
            f"Error processing Kafka topics for schema {table_schema}: {str(e)}"
        )
        raise
