import logging

from src.utils.config import CONFIG
from src.utils.kafka_utils import process_kafka_topics
from src.utils.logging_utils import setup_logging
from src.utils.spark_session import get_spark_session


def main():
    # 1. Extract configs
    kafka_servers = CONFIG["kafka"]["servers"]
    topic_prefix = CONFIG["kafka"]["topic_prefix"]
    checkpoint_base_path = CONFIG["kafka"]["checkpoint_base_path"]

    spark_config = CONFIG["spark"]

    iceberg_catalog = CONFIG["iceberg"]["catalog"]

    schema = CONFIG["mysql"]["schema"]
    tables = CONFIG["mysql"]["tables"]
    table_dict = {}

    for table in tables:
        table_name = table["name"]
        pk_columns = table["primary_keys"]
        table_dict[table_name] = pk_columns

    # 2. Init Spark and logging
    logger = setup_logging()  # noqa: F841
    spark = get_spark_session(spark_config=spark_config)

    # 3. Execute streaming
    queries = process_kafka_topics(  # noqa: F841
        catalog=iceberg_catalog,
        spark=spark,
        kafka_servers=kafka_servers,
        topic_prefix=topic_prefix,
        table_schema=schema,
        table_dict=table_dict,
        checkpoint_base_dir=checkpoint_base_path,  # Use local checkpoint for testing
    )

    logging.info("Kafka streaming process started for all tables.")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()

# Connector configuration for MySQL using Debezium
# curl -i -X POST -H "Accept:application/json" -H "Content-Type:application/json" localhost:8083/connectors/ -d '{
#     "name": "mysql-hr-connector",
#     "config": {
#         "connector.class": "io.debezium.connector.mysql.MySqlConnector",
#         "tasks.max": "1",
#         "database.hostname": "node1",
#         "database.port": "3306",
#         "database.user": "dbz",
#         "database.password": "dbz",
# 		"database.server.id": "184054",
# 		"database.server.name": "mysql_hr",
# 		"database.include.list": "hr",

# 		"topic.prefix": "mysql_hr",

#         "schema.history.internal.kafka.bootstrap.servers": "node1:9092,node2:9092,node3:9092,node4:9092",
#         "schema.history.internal.kafka.topic": "schema-changes.mysql_hr",

# 		"include.schema.changes": "true",
# 		"retention.ms": "2592000",
# 		"snapshot.mode": "initial"
#     }
# }'
