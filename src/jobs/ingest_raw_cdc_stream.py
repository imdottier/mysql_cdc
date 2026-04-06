import logging

from src.utils.kafka_utils import process_kafka_topics


def ingest_raw_cdc_stream(spark, config):
    """Reads raw CDC events from Kafka topics and writes them to Iceberg tables"""
    # 1. Extract configs
    kafka_servers = config["kafka"]["bootstrap_servers"]
    topic_prefix = config["kafka"]["topic_prefix"]
    checkpoint_base_path = config["kafka"]["checkpoint_base_path"]

    iceberg_catalog = config["iceberg"]["catalog"]

    schema = config["mysql"]["schema"]
    tables = config["mysql"]["tables"]
    table_dict = {}

    for table in tables:
        table_name = table["name"]
        pk_columns = table["primary_keys"]
        target_pk_columns = table.get("target_primary_keys", None)
        target_table_name = table["target_table_name"]
        table_dict[table_name] = {
            "primary_keys": pk_columns,
            "target_table_name": target_table_name,
            "target_primary_keys": target_pk_columns,
        }

    # 2. Execute streaming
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
    return queries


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
