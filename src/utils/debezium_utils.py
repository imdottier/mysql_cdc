import logging

from pyspark.sql import DataFrame
from pyspark.sql.functions import col, explode, from_json, timestamp_millis
from pyspark.sql.types import (
    ArrayType,
    BinaryType,
    BooleanType,
    ByteType,
    DecimalType,
    DoubleType,
    FloatType,
    IntegerType,
    LongType,
    ShortType,
    StringType,
    StructField,
    StructType,
)

from src.utils.iceberg_utils import merge_to_iceberg

# A DML record in Debezium MySQL topic has a "schema" part and a "payload" part
# Schema for Debezium MySQL Connector JSON "schema" part
# "payload" part is dynamic, so it will be defined in a helper func later
# fmt: off
DML_SCHEMA = StructType([
    StructField("schema", StructType([
        StructField("fields", ArrayType(StructType([
            StructField("fields", ArrayType(StructType([
                StructField("type", StringType(), True),
                StructField("optional", BooleanType(), True),
                StructField("name", StringType(), True),
                StructField("version", IntegerType(), True),
                StructField("field", StringType(), True),
                StructField("parameters", StructType([
                    StructField("scale", StringType(), True),
                    StructField("connect.decimal.precision", StringType(), True)
                ]), True),
            ])), True),
            StructField("name", StringType(), True),
            StructField("field", StringType(), True),
        ])), True)
    ]), True),
    StructField("payload", StructType([
        StructField("ts_ms", StringType(), True)
    ]))
])
# fmt: on


# easier to handle data types from debezium than sql
# returns StructType, casts dict
def build_spark_schema_from_debezium(
    json_schema_dict: str,
) -> tuple[StructType, dict, list]:
    """
    Builds a Spark schema from a Debezium JSON schema string.
    """
    try:
        logging.info(json_schema_dict)
        fields = []
        # Need this to cast number back to timestamp/date
        casts = {}

        schema_fields = (
            json_schema_dict.get("fields", [])
            if isinstance(json_schema_dict, dict)
            else json_schema_dict
        )

        for field in schema_fields:
            field_name = field.field
            if not field_name:
                continue

            deb_type = field.type
            deb_name = field.name
            is_nullable = field.optional if field.optional is not None else True

            if deb_name == "io.debezium.time.Date":
                spark_type = IntegerType()
                casts[field_name] = "date"
            elif deb_name == "io.debezium.time.Timestamp":
                spark_type = LongType()
                casts[field_name] = "timestamp"
            elif deb_name == "org.apache.kafka.connect.data.Decimal":
                params = field.parameters

                params_dict = params.asDict()
                scale = int(params_dict.get("scale", 10))
                precision = int(params_dict.get("connect.decimal.precision", 10))
                spark_type = DecimalType(precision, scale)

            # 2. Handle Primitive Types
            elif deb_type == "int8":
                spark_type = ByteType()
            elif deb_type == "int16":
                spark_type = ShortType()
            elif deb_type == "int32":
                spark_type = IntegerType()
            elif deb_type == "int64":
                spark_type = LongType()
            elif deb_type == "float":
                spark_type = FloatType()
            elif deb_type == "double":
                spark_type = DoubleType()
            elif deb_type == "boolean":
                spark_type = BooleanType()
            elif deb_type == "string":
                spark_type = StringType()
            elif deb_type == "bytes":
                spark_type = BinaryType()
            elif deb_type == "struct":
                # Recursive call for nested structs (like 'before' and 'after')
                spark_type = build_spark_schema_from_debezium(field.get("fields", []))
            else:
                # Fallback
                spark_type = StringType()

            fields.append(StructField(field_name, spark_type, is_nullable))

        logging.info(casts)
        return (StructType(fields), casts)
    except Exception as e:
        logging.error(f"Error building Spark schema from Debezium: {str(e)}")
        raise


def apply_debezium_casts(df: DataFrame, casts: dict) -> DataFrame:
    """
    Applies necessary type casts to a DataFrame based on Debezium logical types.
    while preserving the original column order.
    """
    if not casts:
        return df

    select_exprs = []
    for col_name in df.columns:
        cast_type = casts.get(col_name)

        if cast_type == "date":
            select_exprs.append(
                timestamp_millis(col(col_name)).cast("date").alias(col_name)
            )
        elif cast_type == "timestamp":
            select_exprs.append(
                (col(col_name) / 1000).cast("timestamp").alias(col_name)
            )
        else:
            select_exprs.append(col_name)

    return df.select(*select_exprs)


def get_dml_payload_schema(final_schema: StructType) -> StructType:
    """
    Constructs the DML payload schema based on the extracted 'after' schema.
    """
    return StructType(
        [
            StructField(
                "payload",
                StructType(
                    [
                        StructField("before", final_schema, True),  # old data
                        StructField("after", final_schema, True),  # new data
                        StructField(
                            "transaction",
                            StructType(
                                [
                                    StructField("id", StringType(), True),
                                    StructField("total_order", LongType(), True),
                                    StructField(
                                        "data_collection_order", LongType(), True
                                    ),
                                ]
                            ),
                            True,
                        ),
                        StructField("op", StringType(), True),
                        StructField("ts_ms", StringType(), True),
                    ]
                ),
            )
        ]
    )


def process_debezium_batch(
    catalog: str,
    batch_df: DataFrame,
    batch_id: int,
    topic_prefix: str,
    table_schema: str,
    table_name: str,
    pk_columns: list,
):
    """
    Wrapper function to merge a batch DataFrame into an Iceberg table.
    """
    logging.info(
        f"Processing batch {batch_id} for table {table_schema}.{table_name} with PK columns: {pk_columns}..."
    )

    try:
        pk_columns = [col.lower() for col in pk_columns]

        session = batch_df.sparkSession
        target_table = f"{catalog}.{table_schema}.{table_name}"

        dml_df = batch_df.filter(
            col("topic") == f"{topic_prefix}.{table_schema}.{table_name}"
        )

        if not dml_df.head(1):
            logging.info(f"No DML records found for batch {batch_id}. Skipping...")
            return

        # 1. Extract Schema from the last record
        logging.info(f"Extracting schema for batch {batch_id}...")

        # extract the 'after' schema from the DML data
        after_schema_df = (
            dml_df.select(
                from_json(col("value").cast("string"), DML_SCHEMA).alias("data")
            )
            .select(
                explode(col("data.schema.fields")).alias("field_struct"),
                col("data.payload.ts_ms").alias("TS_MS"),
            )
            .filter(col("field_struct.field") == "after")
        )

        # get the latest schema then convert to dict
        last_row = after_schema_df.orderBy(col("TS_MS").desc()).first()
        json_schema_dict = last_row.field_struct.asDict()

        # rebuild schema from debezium json
        final_schema, casts = build_spark_schema_from_debezium(
            json_schema_dict=json_schema_dict,
        )

        # 2. Process DML
        logging.info(f"Processing DML for batch {batch_id}...")
        # payload part of the debezium message
        dml_payload = get_dml_payload_schema(final_schema)

        # before pk columns to handle deletes where after is null
        before_pk_exprs = [
            col(f"data.payload.before.{c}").alias(f"before_{c}") for c in pk_columns
        ]
        dml_data_df = dml_df.select(
            from_json(col("value").cast("string"), dml_payload).alias("data")
        ).select(
            *before_pk_exprs,
            col("data.payload.after.*"),
            col("data.payload.transaction.id").alias("TRANSACTION_ID"),
            col("data.payload.op").alias("operation"),
            col("data.payload.ts_ms").alias("TS_MS"),
        )

        # cast type back to date/timestamp if needed
        final_df = apply_debezium_casts(df=dml_data_df, casts=casts)

        # Perform the merge
        merge_to_iceberg(
            batch_df=final_df,
            batch_id=batch_id,
            table_schema=table_schema,
            table_name=table_name,
            pk_columns=pk_columns,
        )

        logging.info(
            f"Batch {batch_id} processing completed for table {table_schema}.{table_name}."
        )

        # Test
        after_table = session.table(target_table)
        logging.info(
            f"Batch {batch_id}: After table {table_name} row count: {after_table.count()}"
        )
        after_table_schema = after_table.schema
        logging.info(
            f"Batch {batch_id}: After table {table_name} col count: {len(after_table_schema.names)}"
        )

        return
    except Exception as e:
        logging.error(
            f"Error processing Debezium batch {batch_id} for table {table_name}: {str(e)}"
        )
        raise
