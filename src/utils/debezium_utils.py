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

from src.utils.iceberg_utils import append_to_iceberg, merge_to_iceberg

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
) -> tuple[StructType, dict]:
    """Builds a Spark schema from a Debezium JSON schema string."""
    try:
        logging.info(json_schema_dict)
        fields: list[StructField] = []
        casts: dict[str, str] = {}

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
                spark_type, _ = build_spark_schema_from_debezium(
                    field.get("fields", [])
                )
            else:
                spark_type = StringType()

            fields.append(StructField(field_name, spark_type, is_nullable))

        logging.info(casts)
        return StructType(fields), casts
    except Exception as e:
        logging.error(f"Error building Spark schema from Debezium: {str(e)}")
        raise


def _apply_debezium_casts(df: DataFrame, casts: dict) -> DataFrame:
    """Apply necessary type casts to a DataFrame based on Debezium logical types."""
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


def _get_dml_payload_schema(final_schema: StructType) -> StructType:
    """Construct the DML payload schema based on the extracted 'after' schema."""
    # fmt: off
    return StructType([
        StructField("payload", StructType([
            StructField("before", final_schema, True),  # old data
            StructField("after", final_schema, True),   # new data
            StructField("transaction", StructType([
                StructField("id", StringType(), True),
                StructField("total_order", LongType(), True),
                StructField("data_collection_order", LongType(), True),
            ]), True),
            StructField("op", StringType(), True),
            StructField("ts_ms", StringType(), True),
        ]))
    ])
    # fmt: on


def _unwrap_debezium_batch(
    dml_df: DataFrame,
    pk_columns: list[str],
) -> tuple[DataFrame, dict]:
    """Shared logic: extract Debezium schema and unwrap payload
    to get logical source table rows for any DML batch.

    Returning a DataFrame with 'before.{pk}' for merge,
    'after' cols, 'transaction' struct, 'op' and 'ts_ms',
    along with the type casts map
    """
    # 1. Extract schema from the last record of each batch
    logging.info("Extracting schema for current batch...")

    after_schema_df = (
        dml_df.select(from_json(col("value").cast("string"), DML_SCHEMA).alias("data"))
        .select(
            explode(col("data.schema.fields")).alias("field_struct"),
            col("data.payload.ts_ms").alias("TS_MS"),
        )
        .filter(col("field_struct.field") == "after")
    )

    last_row = after_schema_df.orderBy(col("TS_MS").desc()).first()
    if last_row is None:
        raise RuntimeError("No schema information found in Debezium batch")

    json_schema_dict = last_row.field_struct.asDict()

    # rebuild schema from debezium json
    final_schema, casts = build_spark_schema_from_debezium(
        json_schema_dict=json_schema_dict
    )

    # 2. Process DML payload
    logging.info("Unwrapping Debezium payload for current batch...")
    dml_payload = _get_dml_payload_schema(final_schema)

    # convert json into structured DataFrame
    dml_data_df = dml_df.select(
        from_json(col("value").cast("string"), dml_payload).alias("data")
    ).select("data.payload.*")

    # for merge logic
    before_pk_exprs = [col(f"before.{c}").alias(f"before_{c}") for c in pk_columns]
    # select the 'after' fields and before PKs for merge, along with transaction metadata and op type
    dml_data_df = dml_data_df.select(
        *before_pk_exprs,
        col("after.*"),
        # col("transaction.id").alias("database_transaction_id"), # not transaction_id to avoid confusion with iceberg transaction id
        col("op").alias("operation"),
        col("ts_ms").alias("ts_ms"),
    )

    # cast the timestamp and date fields based on debezium logical types
    final_df = _apply_debezium_casts(df=dml_data_df, casts=casts)

    # .select(
    #     *before_pk_exprs,
    #     col("data.payload.after.*"),
    #     col("data.payload.transaction.id").alias("TRANSACTION_ID"),
    #     col("data.payload.op").alias("operation"),
    #     col("data.payload.ts_ms").alias("TS_MS"),
    # )

    # final_df = _apply_debezium_casts(df=dml_data_df, casts=casts)
    return final_df


def process_debezium_batch(
    catalog: str,
    batch_df: DataFrame,
    batch_id: int,
    topic_prefix: str,
    table_schema: str,
    source_table_name: str,  # original table name in MySQL
    target_table_name: str,  # iceberg table name
    pk_columns: list,
):
    """Default path: unwrap Debezium and merge into the same Iceberg table."""
    logging.info(
        f"Batch {batch_id}: Debezium source {table_schema}.{source_table_name} -> "
        f"Iceberg target {table_schema}.{target_table_name} (PK={pk_columns})"
    )

    try:
        pk_columns = [c.lower() for c in pk_columns]

        session = batch_df.sparkSession
        target_table = f"{catalog}.{table_schema}.{target_table_name}"

        dml_df = batch_df.filter(
            col("topic") == f"{topic_prefix}.{table_schema}.{source_table_name}"
        )

        if not dml_df.head(1):
            logging.info(
                f"Batch {batch_id}: no DML records for Debezium source "
                f"{table_schema}.{source_table_name}, skipping."
            )
            return

        # shared code to unwrap Debezium to logical source table rows
        final_df = _unwrap_debezium_batch(dml_df, pk_columns)

        # Perform the merge into the Iceberg target table
        merge_to_iceberg(
            batch_df=final_df,
            batch_id=batch_id,
            iceberg_catalog=catalog,
            table_schema=table_schema,
            table_name=target_table_name,
            pk_columns=pk_columns,
        )

        logging.info(
            f"Batch {batch_id}: merge completed into Iceberg target {target_table}."
        )

        # Optional sanity logging
        after_table = session.table(target_table)
        row_count = after_table.count()
        logging.info(
            f"Batch {batch_id}: Iceberg target {target_table} row count: {row_count}"
        )
        after_table_schema = after_table.schema
        logging.info(
            f"Batch {batch_id}: Iceberg target {target_table} column count: "
            f"{len(after_table_schema.names)}"
        )

    except Exception as e:
        logging.error(
            f"Error processing Debezium batch {batch_id} for source "
            f"{table_schema}.{source_table_name} -> target {table_schema}.{target_table_name}: {e}"
        )
        raise


def process_eb_contract_balance_batch_2(
    catalog: str,
    batch_df: DataFrame,
    batch_id: int,
    topic_prefix: str,
    table_schema: str,
    source_table_name: str,  # original table name in MySQL
    target_table_name: str,  # iceberg table name
) -> None:
    """Special job for eb_contract_balance -> raw snapshot mirror (append-only).

    For each micro-batch, we:
      1. Filter Debezium records for the eb_contract_balance topic.
      2. Reuse the generic Debezium unwrap logic to get logical rows.
      3. Deduplicate on account_id within the batch.
      4. Append the deduped snapshot rows directly into the target Iceberg table.
    """
    topic = f"{topic_prefix}.{table_schema}.{source_table_name}"

    logging.info(
        f"Batch {batch_id}: Debezium source {table_schema}.{source_table_name} -> "
        f"raw snapshot target {table_schema}.{target_table_name}"
    )

    try:
        dml_df = batch_df.filter(col("topic") == topic)
        if not dml_df.head(1):
            logging.info(
                f"Batch {batch_id}: no DML records for Debezium source "
                f"{table_schema}.{source_table_name}, skipping."
            )
            return

        # shared code to unwrap Debezium to logical eb_contract_balance rows
        unwrapped_df = _unwrap_debezium_batch(dml_df, pk_columns=["account_id"])

        # drop fields not needed for downstream mirror
        unwrapped_df = unwrapped_df.drop(
            "before_account_id",
            "database_transaction_id",
            "operation",
        )

        # If the table does not exist yet, create it; otherwise append
        append_to_iceberg(
            batch_df=unwrapped_df,
            batch_id=batch_id,
            iceberg_catalog=catalog,
            table_schema=table_schema,
            table_name=target_table_name,
        )

    except Exception as e:
        logging.error(
            f"Error processing Debezium batch {batch_id} for source "
            f"{table_schema}.{source_table_name} -> raw snapshot target {table_schema}.{target_table_name}: {e}"
        )
        raise
