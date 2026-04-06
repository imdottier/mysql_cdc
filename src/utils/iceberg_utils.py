import logging

from pyspark.sql import DataFrame
from pyspark.sql.functions import coalesce, col, row_number
from pyspark.sql.window import Window


# Probably need serious refactor later, also change into DataFrame API
def merge_to_iceberg(
    batch_df, batch_id, iceberg_catalog, table_schema, table_name, pk_columns
):
    """
    Merges a batch DataFrame into an Iceberg table with upsert and delete operations.
    """
    logging.info(
        f"Preparing to merge batch {batch_id} into Iceberg table {table_schema}.{table_name}..."
    )

    try:
        session = batch_df.sparkSession
        target_namespace = f"{iceberg_catalog}.{table_schema}"
        target_table = f"{target_namespace}.{table_name}"

        session.sql(f"CREATE NAMESPACE IF NOT EXISTS {target_namespace}")
        # session.sql(f"DROP TABLE IF EXISTS {target_table}")

        # create merge key to handle deletes where after is null
        for pk_col in pk_columns:
            batch_df = batch_df.withColumn(
                f"merge_{pk_col}", coalesce(col(pk_col), col(f"before_{pk_col}"))
            )

        merge_cols = [f"merge_{pk_col}" for pk_col in pk_columns]

        # Dedup on primary key latest changes
        pk_not_null_cond = " AND ".join([f"{col} IS NOT NULL" for col in merge_cols])
        window_spec = Window.partitionBy(*merge_cols).orderBy(col("TS_MS").desc())

        deduped_df = (
            batch_df.filter(pk_not_null_cond)
            .withColumn("rn", row_number().over(window_spec))
            .filter("rn = 1")
        )

        # Prepare columns for final table schema
        ignore_cols = [
            "rn",
            "operation",
            "transaction_id",
            "ts_ms",
            *[f"before_{pk_col.lower()}" for pk_col in pk_columns],
            *merge_cols,
        ]
        data_cols = [
            col.lower()
            for col in deduped_df.columns
            if col.lower() not in [ic for ic in ignore_cols]
        ]

        cols_sql = ", ".join(data_cols)
        src_cols_sql = ", ".join([f"source.{c}" for c in data_cols])

        count = batch_df.groupBy("operation").count().collect()
        count_map = {
            row["operation"] if row["operation"] else "": row["count"] for row in count
        }

        n_inserts = count_map.get("c", 0) + count_map.get("r", 0)
        n_updates = count_map.get("u", 0)
        n_deletes = count_map.get("d", 0)
        logging.info(
            f"Batch {batch_id} summary for table {table_schema}.{table_name}: Inserts={n_inserts}, Updates={n_updates}, Deletes={n_deletes}"
        )

        # Create the target table if it does not exist
        if not session.catalog.tableExists(target_table):
            logging.info(f"Table {target_table} does not exist. Creating...")

            initial_df = deduped_df.filter(
                col("operation").isNotNull() & (col("operation") != "d")
            ).select(*data_cols)

            initial_df.writeTo(target_table).create()

            logging.info(f"Table {target_table} created successfully.")
            return

        logging.info(f"Merging batch {batch_id} into {target_table}...")

        deduped_df.createOrReplaceTempView("batch_updates")

        # Handle ALTER TABLE to add missing columns or drop extra columns
        target_schema = session.table(target_table).schema
        target_col_names = set([c.lower() for c in target_schema.names])

        # Add missing columns
        for col_name in data_cols:
            if col_name.lower() not in target_col_names:
                col_type = deduped_df.schema[col_name].dataType.simpleString()
                logging.info(
                    f"Adding missing column '{col_name}' to target table '{target_table}'..."
                )
                session.sql(f"""
                    ALTER TABLE {target_table}
                    ADD COLUMN {col_name} {col_type}
                """)

        # Drop extra columns
        for col_name in target_col_names:
            if col_name not in data_cols:
                logging.info(
                    f"Dropping extra column '{col_name}' from target table '{target_table}'..."
                )
                session.sql(f"""
                    ALTER TABLE {target_table}
                    DROP COLUMN {col_name}
                """)

        # Join condition
        pk_condition = " AND ".join(
            [f"target.{pk_col} = source.merge_{pk_col}" for pk_col in pk_columns]
        )

        # Perform the MERGE operation
        session.sql(f"""
            MERGE INTO {target_table} AS target
            USING batch_updates AS source
            ON {pk_condition}

            WHEN MATCHED AND source.operation = 'd' THEN DELETE
            WHEN MATCHED AND source.operation = 'u' THEN
                UPDATE SET {', '.join([f'target.{col} = source.{col}' for col in data_cols])}
            WHEN NOT MATCHED AND source.operation != 'd' THEN
                INSERT ({cols_sql}) VALUES ({src_cols_sql})
        """)

        logging.info(f"Batch {batch_id} merged successfully into {target_table}.")
    except Exception as e:
        logging.error(f"Error merging batch {batch_id} into {target_table}: {str(e)}")
        raise


# Also only used in earlier version
def overwrite_account_partition(
    df: DataFrame,
    iceberg_catalog: str,
    table_schema: str,
    table_name: str,
    account_col: str = "account_id",
) -> None:
    """Overwrite all rows for the account_ids present in df in the target Iceberg table.

    Assumes the target table is partitioned by account_id and uses dynamic partition
    overwrite mode so that only partitions present in df are replaced.
    """
    session = df.sparkSession
    target_table = f"{iceberg_catalog}.{table_schema}.{table_name}"

    logging.info(
        f"Overwriting partitions for {table_schema}.{table_name} on {account_col} accounts..."
    )

    try:
        # Create the target table if it does not exist
        if not session.catalog.tableExists(target_table):
            logging.info(f"Table {target_table} does not exist. Creating...")

            df.writeTo(target_table).partitionedBy(account_col).create()

            logging.info(f"Table {target_table} created successfully.")
            return

        # Dynamic partition overwrite: only partitions present in df are replaced
        (
            df.writeTo(target_table)
            .option("overwrite-mode", "dynamic")
            .overwritePartitions()
        )

        logging.info(f"Overwrite completed for {target_table}")

    except Exception as e:
        logging.error(f"Error overwriting partitions in {target_table}: {str(e)}")
        raise


# Same as above
def merge_transactions_to_iceberg(
    batch_df: DataFrame,
    batch_id: int,
    iceberg_catalog: str,
    table_schema: str,
    table_name: str,
    pk_columns: list[str] = ["transaction_id"],
) -> None:
    """Merge transaction data into an Iceberg table."""
    session = batch_df.sparkSession
    target_table = f"{iceberg_catalog}.{table_schema}.{table_name}"

    logging.info(f"Merging transactions into {target_table}...")

    try:
        # Create the target table if it does not exist
        if not session.catalog.tableExists(target_table):
            logging.info(f"Table {target_table} does not exist. Creating...")

            batch_df.writeTo(target_table).create()

            logging.info(f"Table {target_table} created successfully.")
            return

        logging.info(f"Merging batch {batch_id} into {target_table}...")

        batch_df.createOrReplaceTempView("transactions_batch")
        " AND ".join([f"target.{pk_col} = source.{pk_col}" for pk_col in pk_columns])

        merge_sql = f"""
            MERGE INTO {target_table} AS target
            USING transactions_batch AS source
            ON target.transaction_id = source.transaction_id

            WHEN MATCHED
                AND (target.transaction_amount != source.transaction_amount
                OR target.merchant_description != source.merchant_description)
            THEN
                UPDATE SET
                    target.transaction_amount = source.transaction_amount,
                    target.merchant_description = source.merchant_description
            WHEN NOT MATCHED THEN INSERT *
        """
        session.sql(merge_sql)

        logging.info(
            f"Batch {batch_id} merge completed for table {table_schema}.{table_name}."
        )

    except Exception as e:
        logging.error(f"Error merging batch {batch_id} into {target_table}: {str(e)}")
        raise


def append_to_iceberg(
    batch_df: DataFrame,
    batch_id: int,
    iceberg_catalog: str,
    table_schema: str,
    table_name: str,
) -> None:
    session = batch_df.sparkSession
    target_table = f"{iceberg_catalog}.{table_schema}.{table_name}"

    logging.info(f"Appending batch {batch_id} to {target_table}...")

    try:
        if not session.catalog.tableExists(target_table):
            logging.info(f"Table {target_table} does not exist. Creating...")
            batch_df.writeTo(target_table).create()
            logging.info(f"Table {target_table} created successfully.")
            return

        logging.info(f"Appending batch {batch_id} to {target_table}...")
        batch_df.writeTo(target_table).append()
        logging.info(
            f"Batch {batch_id} append completed for table {table_schema}.{table_name}."
        )

    except Exception as e:
        logging.error(f"Error appending batch {batch_id} to {target_table}: {str(e)}")
        raise
