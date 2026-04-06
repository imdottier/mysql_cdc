import logging

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, expr, first, row_number
from pyspark.sql.functions import sum as sf_sum
from pyspark.sql.window import Window

from src.transforms.table_transform import transform_eb_contract_balance


def process_streaming(
    spark: SparkSession,
    iceberg_catalog: str,
    source_schema: str,
    target_schema: str,
    table_name: str,
    checkpoint_base_dir: str,
    columns_config: list[dict],
):
    """ReadStream from 1 Iceberg table and join it with 2 other snapshots.

    source_schema: schema for reading raw/snapshot tables
    target_schema: schema for writing the derived current_balance table
    """
    logging.info("Starting streaming processing...")

    try:
        micro_batch_eb_cb_df = spark.readStream.format("iceberg").load(
            f"{iceberg_catalog}.{source_schema}.eb_contract_balance_raw"
        )

    except Exception as e:
        logging.error(f"Error reading Iceberg tables: {e}")
        raise

    try:
        query = micro_batch_eb_cb_df.writeStream.format("console").foreachBatch(
            lambda df, epoch_id: perform_join_and_write(
                batch_id=epoch_id,
                iceberg_catalog=iceberg_catalog,
                source_schema=source_schema,
                target_schema=target_schema,
                table_name=table_name,
                micro_batch_eb_cb_df=df,
                columns_config=columns_config,
            )
        )

        if checkpoint_base_dir:
            checkpoint_location = f"{checkpoint_base_dir}/{target_schema}/{table_name}"
            query = query.option("checkpointLocation", checkpoint_location)

        query = query.start()

        logging.info("Streaming query started successfully.")
        return query

    except Exception as e:
        logging.error(f"Error processing streaming data: {e}")
        raise


def perform_join_and_write(
    batch_id: int,
    iceberg_catalog: str,
    source_schema: str,
    target_schema: str,
    table_name: str,
    micro_batch_eb_cb_df: DataFrame,
    columns_config: list[dict],
):
    """Perform transformations, joins, and write to Iceberg.

    Splits into a happy path (joined with arrangement) and a dead-letter
    path (missing arrangement), then merges each into its own Iceberg table.
    """
    pk_columns = ["account_id"]
    session = micro_batch_eb_cb_df.sparkSession

    happy_path_table = f"{iceberg_catalog}.{target_schema}.{table_name}"
    dead_letter_table = f"{iceberg_catalog}.{target_schema}.{table_name}_dead_letter"

    try:
        # Read snapshot again every micro batch
        account_df = session.read.format("iceberg").load(
            f"{iceberg_catalog}.{source_schema}.account_raw"
        )
        arrangement_df = session.read.format("iceberg").load(
            f"{iceberg_catalog}.{source_schema}.arrangement_raw"
        )

        # Transform and deduplicate the micro-batch, get distinct account_ids for next step
        transaction_df, distinct_account_ids = _transform_batch(
            micro_batch_eb_cb_df, pk_columns
        )

        transaction_df.show()

        # Union with existing dead letters for rejoin
        unioned_df = _union_with_existing_dead_letter(
            transaction_df,
            dead_letter_table=dead_letter_table,
            distinct_account_ids=distinct_account_ids,
        )

        unioned_df.show()

        # Join with account and arrangement data
        joined_transaction = unioned_df.join(
            account_df,
            "account_id",
            "left",
        ).join(
            arrangement_df,
            "arrangement_id",
            "left",
        )

        joined_transaction.show()

        # Split into happy path and dead letter based on null arrangement_type
        happy_path_df, dead_letter_df = _split_transactions(joined_transaction)

        # Aggregate data
        aggregated_happy_path_df = _aggregate_balances(
            happy_path_df, pk_columns, columns_config
        )

        # Merge happy path to target table
        _merge_target(
            df=aggregated_happy_path_df,
            table_name=happy_path_table,
            pk_columns=["account_id"],
            batch_id=batch_id,
        )

        # And overwrite dead letter table
        transaction_columns = transaction_df.columns
        _overwrite_dlq(
            # only select original transaction columns
            df=dead_letter_df.select(*transaction_columns),
            table_name=dead_letter_table,
            batch_id=batch_id,
        )

    except Exception as e:
        logging.error(f"Error in perform_join_and_write: {e}")
        raise

    # dead_letter_table = (
    #     f"{iceberg_catalog}.{target_schema}.{table_name}_dead_letter"
    # )

    # transaction_union_dead_letter = transaction_df
    # if session.catalog.tableExists(dead_letter_table):
    #     logging.info(f"""
    #         Table {dead_letter_table} exist. Unioning old dead letters
    #         with the new happy path data for {target_table}.
    #     """)
    #     existing_dead_letter_df = session.table(dead_letter_table)

    #     # Only keep dead letter records for accounts that are NOT in the current micro-batch
    #     existing_dead_letter_df = existing_dead_letter_df.join(
    #         distinct_account_ids,
    #         "account_id",
    #         "left_anti",
    #     )
    #     transaction_union_dead_letter = transaction_df.unionByName(existing_dead_letter_df)

    # transaction = transaction_union_dead_letter.alias("transaction")
    # account = account_df.alias("account")
    # arrangement = arrangement_df.alias("arrangement")

    # try:
    #     joined_transaction = transaction.join(
    #         account,
    #         "account_id",
    #         "left",
    #     ).join(
    #         arrangement,
    #         "arrangement_id",
    #         "left",
    #     )

    #     poisoned_account = joined_transaction.filter(
    #         col("arrangement_type").isNull()
    #     ).select("account_id").distinct()

    #     # dead letter should contain all transactions of an account
    #     # even if only 1 transaction has null arrangement_type
    #     dead_letter_df = joined_transaction.join(
    #         poisoned_account,
    #         "account_id",
    #         "left_semi",
    #     )

    #     # happy path should only contain transactions with arrangement_type not null
    #     happy_path_df = joined_transaction.filter(
    #         col("arrangement_type").isNotNull()
    #     )

    #     happy_path_df = happy_path_df.groupBy(*pk_columns).agg(
    #         sf_sum("transaction_amount").alias("total_transaction_amount"),
    #         first("opening_balance_amount").alias("opening_balance_amount"),
    #     ).withColumn(
    #         "calculated_current_balance",
    #         col("opening_balance_amount") + col("total_transaction_amount"),
    #     )

    #     happy_path_df = happy_path_df.selectExpr(*select_exprs)
    # except Exception as e:
    #     logging.error(f"Error performing joins: {e}")
    #     raise

    # try:
    #     # Happy path -> main table with upsert/merge
    #     target_table = f"{iceberg_catalog}.{target_schema}.{table_name}"
    #     _merge_target(happy_path_df, target_table, pk_columns=["account_id"], batch_id=batch_id)

    #     # Dead letters -> separate _dead_letter table
    #     dead_letter_table = (
    #         f"{iceberg_catalog}.{target_schema}.{table_name}_dead_letter"
    #     )
    #     _overwrite_dlq(dead_letter_df, dead_letter_table, batch_id=batch_id)

    # except Exception as e:
    #     logging.error(f"Error writing to Iceberg tables: {e}")
    #     raise


def _transform_batch(df: DataFrame, pk_columns: list[str]):
    """Deduplicates the raw eb_contract_balance stream
    and returns the transformed transaction-level DataFrame."""
    # 1. Transform eb_contract_balance stream to transactions schema
    pk_not_null_cond = f"{pk_columns[0]} IS NOT NULL"  # since there's just 1
    window_spec = Window.partitionBy(pk_columns[0]).orderBy(col("TS_MS").desc())

    deduped_df = (
        df.filter(pk_not_null_cond)
        .withColumn("rn", row_number().over(window_spec))
        .filter("rn = 1")
        .drop("rn")
    )

    distinct_account_ids = deduped_df.select("account_id").distinct()

    transaction_df = transform_eb_contract_balance(eb_contract_balance_df=deduped_df)

    return transaction_df, distinct_account_ids


def _union_with_existing_dead_letter(
    transaction_df: DataFrame,
    dead_letter_table: str,
    distinct_account_ids: DataFrame,
):
    """Unions the new happy path transactions with existing dead letters
    Filter out all dead letter txs with account_id in distinct_account_ids."""
    session = transaction_df.sparkSession

    if session.catalog.tableExists(dead_letter_table):
        logging.info(
            f"Scrubbing and Unioning old dead letters from {dead_letter_table}"
        )
        existing_dead_letter_df = session.table(dead_letter_table)

        relevant_dl_df = existing_dead_letter_df.join(
            distinct_account_ids,
            "account_id",
            "left_anti",
        )
        return transaction_df.unionByName(relevant_dl_df)

    return transaction_df


def _split_transactions(
    joined_transaction: DataFrame,
):
    """Splits the joined transaction DataFrame into happy path and dead letter DataFrames."""
    poisoned_account = (
        joined_transaction.filter(col("arrangement_type").isNull())
        .select("account_id")
        .distinct()
    )

    # happy path should only contain transactions with arrangement_type not null
    happy_path_df = joined_transaction.filter(col("arrangement_type").isNotNull())

    # dead letter should contain all transactions of an account
    # even if only 1 transaction has null arrangement_type
    dead_letter_df = joined_transaction.join(
        poisoned_account,
        "account_id",
        "left_semi",
    )

    return happy_path_df, dead_letter_df


def _aggregate_balances(
    df: DataFrame, pk_columns: list[str], columns_config: list[dict]
):
    """Aggregates the happy path DataFrame to 1 row per account with calculated current balance."""
    # cols_to_carry = [
    #     c for c in df.columns
    #     if c not in pk_columns and c != "transaction_amount"
    # ]

    # # Dynamically generate the first() expressions
    # first_exprs = [first(c).alias(c) for c in cols_to_carry]

    # - name: "customer_id"
    # - name: "arrangement_id"
    # - name: "arrangement_type"
    # - name: "open_date"
    #   alias: "arrangement_open_date"
    # - name: "opening_balance_amount"
    #   alias: "opening_balance_amount"
    # - name: "calculated_current_balance"

    select_exprs = []
    agg_exprs = []
    for c in columns_config:
        name = c["name"]
        alias = c.get("alias")

        if name not in pk_columns and name != "calculated_current_balance":
            # let selectExpr handle the aliasing for these columns
            agg_exprs.append(first(name).alias(name))

        if alias:
            select_exprs.append(f"{name} AS {alias}")
        else:
            select_exprs.append(name)

    aggregated_df = (
        df.groupBy(*pk_columns)
        .agg(sf_sum("transaction_amount").alias("total_transaction_amount"), *agg_exprs)
        .withColumn(
            "calculated_current_balance",
            col("opening_balance_amount") + col("total_transaction_amount"),
        )
    )

    return aggregated_df.selectExpr(*select_exprs)


def _merge_target(df: DataFrame, table_name: str, pk_columns: list, batch_id: int):
    """Upserts the aggregated 1-row-per-account balances."""
    if df.isEmpty():
        return

    session = df.sparkSession

    try:
        logging.info(
            f"Merging batch {batch_id} into {table_name} with PK columns: {pk_columns}..."
        )
        if not session.catalog.tableExists(table_name):
            df.writeTo(table_name).using("iceberg").create()
            return

        merge_condition = expr(
            " AND ".join([f"{table_name}.{c} = source.{c}" for c in pk_columns])
        )

        df.alias("source").mergeInto(
            table_name, merge_condition
        ).whenMatched().updateAll().whenNotMatched().insertAll().merge()
        logging.info(f"Batch {batch_id} merged successfully into {table_name}.")
    except Exception as e:
        logging.error(f"Error merging batch {batch_id} into {table_name}: {e}")
        raise


def _overwrite_dlq(df: DataFrame, table_name: str, batch_id: int):
    """Overwrites the raw transactions to avoid primary key duplicate crashes."""
    session = df.sparkSession

    try:
        # if no dead letters just truncate
        if df.isEmpty():
            if session.catalog.tableExists(table_name):
                logging.info(
                    "No dead letters in this batch. Truncating existing dead letter table if it exists."
                )
                session.sql(f"TRUNCATE TABLE {table_name}")
            return

        # else overwrite the whole table
        logging.info(
            f"Overwriting dead letter table {table_name} for batch {batch_id}..."
        )
        df.writeTo(table_name).using("iceberg").createOrReplace()
        logging.info(
            f"Dead letter table {table_name} overwritten successfully for batch {batch_id}."
        )
    except Exception as e:
        logging.error(
            f"Error overwriting dead letter table {table_name} for batch {batch_id}: {e}"
        )
        raise
