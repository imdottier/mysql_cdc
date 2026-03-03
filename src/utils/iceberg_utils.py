import logging

from pyspark.sql.functions import coalesce, col, row_number
from pyspark.sql.window import Window


def merge_to_iceberg(batch_df, batch_id, table_schema, table_name, pk_columns):
    """
    Merges a batch DataFrame into an Iceberg table with upsert and delete operations.
    """
    logging.info(
        f"Preparing to merge batch {batch_id} into Iceberg table {table_schema}.{table_name}..."
    )

    try:
        session = batch_df.sparkSession
        target_table = f"iceberg_lab.{table_schema}.{table_name}"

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
