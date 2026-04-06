import logging
from typing import Callable

from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    arrays_zip,
    col,
    concat_ws,
    explode,
    expr,
    from_xml,
    to_timestamp,
    to_utc_timestamp,
)

from src.utils.config import CONFIG


def generate_t24_schema(column_mapping: dict) -> str:
    ddl_fields = []

    for target_name, source_path in column_mapping.items():
        if source_path == "row._id":
            continue

        if ".m.s" in source_path:
            # Example: "c9.m.s" handles the Sub-Value array
            c_tag = source_path.split(".")[0]
            ddl_fields.append(f"{c_tag} STRUCT<m: ARRAY<STRUCT<s: ARRAY<STRING>>>>")

        elif ".m" in source_path:
            # Example: "c4.m" handles the Multi-Value array
            c_tag = source_path.split(".")[0]
            ddl_fields.append(f"{c_tag} STRUCT<m: ARRAY<STRING>>")

        else:
            # Standard Top-Level column
            ddl_fields.append(f"{source_path} STRING")

    unique_ddl = list(set(ddl_fields))

    return ",\n".join(unique_ddl)


def transform_eb_contract_balance(eb_contract_balance_df: DataFrame) -> DataFrame:
    """Transforms the raw eb_contract_balance DataFrame with XML strings into
    a structured DataFrame of transactions.
    """
    logging.info("Transforming eb_contract_balance batch into transactions...")

    try:
        eb_contract_balance_config = next(
            (
                table
                for table in CONFIG["mysql"]["tables"]
                if table["name"] == "eb_contract_balance"
            ),
            None,
        )
        # xml_schema = eb_contract_balance_config["xml_schema"]
        eb_contract_balance_config["primary_keys"]
        column_mapping = eb_contract_balance_config["column_mapping"]
        xml_schema = generate_t24_schema(eb_contract_balance_config["column_mapping"])

        # parse the XML string in the 'value' column using the provided schema
        parsed_df = (
            eb_contract_balance_df.withColumn(
                "parsed_value",
                from_xml(
                    "xml_payload",
                    xml_schema,
                ),
            )
            .select("*", "parsed_value.*")
            .drop("parsed_value")
        )

        # mapping looks like "statement_date": "c1"
        alias_exprs = [
            expr(source_path).alias(target_name)
            for target_name, source_path in column_mapping.items()
        ]
        aliased_df = parsed_df.select("account_id", *alias_exprs, "ts_ms")

        # identify which columns are related to transactions based on the mapping
        transaction_columns = [
            target_name
            for target_name, source_path in column_mapping.items()
            if ".m" in source_path
        ]

        # zip the transaction-related columns into a single array
        zipped_df = aliased_df.withColumn(
            "zipped",
            arrays_zip(*[col(name).alias(name) for name in transaction_columns]),
        ).drop(*transaction_columns)

        # explode each account statement into multiple rows, one per transaction
        exploded_df = (
            zipped_df.withColumn("tx", explode(col("zipped")))
            .select("*", col("tx.*"))
            .drop("zipped", "tx")
        )

        # # rename columns according to config mapping
        # select_exprs = [
        #     col(source_path).alias(target_name)
        #     for source_path, target_name in column_mapping.items()
        # ]
        # renamed_df = exploded_df.select(*select_exprs, "ts_ms")

        transformed_df = exploded_df.withColumn(
            "transaction_ts_utc",
            to_utc_timestamp(
                to_timestamp(
                    concat_ws(" ", col("statement_date"), col("transaction_time")),
                    "yyyy-MM-dd HH:mm:ss",
                ),
                "Asia/Ho_Chi_Minh",
            ),
        )
        transformed_df = transformed_df.drop("statement_date", "transaction_time")

        # Let the config mapping handle renaming
        transformed_df = (
            transformed_df.withColumn(
                "opening_balance_amount", col("opening_balance_amount").cast("double")
            )
            .withColumn(
                "reported_closing_balance_amount",
                col("reported_closing_balance_amount").cast("double"),
            )
            .withColumn("transaction_amount", col("transaction_amount").cast("double"))
        )

        return transformed_df

    except Exception as e:
        logging.error(f"Error transforming eb_contract_balance batch: {str(e)}")
        raise


table_schema = CONFIG["mysql"]["schema"]
table_name = "eb_contract_balance"
TABLE_TRANSFORMS: dict[tuple[str, str], Callable[[DataFrame], DataFrame]] = {
    (table_schema, table_name): transform_eb_contract_balance,
}
