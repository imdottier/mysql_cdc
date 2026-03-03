import logging

from pyspark.sql import SparkSession


def get_spark_session(spark_config):
    """Get a SparkSession?"""
    logging.info("Creating SparkSession")
    try:
        spark = SparkSession.builder

        for key, value in spark_config.items():
            if key == "app_name":
                spark = spark.appName(value)
            else:
                spark.config(key, value)

        spark = spark.getOrCreate()

        logging.info("SparkSession created successfully")
        return spark
    except Exception as e:
        logging.error(f"Error creating SparkSession: {e}")
        raise
