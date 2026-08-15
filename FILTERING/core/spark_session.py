"""
core/spark_session.py
---------------------
SparkSession factory. Single entry point for all Spark initialization so that
connection settings live in config.yaml, not scattered across the codebase.
"""

import logging

from pyspark.sql import SparkSession

logger = logging.getLogger(__name__)


def create_spark_session(config: dict) -> SparkSession:
    """
    Build and return a SparkSession for the Filter & Match pipeline.

    Local development : spark.master = "local[*]" (set in config.yaml)
    Production (YARN)  : spark.master = "yarn"
    Hive metastore     : resolved from cluster defaults via enableHiveSupport()
    """
    spark_cfg = config["spark"]

    app_name = spark_cfg["app_name"]
    master = spark_cfg["master"]

    logger.info("Initializing SparkSession | app=%s | master=%s", app_name, master)

    try:
        spark = (
            SparkSession.builder
            .appName(app_name)
            .master(master)
            .config("spark.executor.memory", spark_cfg.get("executor_memory", "8g"))
            .config("spark.executor.cores", str(spark_cfg.get("executor_cores", "10")))
            .config("spark.sql.adaptive.enabled", "true")
            .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
            .config("spark.sql.shuffle.partitions", "200")
            .config("spark.sql.crossJoin.enabled", "true")  # Required for FM1
            .enableHiveSupport()
            .getOrCreate()
        )

        spark.sparkContext.setLogLevel(spark_cfg.get("log_level", "WARN"))
        logger.info("SparkSession ready | Spark version=%s", spark.version)
        return spark

    except Exception as exc:
        logger.exception("SparkSession creation failed: %s", exc)
        raise