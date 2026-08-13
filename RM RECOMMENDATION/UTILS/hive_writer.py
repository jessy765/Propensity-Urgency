"""Data writing utilities for the RM Recommendation Engine.

Persists:
    - rm_prospect_fitment: final output (RM-prospect scored pairs)
    - lead_master: status update after processing (READY_PRS_MEM -> READY_PRS_MEM)
    - lead_master: filtered reason when a prospect cannot be processed (e.g. no eligible RMs)

All writes are append-only (INSERT INTO). Consumers use ROW_NUMBER() + hive_sys_dt
to retrieve only the latest record per entity.
"""

import logging
from typing import List

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from utils.config import (
    DATABASE,
    STATUS_FILTERED,
    STATUS_READ,
    STATUS_WRITE,
    TABLE_LEAD_MASTER,
    TABLE_LEAD_MASTER_TEST,
    TABLE_RM_PROSPECT_FITMENT as TABLE_PROSPECT_FITMENT,
    TABLE_RM_PROSPECT_FITMENT_TEST as TABLE_PROSPECT_FITMENT_TEST,
)

logger = logging.getLogger(__name__)


def insert_into_rm_prospect_fitment(df: DataFrame, spark: SparkSession) -> None:
    """INSERT INTO rm_prospect_fitment - Append new records to Hive external table.

    Target: sgs_1h_cmpny.rm_prospect_fitment (external, no ACID/update support)

    Strategy:
        - Always appends (INSERT INTO) - never overwrites or deletes.
        - Each run adds a new batch of records with the current hive_sys_dt.
        - Consumers use ROW_NUMBER() OVER (PARTITION BY PROSPECT_ID, RM_CAI_ID
          ORDER BY hive_sys_dt DESC) to retrieve only the latest records.

    Parameters
    ----------
    df : DataFrame
        Final classified RM-prospect pairs with columns matching the
        rm_prospect_fitment DDL. Should include hive_sys_dt column.
    spark : SparkSession
        Active Spark session.
    """
    full_table = f"{DATABASE}.{TABLE_PROSPECT_FITMENT}"

    (
        df.write
        .mode("append")
        .insertInto(full_table, overwrite=False)
    )


def insert_into_rm_prospect_fitment_test(df: DataFrame, spark: SparkSession) -> None:
    """INSERT INTO rm_prospect_fitment - Append new records to Hive external table.

    Target: sgs_1h_cmpny.rm_prospect_fitment (external, no ACID/update support)

    Strategy:
        - Always appends (INSERT INTO) - never overwrites or deletes.
        - Each run adds a new batch of records with the current hive_sys_dt.
        - Consumers use ROW_NUMBER() OVER (PARTITION BY PROSPECT_ID, RM_CAI_ID
          ORDER BY hive_sys_dt DESC) to retrieve only the latest records.

    Parameters
    ----------
    df : DataFrame
        Final classified RM-prospect pairs with columns matching the
        rm_prospect_fitment DDL. Should include hive_sys_dt column.
    spark : SparkSession
        Active Spark session.
    """
    full_table = f"{DATABASE}.{TABLE_PROSPECT_FITMENT_TEST}"

    (
        df.write
        .mode("append")
        .insertInto(full_table, overwrite=False)
    )


def update_lead_master_status(spark: SparkSession, prospect_ids: List[str]) -> None:
    """INSERT new rows into lead_master marking processed prospects as READY_PRS_MEM.

    Target: sgs_1h_cmpny.lead_master (external, no ACID/update support)

    Strategy:
        - Reads ALL columns of the latest row per PROSPECT_ID from lead_master.
        - Filters to only the processed prospect IDs.
        - Overrides STATUS -> 'READY_PRS_MEM' and hive_sys_dt -> current_timestamp().
        - Appends the new rows back into lead_master.
        - On next run, ROW_NUMBER picks these rows (latest hive_sys_dt) and
          STATUS != 'READY_PRS_MEM' causes them to be excluded.

    Parameters
    ----------
    spark : SparkSession
        Active Spark session.
    prospect_ids : List[str]
        PROSPECT_IDs that were successfully processed in this run.
    """
    if not prospect_ids:
        logger.info("[hive_writer] No prospect IDs to update - skipping lead_master status update.")
        return

    full_table = f"{DATABASE}.{TABLE_LEAD_MASTER}"

    # Read latest row per prospect (all columns) using same dedup pattern
    latest_df = spark.sql(f"""
        SELECT * FROM (
            SELECT *,
                ROW_NUMBER() OVER (PARTITION BY PROSPECT_ID ORDER BY hive_sys_dt DESC) AS rn
            FROM {full_table}
        ) t
        WHERE t.rn = 1 AND t.STATUS = '{STATUS_READ}'
    """)

    # Filter to only the prospects processed in this run
    processed_df = latest_df.filter(F.col("PROSPECT_ID").isin(prospect_ids))

    # Drop the ROW_NUMBER helper column
    processed_df = processed_df.drop("rn")

    # Override STATUS and hive_sys_dt
    updated_df = (
        processed_df
        .withColumn("STATUS", F.lit(STATUS_WRITE))
        .withColumn("hive_sys_dt", F.current_timestamp())
    )

    # Append new status rows into lead_master
    updated_df.write.mode("append").insertInto(full_table, overwrite=False)

    logger.info(
        "[hive_writer] Inserted %d status-update row(s) into %s (STATUS=%s).",
        len(prospect_ids), full_table, STATUS_WRITE,
    )


def update_lead_master_status_test(spark: SparkSession, prospect_ids: List[str]) -> None:
    """INSERT new rows into lead_master marking processed prospects as READY_PRS_MEM.

    Target: sgs_1h_cmpny.lead_master (external, no ACID/update support)

    Strategy:
        - Reads ALL columns of the latest row per PROSPECT_ID from lead_master.
        - Filters to only the processed prospect IDs.
        - Overrides STATUS -> 'READY_PRS_MEM' and hive_sys_dt -> current_timestamp().
        - Appends the new rows back into lead_master.
        - On next run, ROW_NUMBER picks these rows (latest hive_sys_dt) and
          STATUS != 'READY_PRS_MEM' causes them to be excluded.

    Parameters
    ----------
    spark : SparkSession
        Active Spark session.
    prospect_ids : List[str]
        PROSPECT_IDs that were successfully processed in this run.
    """
    if not prospect_ids:
        logger.info("[hive_writer] No prospect IDs to update - skipping lead_master status update.")
        return

    full_table = f"{DATABASE}.{TABLE_LEAD_MASTER_TEST}"

    # Read latest row per prospect (all columns) using same dedup pattern
    latest_df = spark.sql(f"""
        SELECT * FROM (
            SELECT *,
                ROW_NUMBER() OVER (PARTITION BY PROSPECT_ID ORDER BY hive_sys_dt DESC) AS rn
            FROM {full_table}
        ) t
        WHERE t.rn = 1 AND t.STATUS = '{STATUS_READ}'
    """)

    # Filter to only the prospects processed in this run
    processed_df = latest_df.filter(F.col("PROSPECT_ID").isin(prospect_ids))

    # Drop the ROW_NUMBER helper column
    processed_df = processed_df.drop("rn")

    # Override STATUS and hive_sys_dt
    updated_df = (
        processed_df
        .withColumn("STATUS", F.lit(STATUS_WRITE))
        .withColumn("hive_sys_dt", F.current_timestamp())
    )

    # Append new status rows into lead_master
    updated_df.write.mode("append").insertInto(full_table, overwrite=False)

    logger.info(
        "[hive_writer] Inserted %d status-update row(s) into %s (STATUS=%s).",
        len(prospect_ids), full_table, STATUS_WRITE,
    )


def update_lead_master_filtered_reason(
    spark: SparkSession, prospect_ids: List[str], reason: str
) -> None:
    """INSERT new rows into lead_master marking prospects as FILTERED with a reason.

    Target: sgs_1h_cmpny.lead_master (external, no ACID/update support)

    Strategy:
        - Reads ALL columns of the latest row per PROSPECT_ID from lead_master.
        - Filters to only the specified prospect IDs.
        - Overrides STATUS -> 'FILTERED', FILTERED_REASON -> reason,
          hive_sys_dt -> current_timestamp().
        - Appends the new rows back into lead_master.
        - On next run, ROW_NUMBER picks these rows (latest hive_sys_dt) and
          STATUS != 'READY_PRS_MEM' causes them to be excluded.

    Parameters
    ----------
    spark : SparkSession
        Active Spark session.
    prospect_ids : List[str]
        PROSPECT_IDs that could not proceed due to a data issue.
    reason : str
        Human-readable reason for filtering (stored in FILTERED_REASON column).
    """
    if not prospect_ids:
        logger.info("[hive_writer] No prospect IDs to filter - skipping.")
        return

    full_table = f"{DATABASE}.{TABLE_LEAD_MASTER}"

    # Read latest row per prospect (all columns) using same dedup pattern
    latest_df = spark.sql(f"""
        SELECT * FROM (
            SELECT *,
                ROW_NUMBER() OVER (PARTITION BY PROSPECT_ID ORDER BY hive_sys_dt DESC) AS rn
            FROM {full_table}
        ) t
        WHERE t.rn = 1 AND t.STATUS = '{STATUS_READ}'
    """)

    # Filter to only the prospects that need to be marked as filtered
    filtered_df = latest_df.filter(F.col("PROSPECT_ID").isin(prospect_ids))

    # Drop the ROW_NUMBER helper column
    filtered_df = filtered_df.drop("rn")

    # Override STATUS, FILTERED_REASON, and hive_sys_dt
    updated_df = (
        filtered_df
        .withColumn("STATUS", F.lit(STATUS_FILTERED))
        .withColumn("FILTERED_REASON", F.lit(reason))
        .withColumn("hive_sys_dt", F.current_timestamp())
    )

    # Append new filtered rows into lead_master
    updated_df.write.mode("append").insertInto(full_table, overwrite=False)

    logger.info(
        "[hive_writer] Inserted %d filtered row(s) into %s (STATUS=%s, REASON=\"%s\").",
        len(prospect_ids), full_table, STATUS_FILTERED, reason,
    )