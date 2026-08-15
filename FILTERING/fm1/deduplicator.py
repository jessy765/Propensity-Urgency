"""
fm1/deduplicator.py
-------------------
FM1 Step 2 - Exact-Match Deduplication

Detects and suppresses duplicate prospect entries within the current batch
and against recently matched records, using **exact** company-name matching
(case-insensitive, trimmed). No fuzzy / Levenshtein logic.

Deduplication rules (applied in order):
  A. Intra-list duplicates
     Within the current READY prospect list, find records whose normalized
     `name` values are identical (exact match after lower + trim).
     -> Retain the OLDEST record (earliest `submission_date`; ties broken by
        lower `prospect_id`).
     -> Tag all newer duplicates as FILTERED_OUT (reason: INTRA_LIST_DUPLICATE).

  B. Recent-match duplicates (no GCI)
     Among prospects already matched to a BofA entity but not yet assigned a
     GCI, check for exact `name` matches in the current READY batch.
     -> Retain the existing record; tag the new READY prospect as FILTERED_OUT
        (reason: RECENT_MATCH_DUPLICATE).
"""

import logging

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, StringType

from core.base_filter import FilterReason

logger = logging.getLogger(__name__)

# Statuses considered "recently matched but no GCI yet" for Rule B
RECENTLY_MATCHED_STATUSES = ("READY_TO_SCORE", "FILTERED_OUT")


# -------------------------------------------------------------------------
# Helpers
# -------------------------------------------------------------------------

def _normalize_company_name(col):
    """Return a Column expression: lowercase + trimmed version of *col*."""
    return F.lower(F.trim(col))


# -------------------------------------------------------------------------
# Rule A - intra-list deduplication (exact match on name)
# -------------------------------------------------------------------------

def _find_intralib_duplicates(prospect_df: DataFrame) -> DataFrame:
    """
    Return a DataFrame of `prospect_id` values that are later duplicates
    within the current batch, based on exact (normalized) `name`.

    When two or more prospects share the same normalized company name the
    record with the earliest `submission_date` (then lowest `prospect_id`)
    is kept; all others are tagged as duplicates.
    """
    norm_df = prospect_df.withColumn(
        "_norm_cn", _normalize_company_name(F.col("name"))
    )

    a = norm_df.select(
        F.col("prospect_id").alias("a_pid"),
        F.col("submission_date").alias("a_dt"),
        F.col("_norm_cn").alias("a_norm"),
    )
    b = norm_df.select(
        F.col("prospect_id").alias("b_pid"),
        F.col("submission_date").alias("b_dt"),
        F.col("_norm_cn").alias("b_norm"),
    )

    # Inner join on exact normalized name (excluding self-pairs)
    pairs = a.join(b, F.col("a_norm") == F.col("b_norm"), how="inner").filter(
        F.col("a_pid") != F.col("b_pid")
    )

    # A is the "later" duplicate if B was created earlier, or has a lower ID
    later_dup_ids = pairs.filter(
        (F.col("b_dt") < F.col("a_dt"))
        | ((F.col("b_dt") == F.col("a_dt")) & (F.col("b_pid") < F.col("a_pid")))
    ).select(F.col("a_pid").alias("prospect_id")).distinct()

    return later_dup_ids


# -------------------------------------------------------------------------
# Rule B - recent-match duplicates (no GCI)
# -------------------------------------------------------------------------

def _find_recent_match_duplicates(
    spark: SparkSession,
    prospect_df: DataFrame,
    db: str,
    table: str,
) -> DataFrame:
    """
    Cross-check READY prospects against recently matched records (no GCI)
    using exact `name` match.

    Returns prospect_ids from the READY batch that are duplicates of such
    records.
    """
    statuses_csv = ", ".join(f"'{s}'" for s in RECENTLY_MATCHED_STATUSES)
    recent_sql = f"""
        SELECT prospect_id, name
        FROM {db}.{table}
        WHERE status IN ({statuses_csv})
          AND (gci_number IS NULL OR gci_number = '')
    """

    logger.info("Loading recently matched (no-GCI) records for Rule B...")
    try:
        recent_df = spark.sql(recent_sql)
        recent_count = recent_df.count()
        logger.info("Recently matched (no-GCI) records: %d", recent_count)
    except Exception as exc:
        logger.warning("Could not load recent-match records; skipping Rule B. Error: %s", exc)
        return prospect_df.filter(F.lit(False)).select("prospect_id")

    if recent_count == 0:
        logger.info("No recently matched records found; Rule B produces no additional filters.")
        return prospect_df.filter(F.lit(False)).select("prospect_id")

    p_norm = prospect_df.select("prospect_id", "name").withColumn(
        "_p_norm", _normalize_company_name(F.col("name"))
    )
    r_norm = (
        recent_df.select("prospect_id", "name")
        .withColumn("_r_norm", _normalize_company_name(F.col("name")))
        .withColumnRenamed("prospect_id", "r_pid")
        .withColumnRenamed("name", "r_company_name")
    )

    # Inner join on exact normalized name
    matched = p_norm.join(r_norm, F.col("_p_norm") == F.col("_r_norm"), how="inner")

    recent_dup_ids = matched.select("prospect_id").distinct()
    logger.info(
        "Rule B: %d READY prospects match recently matched (no-GCI) records",
        recent_dup_ids.count(),
    )
    return recent_dup_ids


# -------------------------------------------------------------------------
# Public entry point
# -------------------------------------------------------------------------

def find_duplicates(
    spark: SparkSession,
    prospect_df: DataFrame,
    fm1_config: dict,
    db: str,
    table: str,
) -> tuple:
    """
    Identify and tag duplicate prospect records (Rules A and B).

    Parameters
    ----------
    spark       : Active SparkSession.
    prospect_df : Prospects not yet filtered by client matching.
    fm1_config  : FM1 section from config.yaml (currently unused;
                  retained for interface compatibility).
    db, table   : Hive source table coordinates (for Rule B).

    Returns
    -------
    (filtered_df, clean_df)
    """
    input_count = prospect_df.count()
    logger.info("Deduplication started | input_records=%d | exact name match", input_count)

    # Rule A: intra-list duplicates
    logger.info("Rule A: Detecting intra-list duplicates ...")
    intralib_dup_ids = _find_intralib_duplicates(prospect_df)
    intralib_count = intralib_dup_ids.count()
    logger.info("Rule A: %d intra-list duplicate(s) identified", intralib_count)

    # Rule B: recent-match duplicates (no GCI)
    logger.info("Rule B: Cross-checking against recently matched prospects (no GCI) ...")
    recent_dup_ids = _find_recent_match_duplicates(spark, prospect_df, db, table)

    # Union all duplicate prospect_ids
    all_dup_ids = (
        intralib_dup_ids
        .withColumn("_reason", F.lit(FilterReason.INTRA_LIST_DUPLICATE))
        .union(
            recent_dup_ids
            .withColumn("_reason", F.lit(FilterReason.RECENT_MATCH_DUPLICATE))
        )
    )

    # Keep first reason when a prospect matches both rules
    dedup_reasons = all_dup_ids.groupBy("prospect_id").agg(
        F.first("_reason").alias("_dup_reason")
    )

    # Tag filtered records
    result = prospect_df.join(dedup_reasons, on="prospect_id", how="left")

    filtered_df = (
        result.filter(F.col("_dup_reason").isNotNull())
        .withColumn("prospect_filtered", F.lit(True).cast(BooleanType()))
        .withColumn("filtered_reason", F.col("_dup_reason").cast(StringType()))
        .drop("_dup_reason")
    )

    clean_df = (
        result.filter(F.col("_dup_reason").isNull())
        .drop("_dup_reason")
    )

    filtered_count = filtered_df.count()
    clean_count = clean_df.count()

    logger.info(
        "Deduplication complete | filtered=%d (intralib=%d, recent_match=%d) | clean=%d",
        filtered_count, intralib_count, filtered_count - intralib_count, clean_count,
    )

    return filtered_df, clean_df