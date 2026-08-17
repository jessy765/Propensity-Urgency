"""
fm2/hierarchy_resolver.py
-----------------------
FM2 Step 1: Parent / subsidiary hierarchy resolution.

Logic per FM2 spec:
  Non-US prospects are suppressed immediately (NON_US_SUPRESSED).

  For US subsidiaries (parent_company_name populated and != own name):
    1. Check the parent name against the full lead_master table FIRST.
       • Parent found in lead_master -> suppress subsidiary (SUBSIDIARY_SUPPRESSED).
    2. Otherwise, check the parent name against the current US batch.
       • Parent found in batch -> suppress subsidiary (SUBSIDIARY_SUPPRESSED);
         the parent row already in the batch is retained in resolved_df.
    3. Parent not found anywhere -> retain the subsidiary in resolved_df.

Subsidiary detection: parent_company_name IS NOT NULL and non-empty.
Parent record lookup: match parent_company_name against the 'name' column
                     in the current batch or the full lead_master table
                     (normalized via UPPER + TRIM for case/whitespace tolerance).

Production note: In production, parent entity enrichment comes from D&B Hoovers,
RelPro, and S&P Capital IQ via the Alchemy integration layer. The
parent_company_name field is pre-populated by the upstream data
enrichment pipeline (Research capability).
"""

import logging
import uuid
from datetime import datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, IntegerType, StringType, TimestampType

from core.base_filter import FilterReason

logger = logging.getLogger(__name__)

# Countries whose subsidiaries with US HQ are retained regardless of parent status
FOREIGN_PARENT_RETAIN_COUNTRIES = {
    "United Kingdom", "Germany", "France", "Japan", "China", "Canada",
    "Switzerland", "Netherlands", "Sweden", "Australia", "Singapore",
    "South Korea", "Italy", "Spain", "Brazil",
}


def resolve_hierarchy(
    spark: SparkSession,
    prospect_df: DataFrame,
    fm2_config: dict,
    db: str,
    table: str,
) -> tuple:
    """
    Resolve parent/subsidiary hierarchy for all prospects in the batch.

    Parameters
    ----------
    spark        : Active SparkSession.
    prospect_df  : Prospects passed from FM1 (not yet revenue-checked).
    fm2_config   : FM2 section from config.yaml.
    db, table    : Hive source coordinates for full prospect lookup.

    Returns
    -------
    (resolved_df, new_parent_rows)
        resolved_df     : Original batch with subsidiaries tagged.
        new_parent_rows : New READY rows to INSERT for parents not already in the list.
                          These are passed back to hive_client for separate insertion.
    """
    logger.info("Hierarchy resolution started")

    # -- Split input into US vs non-US ---------------------------------------
    us_prospect_df = prospect_df.filter(
        F.col("prospect_country").isin("United States", "US", "USA")
    )
    non_us_prospect_df = prospect_df.filter(
        ~F.col("prospect_country").isin("United States", "US", "USA")
        | F.col("prospect_country").isNull()
    )

    # Tag all non-US records as suppressed immediately
    supressed_non_us_df = (
        non_us_prospect_df
        .withColumn("prospect_filtered", F.lit(True).cast(BooleanType()))
        .withColumn("filtered_reason", F.lit(FilterReason.NON_US_SUPPRESSED).cast(StringType()))
    )

    if supressed_non_us_df.isEmpty():
        logger.info("No non-US prospects to suppress.")
    else:
        logger.info("Non-US prospects tagged NON_US_SUPRESSED and removed from active flow.")

    # Identify subsidiaries within US prospects only.
    # Self-reference excluded: name must differ from parent_company_name; such
    # records always go to resolved_df.
    subsidiary_df = us_prospect_df.filter(
        F.col("parent_company_name").isNotNull()
        & (F.trim(F.col("parent_company_name")) != "")
        & (F.upper(F.trim(F.col("name"))) != F.upper(F.trim(F.col("parent_company_name"))))
    )

    us_non_sub_df = us_prospect_df.filter(
        F.col("parent_company_name").isNull()
        | (F.trim(F.col("parent_company_name")) == "")
        | (F.upper(F.trim(F.col("name"))) == F.upper(F.trim(F.col("parent_company_name"))))
    )

    if subsidiary_df.isEmpty():
        logger.info("No subsidiaries identified among US prospects.")
    else:
        logger.info("Subsidiaries identified among US prospects.")

    if subsidiary_df.isEmpty():
        logger.info(
            "No subsidiaries found; returning US prospects as resolved and "
            "non-US prospects as suppressed."
        )
        return (
            supressed_non_us_df,
            us_non_sub_df,
            spark.createDataFrame([], prospect_df.schema),
        )

    # -------------------------------------------------------------------------
    # Parent existence check: lead_master FIRST, then the current US batch
    # -------------------------------------------------------------------------
    sub_norm = subsidiary_df.withColumn(
        "_norm_parent_name", F.upper(F.trim(F.col("parent_company_name")))
    )

    # -- Check 1: Parent exists in the full lead_master table -> suppress ------
    parent_in_lead_master_df = spark.createDataFrame([], sub_norm.schema)
    remaining_subs_df = sub_norm

    try:
        full_table_df = spark.sql(f"SELECT * FROM {db}.{table}")
        lead_master_names = (
            full_table_df
            .select(F.upper(F.trim(F.col("name"))).alias("_lm_name"))
            .distinct()
        )

        joined_lm = remaining_subs_df.join(
            lead_master_names,
            F.col("_norm_parent_name") == F.col("_lm_name"),
            how="left",
        )

        parent_in_lead_master_df = (
            joined_lm.filter(F.col("_lm_name").isNotNull()).drop("_lm_name")
        )
        remaining_subs_df = (
            joined_lm.filter(F.col("_lm_name").isNull()).drop("_lm_name")
        )

        if parent_in_lead_master_df.isEmpty():
            logger.info("Parent check: No subsidiary parent matched in lead_master.")
        else:
            logger.info("Parent check: Subsidiary parent(s) matched in lead_master -> suppressed.")
    except Exception as exc:
        logger.warning(
            "Parent check: Could not query lead_master (%s). "
            "Falling back to batch-only check.", exc,
        )

    # -- Check 2: Parent exists in the current US batch -> suppress -----------
    # (The parent row itself is already in the batch and stays in resolved_df)
    parent_names_in_batch = (
        us_prospect_df
        .select(F.upper(F.trim(F.col("name"))).alias("parent_in_batch_name"))
        .distinct()
    )

    joined_batch = remaining_subs_df.join(
        parent_names_in_batch,
        F.col("_norm_parent_name") == F.col("parent_in_batch_name"),
        how="left",
    )

    parent_in_batch_df = (
        joined_batch.filter(F.col("parent_in_batch_name").isNotNull())
        .drop("parent_in_batch_name")
    )
    parent_not_found_df = (
        joined_batch.filter(F.col("parent_in_batch_name").isNull())
        .drop("parent_in_batch_name")
    )

    if parent_in_batch_df.isEmpty():
        logger.info("Parent check: No subsidiary parent matched in current batch.")
    else:
        logger.info(
            "Parent check: Subsidiary parent(s) matched in batch -> suppressed "
            "(parent retained in resolved_df)."
        )

    # -------------------------------------------------------------------------
    # Assemble suppressed + resolved
    # -------------------------------------------------------------------------
    # Suppressed subsidiaries: matched in lead_master OR in the batch
    suppressed_subs_df = (
        parent_in_lead_master_df.unionByName(parent_in_batch_df)
        .drop("_norm_parent_name")
        .withColumn("prospect_filtered", F.lit(True).cast(BooleanType()))
        .withColumn("filtered_reason", F.lit(FilterReason.SUBSIDIARY_SUPPRESSED).cast(StringType()))
    )

    # Fold in the non-US suppressions tagged earlier
    suppressed_df = suppressed_subs_df.unionByName(supressed_non_us_df)

    # Subsidiaries whose parent was not found anywhere -> retained
    retained_subs_df = parent_not_found_df.drop("_norm_parent_name")

    resolved_df = us_non_sub_df.union(retained_subs_df)

    # No parents are raised under the new logic; kept for interface compatibility
    new_parent_rows = spark.createDataFrame([], prospect_df.schema)

    logger.info(
        "Hierarchy resolution complete | suppressed=%s | resolved(US)=%s",
        "none" if suppressed_df.isEmpty() else "present",
        "none" if resolved_df.isEmpty() else "present",
    )

    return suppressed_df, resolved_df, new_parent_rows