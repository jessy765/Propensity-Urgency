"""
fm1/client_matcher.py
---------------------
FM1 Step 1 - GCI 3-Step Filter

Determines whether a prospect is already covered by an existing client
relationship, using a strict GCI-based filtering approach (no fuzzy matching).

The client list is derived from lead_master itself: all rows where
gci_number IS NOT NULL are treated as the existing-client population.

GCI 2-Step Filter Logic:
  Step 1: GCI Presence Check
          Join prospect GCI to the client list.
          • No GCI match -> KEEP (prospect is not a known client)
          • GCI match found -> proceed to Step 2

  Step 2: PCO (Primary Client Officer) Check
          Examine the PCO field on the matched client record.
          • PCO is populated AND not "default" -> EXCLUDE (reason: PCO_COVERED)
          • PCO is NULL / empty / "default" -> KEEP
"""

import logging

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, StringType

from core.base_filter import FilterReason

logger = logging.getLogger(__name__)


# -------------------------------------------------------------------------
# Helpers
# -------------------------------------------------------------------------


# -------------------------------------------------------------------------
# Main function
# -------------------------------------------------------------------------

def match_existing_clients(
    spark: SparkSession,
    prospect_df: DataFrame,
    client_df: DataFrame,
    fm1_config: dict,
) -> tuple:
    """
    Apply the GCI 3-step filter to identify prospects that are already
    covered by an existing client relationship.

    Parameters
    ----------
    spark       : Active SparkSession.
    prospect_df : READY prospects not yet filtered.
    client_df   : Existing-client rows from lead_master (gci_number,
                  prospect_pco).
    fm1_config  : FM1 section from config.yaml (currently unused;
                  retained for interface compatibility).

    Returns
    -------
    (filtered_df, clean_df)
        filtered_df : Prospects excluded by the GCI 3-step filter.
        clean_df    : Prospects that passed (retained for downstream processing).
    """
    prospect_count = prospect_df.count()
    client_count = client_df.count()
    logger.info(
        "GCI 3-step filter started | prospects=%d | clients=%d",
        prospect_count, client_count,
    )

    # --- Step 1: GCI Presence Check ----------------------------------
    # Prepare client-side columns with unique aliases to avoid collisions
    c_df = client_df.select(
        F.col("gci_number").alias("_c_gci"),
        F.col("prospect_pco").alias("_c_pco"),
    )

    # Left join prospects to clients on GCI
    joined = prospect_df.join(
        c_df,
        on=(F.col("gci_number") == F.col("_c_gci"))
        & F.col("gci_number").isNotNull()
        & F.col("_c_gci").isNotNull(),
        how="left",
    )

    _drop_cols = ["_c_gci", "_c_pco"]

    gci_matched = joined.filter(F.col("_c_gci").isNotNull())
    no_gci_match = joined.filter(F.col("_c_gci").isNull())

    gci_match_count = gci_matched.count()
    logger.info("Step 1: %d prospect(s) matched by GCI", gci_match_count)

    if gci_match_count == 0:
        # No GCI matches at all -> everything is clean
        clean_df = no_gci_match.drop(*_drop_cols)
        filtered_df = spark.createDataFrame([], prospect_df.schema)
        logger.info("GCI 3-step filter complete | filtered=0 | retained=%d", clean_df.count())
        return filtered_df, clean_df

    # --- Step 2: PCO Check --------------------------------------------
    # PCO populated and not "default" -> EXCLUDE (PCO_COVERED)
    # PCO is null / empty / "default" -> KEEP
    pco_populated = (
        F.col("_c_pco").isNotNull()
        & (F.trim(F.col("_c_pco")) != F.lit(""))
        & (F.lower(F.trim(F.col("_c_pco"))) != F.lit("default"))
    )

    step2_filtered = gci_matched.filter(pco_populated)
    step2_clean = gci_matched.filter(~pco_populated)

    step2_filtered_count = step2_filtered.count()
    step2_clean_count = step2_clean.count()
    logger.info(
        "Step 2: PCO populated->%d (filtered) | PCO null/empty/default->%d (kept)",
        step2_filtered_count, step2_clean_count,
    )

    # --- Assemble results --------------------------------------------
    # Filtered: Step 2 (PCO_COVERED)
    filtered_df = (
        step2_filtered
        .withColumn("prospect_filtered", F.lit(True).cast(BooleanType()))
        .withColumn("filtered_reason", F.lit(FilterReason.PCO_COVERED).cast(StringType()))
        .drop(*_drop_cols)
    )

    # Clean: no GCI match + Step 2 clean
    clean_no_gci = no_gci_match.drop(*_drop_cols)
    clean_step2 = step2_clean.drop(*_drop_cols)
    clean_df = clean_no_gci.unionByName(clean_step2)

    filtered_count = filtered_df.count()
    clean_count = clean_df.count()
    logger.info(
        "GCI 2-step filter complete | filtered=%d (pco_covered=%d) | retained=%d",
        filtered_count, step2_filtered_count, clean_count,
    )

    return filtered_df, clean_df