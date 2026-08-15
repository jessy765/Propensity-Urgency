"""RM17 - Gearing / Capacity Assessment.

For each eligible RM, calculates their gearing ratio using:

    effective_load = clients + (1/3) * existing_prospects

Where:
    - clients: distinct count from rm_client_mapping
    - existing_prospects: distinct count from rm_prospect_mapping
      (already-assigned prospects from past Salesforce selections)

Classification:
    ratio < 0.75  -> Ideal Fit  (under-geared, capacity available)
    ratio <= 1.25 -> Good Fit   (around target)
    ratio > 1.25  -> Other RM   (over-geared)

Input:
    - eligible_df: eligible RM-prospect pairs (from RM18)
    - rm_client_mapping_df: RM-to-client mapping (for counting clients)
    - rm_prospect_mapping_df: existing RM-to-prospect mapping (for counting prospects)

Output:
    DataFrame with columns:
        PROSPECT_ID, RM_CAI_ID, CAPACITY_CATEGORY, GEARING_DELTA,
        TARGET_GEARING_RATIO, CURRENT_GEARING_RATIO
"""

import logging

import pyspark.sql.functions as F
from pyspark.sql import DataFrame

from utils.config import TARGET_GEARING_RATIO, IDEAL_FIT, GOOD_FIT, OTHER_RMS

logger = logging.getLogger(__name__)


def join_and_classify_gearing_capacity(
    eligible_df: DataFrame,
    rm_client_mapping_df: DataFrame,
    rm_prospect_mapping_df: DataFrame,
) -> DataFrame:
    """SELECT ... CASE WHEN ratio < 0.75 THEN 'Ideal' WHEN ratio <= 1.25 THEN 'Good' ELSE 'Other' END.

    Joins eligible pairs with client/prospect counts, computes gearing ratio, classifies capacity.

    Parameters
    ----------
    eligible_df : DataFrame
        Columns: PROSPECT_ID, RM_CAI_ID, RM_NAME, ME_CAI_ID, ME_NAME
    rm_client_mapping_df : DataFrame
        Columns include: RM_CAI_ID, CLIENT_ID
    rm_prospect_mapping_df : DataFrame
        Columns include: RM_CAI_ID, PROSPECT_NAME
    """
    logger.info("[RM17] Starting gearing capacity classification (target ratio=%d).", TARGET_GEARING_RATIO)

    # Step 1: Count current clients per RM
    rm_client_count = (
        rm_client_mapping_df
        .groupBy("RM_CAI_ID")
        .agg(F.countDistinct("CLIENT_ID").alias("client_count"))
    )

    # Step 2: Count existing prospects per RM (from rm_prospect_mapping)
    # TODO: WORKAROUND - counting by PROSPECT_NAME instead of PROSPECT_ID.
    # If a unique ID column is identified later, switch back to countDistinct("PROSPECT_ID").
    rm_prospect_count = (
        rm_prospect_mapping_df
        .groupBy("RM_CAI_ID")
        .agg(F.countDistinct("PROSPECT_NAME").alias("prospect_count"))
    )

    # Step 3: Join counts onto eligible RM-prospect pairs
    joined = (
        eligible_df.select("PROSPECT_ID", "RM_CAI_ID")
        .join(rm_client_count, on="RM_CAI_ID", how="left")
        .join(rm_prospect_count, on="RM_CAI_ID", how="left")
    )

    # RMs with no clients/prospects -> count = 0
    joined = joined.withColumn(
        "client_count",
        F.coalesce(F.col("client_count"), F.lit(0)),
    ).withColumn(
        "prospect_count",
        F.coalesce(F.col("prospect_count"), F.lit(0)),
    )

    # Step 4: Compute effective load and gearing ratio
    # Formula: effective_load = clients + (1/3) * prospects
    joined = joined.withColumn(
        "effective_load",
        F.col("client_count").cast("double") + (F.col("prospect_count").cast("double") / F.lit(3.0)),
    )

    joined = joined.withColumn(
        "CURRENT_GEARING_RATIO",
        F.round(F.col("effective_load") / F.lit(float(TARGET_GEARING_RATIO)), 4),
    )

    # Exclude RMs where gearing ratio could not be computed (should not happen
    # with coalesce, but guards against edge cases)
    joined = joined.filter(F.col("CURRENT_GEARING_RATIO").isNotNull())

    # Delta from target (target normalized to 1.0)
    joined = joined.withColumn(
        "GEARING_DELTA",
        F.round(F.col("CURRENT_GEARING_RATIO") - F.lit(1.0), 4),
    )

    # Step 5: Classify capacity
    joined = joined.withColumn(
        "CAPACITY_CATEGORY",
        F.when(F.col("CURRENT_GEARING_RATIO") < 0.75, F.lit(IDEAL_FIT))
        .when(F.col("CURRENT_GEARING_RATIO") <= 1.25, F.lit(GOOD_FIT))
        .otherwise(F.lit(OTHER_RMS)),
    )

    # Add GCB-wide target gearing ratio as a column
    joined = joined.withColumn(
        "TARGET_GEARING_RATIO",
        F.lit(TARGET_GEARING_RATIO),
    )

    # Step 6: Select output columns
    result = joined.select(
        "PROSPECT_ID",
        "RM_CAI_ID",
        "CAPACITY_CATEGORY",
        "GEARING_DELTA",
        "TARGET_GEARING_RATIO",
        "CURRENT_GEARING_RATIO",
    )

    logger.info("[RM17] Gearing capacity classification complete.")
    return result