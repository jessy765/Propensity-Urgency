"""RM18 - Eligibility Filter.

Determines which RMs are eligible to serve each prospect based on ME alignment:
    - prospect ME_CAI_ID (resolved in hive_reader SQL) -> matched to rm_profile ME_CAI_ID
    - Filtering (is_active, NULL metadata) is already applied in hive_reader SQL

All heavy filtering (active status, NULL checks) is pushed into the Hive queries
(select_all_from_rm_profile / select_all_assigned_me_id_records_from_lead_master) so this job only
performs the INNER JOIN and diagnostic logging.

Input:
    - lead_master_df: Prospects with ME_CAI_ID already resolved (from hive_reader)
    - rm_profile_df: Pre-filtered active RMs (from hive_reader)

Output:
    Tuple of (eligible_df, unmatched_prospect_ids_df):
        - eligible_df: DataFrame of eligible RM-prospect pairs with columns:
            PROSPECT_ID, RM_CAI_ID, RM_NAME, ME_CAI_ID, ME_NAME
        - unmatched_prospect_ids_df: DataFrame of PROSPECT_IDs that had no
            eligible RMs (ME team had zero active RMs). May be empty.
"""

import logging
from typing import Tuple

import pyspark.sql.functions as F
from pyspark.sql import DataFrame

logger = logging.getLogger(__name__)


def filter_and_join_eligible_rm_prospect_pairs(
    lead_master_df: DataFrame,
    rm_profile_df: DataFrame,
) -> Tuple[DataFrame, DataFrame]:
    """INNER JOIN prospects to RMs on ME_CAI_ID.

    Both DataFrames arrive pre-filtered from hive_reader:
        - lead_master_df: deduplicated, READY_TO_SCORE, ME_CAI_ID resolved
        - rm_profile_df: active, metadata-complete RMs only

    This function:
        1. Joins on ME_CAI_ID (prospect <-> RM share same ME).
        2. Logs summary counts.
        3. Identifies prospects whose ME has zero eligible RMs (data issue).

    Returns
    -------
    Tuple[DataFrame, DataFrame]
        (eligible_df, unmatched_prospect_ids_df)
            - eligible_df: PROSPECT_ID, RM_CAI_ID, RM_NAME, ME_CAI_ID, ME_NAME
            - unmatched_prospect_ids_df: PROSPECT_ID (prospects with no eligible RMs)
    """
    logger.info("[RM18] Starting eligibility filter")

    # --- Summary of inputs --------------------------------------------------
    prospect_count = lead_master_df.select("PROSPECT_ID").distinct().count()
    rm_count = rm_profile_df.select("RM_CAI_ID").distinct().count()
    logger.info(f"[RM18] Input: {prospect_count} prospect(s), {rm_count} eligible RM(s)")

    # --- INNER JOIN: prospect ME_CAI_ID == RM ME_CAI_ID ---------------------
    eligible = (
        lead_master_df.select("PROSPECT_ID", "ME_CAI_ID")
        .join(
            rm_profile_df.select("RM_CAI_ID", "RM_NAME", "ME_CAI_ID", "ME_NAME"),
            on="ME_CAI_ID",
            how="inner",
        )
        .select("PROSPECT_ID", "RM_CAI_ID", "RM_NAME", "ME_CAI_ID", "ME_NAME")
    )

    # --- Result logging ------------------------------------------------------
    eligible.cache()
    eligible_count = eligible.count()
    distinct_prospects = eligible.select("PROSPECT_ID").distinct().count()
    distinct_rms = eligible.select("RM_CAI_ID").distinct().count()
    logger.info(f"[RM18] Eligible RM-prospect pairs: {eligible_count}")
    logger.info(f"[RM18] Distinct prospects matched: {distinct_prospects} | Distinct RMs matched: {distinct_rms}")

    # --- Identify unmatched prospects (ME has zero eligible RMs) ------------
    all_prospect_ids = lead_master_df.select("PROSPECT_ID").distinct()
    matched_prospect_ids = eligible.select("PROSPECT_ID").distinct()
    unmatched_prospect_ids = all_prospect_ids.join(matched_prospect_ids, on="PROSPECT_ID", how="left_anti")

    flagged = [
        row["PROSPECT_ID"]
        for row in unmatched_prospect_ids.collect()
        if row["PROSPECT_ID"] is not None
    ]
    if flagged:
        logger.warning("[RM18] DATA ISSUE: %d prospect(s) have zero eligible RMs: %s", len(flagged), flagged)
        logger.warning("[RM18] These prospects will be marked as FILTERED in lead_master.")

    logger.info("[RM18] Eligibility filter complete")
    return eligible, unmatched_prospect_ids