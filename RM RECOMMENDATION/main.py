"""RM Recommendation Engine - PySpark pipeline entry point.

Usage:
    spark-submit main.py

Pipeline order (all in-memory, single Hive write at end):
    RM18 -> RM1 -> RM3 -> RM17 -> RM7 -> write to rm_prospect_fitment

Data sources:
    - lead_master: input prospects needing RM assignment (ME_CAI_ID resolved via SQL JOIN)
    - rm_profile: RM details, pre-filtered to active + metadata-complete (in SQL)
    - rm_client_mapping: current RM-client relationships (capability, gearing)
    - rm_prospect_mapping: existing RM-prospect coverage (gearing)
"""
import logging
import sys
from pyspark.sql import functions as F

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)-8s %(name)s - %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)

logger = logging.getLogger(__name__)

from utils import (
    create_spark_session,
    select_all_from_rm_profile,
    select_rm_client_mapping,
    select_rm_prospect_mapping,
    select_all_assigned_me_id_records_from_lead_master,
    select_all_assigned_me_id_records_from_lead_master_test,
    select_all_null_assigned_me_id_records_from_lead_master,
    insert_into_rm_prospect_fitment,
    update_lead_master_status,
    update_lead_master_status_test,
    update_lead_master_filtered_reason,
    read_all_previously_recommended_prospects,
    FILTERED_REASON_NO_ELIGIBLE_RM,
)

from jobs import rm18_eligibility, rm1_capability, rm3_geographic, rm17_gearing, rm7_classification
from utils.hive_writer import insert_into_rm_prospect_fitment_test


def _select_distinct_prospect_ids_log(df, step_label: str) -> None:
    """Log distinct PROSPECT_IDs in a DataFrame for traceability."""
    ids = sorted(
        row["PROSPECT_ID"]
        for row in df.select("PROSPECT_ID").distinct().collect()
        if row["PROSPECT_ID"] is not None
    )
    logger.info("[main] [%s] %d prospect(s): %s", step_label, len(ids), ids)


def _log_prospects_grouped_by_me_cai_id(lead_master_df, rm_profile_df) -> None:
    """Log ME_CAI_ID -> array[RM_CAI_IDs] -> array[PROSPECT_IDs] for input visibility."""
    # RMs per ME from rm_profile 
    rm_by_me = (
        rm_profile_df
        .select("ME_CAI_ID", "RM_CAI_ID")
        .where(F.col("ME_CAI_ID").isNotNull() & F.col("RM_CAI_ID").isNotNull())
        .groupBy("ME_CAI_ID")
        .agg(F.collect_set("RM_CAI_ID").alias("RM_CAI_IDs"))
    )

    # Prospects per ME from lead_master
    prospects_by_me = (
        lead_master_df
        .select("ME_CAI_ID", "PROSPECT_ID")
        .where(F.col("ME_CAI_ID").isNotNull() & F.col("PROSPECT_ID").isNotNull())
        .groupBy("ME_CAI_ID")
        .agg(F.collect_set("PROSPECT_ID").alias("PROSPECT_IDs"))
    )

    grouped_rows = (
        rm_by_me
        .join(prospects_by_me, on="ME_CAI_ID", how="outer")
        .orderBy("ME_CAI_ID")
        .collect()
    )

    for row in grouped_rows:
        me_id = row["ME_CAI_ID"]
        rm_ids = row["RM_CAI_IDs"] or []
        prospect_ids = row["PROSPECT_IDs"] or []
        logger.info(
            "[main] [input] ME_CAI_ID=%s: %d RM(s), %d prospect(s)",
            me_id, len(rm_ids), len(prospect_ids)
        )


def _main(use_test_data: bool = False) -> None:
    """Execute full RM Recommendation Engine pipeline.

    Parameters
    ----------
    use_test_data : bool, optional
        If True, use small test datasets (lead_master_test, rm_prospect_fitment_test).
        Default False uses production tables.
    """
    logger.info("[main] Starting RM Recommendation Engine (test_data=%s)", use_test_data)

    # =========================================================================
    # INITIALIZE SPARK SESSION & READ DATA
    # =========================================================================
    spark = create_spark_session()

    # Read core reference data (same for both test and production)
    logger.info("[main] [read] RM profile (active, metadata-complete)")
    rm_profile_df = select_all_from_rm_profile()

    logger.info("[main] [read] RM-client mapping")
    rm_client_mapping_df = select_rm_client_mapping()

    logger.info("[main] [read] RM-prospect mapping (existing coverage)")
    rm_prospect_mapping_df = select_rm_prospect_mapping()

    logger.info("[main] [read] Previously recommended prospects (exclude from filtering)")
    previously_recommended_df = read_all_previously_recommended_prospects()

    # Read lead/prospect data (test or production)
    if use_test_data:
        logger.info("[main] [read] Lead master (TEST)")
        lead_master_df = select_all_assigned_me_id_records_from_lead_master_test()
    else:
        logger.info("[main] [read] Lead master (PRODUCTION)")
        lead_master_df = select_all_assigned_me_id_records_from_lead_master()
        _log_prospects_grouped_by_me_cai_id(lead_master_df, rm_profile_df)

    # =========================================================================
    # RM18 - ELIGIBILITY FILTER (ME alignment)
    # =========================================================================
    logger.info("[main] [RM18] Eligibility filter (ME alignment)")
    eligible_df, unmatched_prospect_ids_df = rm18_eligibility.filter_and_join_eligible_rm_prospect_pairs(
        lead_master_df, rm_profile_df
    )
    _select_distinct_prospect_ids_log(eligible_df, "RM18 eligible pairs")
    _select_distinct_prospect_ids_log(unmatched_prospect_ids_df, "RM18 unmatched (no RM in ME)")

    # =========================================================================
    # RM1 - CAPABILITY ASSESSMENT (NAICS matching)
    # =========================================================================
    logger.info("[main] [RM1] Capability assessment (NAICS matching)")
    rm1_df = rm1_capability.join_and_classify_naics_capability(
        eligible_df, lead_master_df, rm_client_mapping_df, rm_prospect_mapping_df
    )
    _select_distinct_prospect_ids_log(rm1_df, "RM1 capability output")

    # =========================================================================
    # RM3 - GEOGRAPHIC PROXIMITY ASSESSMENT
    # =========================================================================
    logger.info("[main] [RM3] Geographic proximity assessment")
    rm3_df = rm3_geographic.join_and_classify_geographic_proximity(
        eligible_df, lead_master_df, rm_profile_df
    )
    _select_distinct_prospect_ids_log(rm3_df, "RM3 geographic output")

    # =========================================================================
    # RM17 - GEARING / CAPACITY ASSESSMENT
    # =========================================================================
    logger.info("[main] [RM17] Gearing / capacity assessment")
    rm17_df = rm17_gearing.join_and_classify_gearing_capacity(
        eligible_df, rm_client_mapping_df, rm_prospect_mapping_df
    )
     _select_distinct_prospect_ids_log(rm17_df, "RM17 capacity output")

    # =========================================================================
    # RM7 - COMPOSITE CLASSIFICATION & RANKING
    # =========================================================================
    logger.info("[main] [RM7] Composite classification and ranking")
    rm7_df = rm7_classification.join_all_pillars_and_rank(
        rm1_df, rm3_df, rm17_df, eligible_df
    )
    _select_distinct_prospect_ids_log(rm7_df, "RM7 final ranked output")

    # =========================================================================
    # HANDLE UNMATCHED PROSPECTS (no eligible RMs in ME team)
    # =========================================================================
    logger.info("[main] [filter] Processing unmatched prospects (no eligible RMs)")
    if unmatched_prospect_ids_df.count() > 0:
        unmatched_ids = [
            row["PROSPECT_ID"]
            for row in unmatched_prospect_ids_df.select("PROSPECT_ID").distinct().collect()
        ]
        logger.info("[main] [filter] Marking %d prospect(s) as RM_FILTERED_OUT", len(unmatched_ids))
        update_lead_master_filtered_reason(
            unmatched_ids, FILTERED_REASON_NO_ELIGIBLE_RM, test=use_test_data
        )
    else:
        logger.info("[main] [filter] No unmatched prospects")

    # =========================================================================
    # WRITE FINAL RESULTS TO HIVE
    # =========================================================================
    logger.info("[main] [write] Writing final RM recommendations to Hive")
    if use_test_data:
        insert_into_rm_prospect_fitment_test(rm7_df)
        table_name = "rm_prospect_fitment_test"
    else:
        insert_into_rm_prospect_fitment(rm7_df)
        table_name = "rm_prospect_fitment"
         # =========================================================================
    # UPDATE LEAD MASTER STATUS
    # =========================================================================
    logger.info("[main] [write] Updating lead_master status to READY_PRS_MEM")
    fitted_prospect_ids = [
        row["PROSPECT_ID"]
        for row in rm7_df.select("PROSPECT_ID").distinct().collect()
    ]
    if use_test_data:
        update_lead_master_status_test(fitted_prospect_ids)
    else:
        update_lead_master_status(fitted_prospect_ids)

    # =========================================================================
    # PIPELINE COMPLETE
    # =========================================================================
    logger.info(
        "[main] Pipeline complete. "
        "Wrote %d prospect(s) to %s, updated %d lead(s) to READY_PRS_MEM",
        rm7_df.select("PROSPECT_ID").distinct().count(),
        table_name,
        len(fitted_prospect_ids),
    )


if __name__ == "__main__":
    """Entry point for spark-submit.

    Usage:
        spark-submit main.py              # Production
        spark-submit main.py --test       # Test with smaller dataset
    """
    use_test = "--test" in sys.argv
    try:
        _main(use_test_data=use_test)
        logger.info("[main] SUCCESS")
        sys.exit(0)
    except Exception as e:
        logger.exception("[main] FATAL: %s", str(e))
        sys.exit(1)

