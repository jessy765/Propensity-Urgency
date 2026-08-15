"""RM7 - Composite Classification & Ranking.

Combines three pillars (RM1 capability, RM3 geographic, RM17 capacity) into a
single FITMENT_CATEGORY and ranks RMs per prospect by GEARING_DELTA ascending.

Composite rules:
    3/3 Ideal Fit          -> Ideal Fit
    >=2/3 Ideal or Good    -> Good Fit
    otherwise              -> Other RM
"""

import logging

from pyspark.sql import DataFrame

from utils import IDEAL_FIT, GOOD_FIT, OTHER_RMS

logger = logging.getLogger(__name__)


def join_all_pillars_and_rank(
    rm1_df: DataFrame,
    rm3_df: DataFrame,
    rm17_df: DataFrame,
    eligible_df: DataFrame,
) -> DataFrame:
    """SELECT ... FROM eligible LEFT JOIN rm1 LEFT JOIN rm3 LEFT JOIN rm17, RANK() OVER (PARTITION BY ...).

    Combines three pillars into final ranked output using pure Spark SQL.

    Args:
        rm1_df:  Output of RM1 (PROSPECT_ID, RM_CAI_ID, CAPABILITY_CATEGORY, SIMILAR_CLIENTS, SIMILAR_PROSPECTS).
        rm3_df:  Output of RM3 (PROSPECT_ID, RM_CAI_ID, GEOGRAPHIC_CATEGORY).
        rm17_df: Output of RM17 (PROSPECT_ID, RM_CAI_ID, CAPACITY_CATEGORY, GEARING_DELTA).
        eligible_df: Output of RM18 (PROSPECT_ID, RM_CAI_ID, RM_NAME, ME_CAI_ID, ME_NAME).

    Returns:
        DataFrame with columns matching rm_prospect_fitment DDL:
            PROSPECT_ID, RM_CAI_ID, RM_NAME, ME_CAI_ID, ME_NAME,
            RM_1_CAPABILITY_CATEGORY, RM_3_GEOGRAPHIC_CATEGORY, RM_17_CAPACITY_CATEGORY,
            RM_17_GEARING_DELTA, RM_7_FINAL_FITMENT_CATEGORY, RM_1_SIMILAR_CLIENTS, RM_RANK
    """
    logger.info("[RM7] Starting composite classification and ranking.")
    spark = eligible_df.sparkSession

    # Register temp views
    eligible_df.createOrReplaceTempView("eligible_pairs")

    rm1_df.select(
        "PROSPECT_ID",
        "RM_CAI_ID",
        "CAPABILITY_CATEGORY",
        "SIMILAR_CLIENTS",
        "SIMILAR_CLIENTS_COUNT",
        "SIMILAR_PROSPECTS",
        "SIMILAR_PROSPECTS_COUNT",
    ).createOrReplaceTempView("rm1_capability")

    rm3_df.select("PROSPECT_ID", "RM_CAI_ID", "GEOGRAPHIC_CATEGORY") \
        .createOrReplaceTempView("rm3_geographic")

    rm17_df.select(
        "PROSPECT_ID",
        "RM_CAI_ID",
        "CAPACITY_CATEGORY",
        "GEARING_DELTA",
        "TARGET_GEARING_RATIO",
        "CURRENT_GEARING_RATIO",
    ).createOrReplaceTempView("rm17_gearing")

    # Pure SQL -- LEFT JOINS, CASE WHEN composite classification, ROW_NUMBER ranking
    sql = f"""
    SELECT
        PROSPECT_ID,
        RM_CAI_ID,
        RM_NAME,
        ME_CAI_ID,
        ME_NAME,
        RM_1_CAPABILITY_CATEGORY,
        RM_3_GEOGRAPHIC_CATEGORY,
        RM_17_CAPACITY_CATEGORY,
        RM_17_GEARING_DELTA,
        TARGET_GEARING_RATIO,
        CURRENT_GEARING_RATIO,
        RM_7_FINAL_FITMENT_CATEGORY,
        RM_1_SIMILAR_CLIENTS,
        RM_1_SIMILAR_CLIENTS_COUNT,
        RM_1_SIMILAR_PROSPECTS,
        RM_1_SIMILAR_PROSPECTS_COUNT,
        ROW_NUMBER() OVER (
            PARTITION BY PROSPECT_ID, RM_7_FINAL_FITMENT_CATEGORY
            ORDER BY RM_17_GEARING_DELTA ASC NULLS LAST
        ) AS RM_RANK
    FROM (
        SELECT
            e.PROSPECT_ID,
            e.RM_CAI_ID,
            e.RM_NAME,
            e.ME_CAI_ID,
            e.ME_NAME,
            r1.CAPABILITY_CATEGORY AS RM_1_CAPABILITY_CATEGORY,
            r3.GEOGRAPHIC_CATEGORY AS RM_3_GEOGRAPHIC_CATEGORY,
            r17.CAPACITY_CATEGORY AS RM_17_CAPACITY_CATEGORY,
            r17.GEARING_DELTA AS RM_17_GEARING_DELTA,
            r17.TARGET_GEARING_RATIO,
            r17.CURRENT_GEARING_RATIO,
            r1.SIMILAR_CLIENTS AS RM_1_SIMILAR_CLIENTS,
            r1.SIMILAR_CLIENTS_COUNT AS RM_1_SIMILAR_CLIENTS_COUNT,
            r1.SIMILAR_PROSPECTS AS RM_1_SIMILAR_PROSPECTS,
            r1.SIMILAR_PROSPECTS_COUNT AS RM_1_SIMILAR_PROSPECTS_COUNT,
            CASE
                -- If RM3 (geographic) or RM17 (capacity) is null -> disqualify
                WHEN r3.GEOGRAPHIC_CATEGORY IS NULL
                     OR r17.CAPACITY_CATEGORY IS NULL
                THEN '{OTHER_RMS}'

                -- All 3 pillars are Ideal Fit
                WHEN r1.CAPABILITY_CATEGORY = '{IDEAL_FIT}'
                     AND r3.GEOGRAPHIC_CATEGORY = '{IDEAL_FIT}'
                     AND r17.CAPACITY_CATEGORY = '{IDEAL_FIT}'
                THEN '{IDEAL_FIT}'

                -- At least 2 of 3 are Ideal or Good
                WHEN (
                    CASE WHEN r1.CAPABILITY_CATEGORY IN ('{IDEAL_FIT}', '{GOOD_FIT}') THEN 1 ELSE 0 END
                  + CASE WHEN r3.GEOGRAPHIC_CATEGORY IN ('{IDEAL_FIT}', '{GOOD_FIT}') THEN 1 ELSE 0 END
                  + CASE WHEN r17.CAPACITY_CATEGORY IN ('{IDEAL_FIT}', '{GOOD_FIT}') THEN 1 ELSE 0 END
                ) >= 2
                THEN '{GOOD_FIT}'

                ELSE '{OTHER_RMS}'
            END AS RM_7_FINAL_FITMENT_CATEGORY
        FROM eligible_pairs e
        LEFT JOIN rm1_capability r1
            ON e.PROSPECT_ID = r1.PROSPECT_ID AND e.RM_CAI_ID = r1.RM_CAI_ID
        LEFT JOIN rm3_geographic r3
            ON e.PROSPECT_ID = r3.PROSPECT_ID AND e.RM_CAI_ID = r3.RM_CAI_ID
        LEFT JOIN rm17_gearing r17
            ON e.PROSPECT_ID = r17.PROSPECT_ID AND e.RM_CAI_ID = r17.RM_CAI_ID
    ) classified
    """

    result = spark.sql(sql)
    logger.info("[RM7] Composite classification and ranking complete.")
    return result