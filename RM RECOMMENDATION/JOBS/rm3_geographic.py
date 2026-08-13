"""RM3 - Geographic Proximity Assessment.

Compares each prospect's MSA/Region to the RM's MSA/Region:

Per the requirements the comparison is:
    1. MSA-to-MSA (exact match, case-insensitive)
    2. Region-to-Region (direct normalized compare of lead_master.REGION vs rm_profile.RM_REGION)

Note: PROSPECT_MSA_CODE is currently NULL in lead_master -- the MSA tier is kept
for forward-compatibility once that data is populated.

Input:
    - eligible_df: eligible RM-prospect pairs (from RM18)
    - prospects_df: prospect data with PROSPECT_MSA_CODE, PROSPECT_REGION
    - rm_profile_df: RM profile with RM_MSA_CODE, RM_REGION

Output:
    DataFrame with columns:
        PROSPECT_ID, RM_CAI_ID, GEOGRAPHIC_CATEGORY
"""

import logging

from pyspark.sql import DataFrame
from pyspark.sql.types import StringType

from utils.config import IDEAL_FIT, GOOD_FIT, OTHER_RMS
from utils.region_mapping import normalize_region

logger = logging.getLogger(__name__)


def join_and_classify_geographic_proximity(
    eligible_df: DataFrame,
    prospects_df: DataFrame,
    rm_profile_df: DataFrame,
) -> DataFrame:
    """SELECT ... CASE WHEN same_msa THEN 'Ideal' WHEN same_region THEN 'Good' ELSE 'Other' END.

    Uses pure Spark SQL to join eligible RM-prospect pairs with geography data
    and classify proximity via CASE WHEN.

    Parameters
    ----------
    eligible_df : DataFrame
        Columns: PROSPECT_ID, RM_CAI_ID, RM_NAME, ME_CAI_ID, ME_NAME
    prospects_df : DataFrame
        Columns include: PROSPECT_ID, PROSPECT_MSA_CODE, PROSPECT_REGION
    rm_profile_df : DataFrame
        Columns include: RM_CAI_ID, RM_MSA_CODE, RM_REGION
    """
    logger.info("[RM3] Starting geographic proximity classification.")
    spark = eligible_df.sparkSession

    # Register UDF -- normalize_region handles casing, whitespace, blanks->NULL
    spark.udf.register("normalize_region", normalize_region, StringType())

    # Register temp views for SQL access
    eligible_df.select("PROSPECT_ID", "RM_CAI_ID") \
        .createOrReplaceTempView("eligible_pairs")

    prospects_df.select("PROSPECT_ID", "PROSPECT_MSA_CODE", "PROSPECT_REGION") \
        .dropDuplicates(["PROSPECT_ID"]) \
        .createOrReplaceTempView("prospect_geography")

    rm_profile_df.select("RM_CAI_ID", "RM_MSA_CODE", "RM_REGION") \
        .dropDuplicates(["RM_CAI_ID"]) \
        .createOrReplaceTempView("rm_geography")

    # Pure SQL -- joins + CASE WHEN classification
    sql = f"""
    SELECT
        e.PROSPECT_ID,
        e.RM_CAI_ID,
        CASE
            -- Tier 1: Same MSA -> Ideal Fit
            WHEN p.PROSPECT_MSA_CODE IS NOT NULL
                 AND r.RM_MSA_CODE IS NOT NULL
                 AND UPPER(TRIM(p.PROSPECT_MSA_CODE)) = UPPER(TRIM(r.RM_MSA_CODE))
            THEN '{IDEAL_FIT}'

            -- Tier 2: Same Region (normalized) -> Good Fit
            WHEN normalize_region(p.PROSPECT_REGION) IS NOT NULL
                 AND normalize_region(r.RM_REGION) IS NOT NULL
                 AND normalize_region(p.PROSPECT_REGION) = normalize_region(r.RM_REGION)
            THEN '{GOOD_FIT}'

            ELSE '{OTHER_RMS}'
        END AS GEOGRAPHIC_CATEGORY
    FROM eligible_pairs e
    INNER JOIN prospect_geography p
        ON e.PROSPECT_ID = p.PROSPECT_ID
    INNER JOIN rm_geography r
        ON e.RM_CAI_ID = r.RM_CAI_ID
    """

    result = spark.sql(sql)
    logger.info("[RM3] Geographic proximity classification complete.")
    return result