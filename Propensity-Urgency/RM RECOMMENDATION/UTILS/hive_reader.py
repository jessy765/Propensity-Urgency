"""Data reading utilities for the RM Recommendation Engine.

All source data is in the sgs_1h_cmpny Hive database.
    - rm_profile: read directly as a table.
    - rm_client_mapping: derived at runtime via SQL (coverage x company_profile x industry).
    - rm_prospect_mapping: derived at runtime via SQL (prospect variant of above).
"""

import os
import tempfile
import zipfile

from pyspark.sql import DataFrame, SparkSession

from utils.config import (
    DATABASE,
    RM_MAPPING_DATABASE,
    RM_MAPPING_TABLE_company_profile_current_vw,
    RM_MAPPING_TABLE_coverage_current_vw,
    RM_MAPPING_TABLE_industry_current_vw,
    STATUS_READ,
    TABLE_LEAD_MASTER,
    TABLE_LEAD_MASTER_TEST,
    TABLE_ME_PROFILE,
    TABLE_RM_PROFILE,
    TABLE_RM_PROSPECT_FITMENT,
)

# ---------------------------------------------------------------------------
# Spark Session
# ---------------------------------------------------------------------------


def _create_project_zip() -> str:
    """Zip utils and jobs packages for distribution to Spark workers.

    Workers receive the zip via sc.addPyFile() so that UDFs (e.g.
    normalize_region in RM3) can be deserialized without raising
    ModuleNotFoundError: No module named 'utils'.
    """
    # hive_reader.py lives in utils/, so project root is one level up
    project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    tmp = tempfile.NamedTemporaryFile(suffix=".zip", delete=False)
    with zipfile.ZipFile(tmp.name, "w", zipfile.ZIP_DEFLATED) as zf:
        for pkg in ("utils", "jobs"):
            pkg_dir = os.path.join(project_root, pkg)
            if not os.path.isdir(pkg_dir):
                continue
            for dirpath, _, files in os.walk(pkg_dir):
                for fname in files:
                    if fname.endswith(".py"):
                        filepath = os.path.join(dirpath, fname)
                        arcname = os.path.relpath(filepath, project_root)
                        zf.write(filepath, arcname)
    return tmp.name


def create_spark_session() -> SparkSession:
    """CREATE SESSION - Return a SparkSession configured for Hive."""
    spark = (
        SparkSession.builder
        .appName("rm_recommendation_engine")
        .enableHiveSupport()
        .getOrCreate()
    )
    # Push utils + jobs to every executor so registered UDFs can be
    # deserialized on the workers (fixes ModuleNotFoundError: 'utils').
    spark.sparkContext.addPyFile(_create_project_zip())
    return spark


# ---------------------------------------------------------------------------
# rm_profile - direct table read
# ---------------------------------------------------------------------------


def select_all_from_rm_profile(spark: SparkSession) -> DataFrame:
    """SELECT * FROM rm_profile - Read RM profile data from sgs_1h_cmpny.rm_profile.

    Columns:
        Profile_ID, RM_CAI_ID, RM_NAME, RM_EMAIL,
        ME_CAI_ID, ME_NAME, ME_EMAIL,
        RM_REGION, RM_CITY, RM_STATE, RM_ZIP_CODE,
        RM_MSA_CODE, RM_MSA_NAME, RM_MARKET,
        RM_STATUS, is_active, hive_sor_dt, hive_sys_dt
    """
    return spark.sql(f"""
        SELECT
            RM_CAI_ID          AS RM_CAI_ID,
            RM_NAME            AS RM_NAME,
            RM_EMAIL           AS RM_EMAIL,
            ME_CAI_ID          AS ME_CAI_ID,
            ME_NAME            AS ME_NAME,
            ME_EMAIL           AS ME_EMAIL,
            RM_STATE           AS RM_STATE,
            RM_REGION          AS RM_REGION,
            RM_MSA_CODE        AS RM_MSA_CODE,
            RM_MSA_NAME        AS RM_MSA_NAME
        FROM {DATABASE}.{TABLE_RM_PROFILE}
        WHERE rm_status = 'Active' and rm_msa_code > 0
    """)


# ---------------------------------------------------------------------------
# rm_client_mapping - derived via SQL
# ---------------------------------------------------------------------------


def select_rm_client_mapping(spark: SparkSession) -> DataFrame:
    """SELECT ... FROM company_profile_current_vw JOIN coverage_current_vw JOIN industry_current_vw

    Columns returned:
        RM_CAI_ID, CLIENT_ID, CLIENT_NAME, CLIENT_NAICS_CODE
    """
    return spark.sql(f"""
        SELECT
            cv.cai                      AS RM_CAI_ID,
            cp.family_gci               AS CLIENT_ID,
            cp.PRIMARY_NAME             AS CLIENT_NAME,
            ind.naics_code              AS CLIENT_NAICS_CODE
        FROM {RM_MAPPING_DATABASE}.{RM_MAPPING_TABLE_company_profile_current_vw} cp
        INNER JOIN {RM_MAPPING_DATABASE}.{RM_MAPPING_TABLE_coverage_current_vw} cv
            ON cv.primary_gci = cp.family_gci
           AND cp.primary_gci = cv.primary_gci
           AND cv.primary_ind = 'Y'
        LEFT OUTER JOIN {RM_MAPPING_DATABASE}.{RM_MAPPING_TABLE_industry_current_vw} ind
            ON ind.primary_gci = cp.family_gci
           AND ind.naics_type = 'RISK'
           AND ind.indicator_flag = 'Y'
        WHERE ind.naics_code > 0 and GCB_REL_LIFE_CYCLE_CODE IN ('CLI')
    """)


def select_all_assigned_me_id_records_from_lead_master(spark: SparkSession) -> DataFrame:
    """SELECT latest row per prospect FROM lead_master, with ME_CAI_ID resolved.

    Performs:
        1. Deduplicates lead_master by PROSPECT_ID (latest hive_sys_dt wins).
        2. Filters to status = 'READY_FOR_RM' with a non-null ASSIGNED_ME_ID.
        3. Deduplicates me_profile by me_id (latest hive_sys_dt wins) to avoid
           fan-out: me_profile.me_id is NOT unique and can have multiple rows per
           me_id, each with a different cai_id, which would multiply prospect rows.
        4. JOINs the deduped me_profile to resolve ASSIGNED_ME_ID -> ME_CAI_ID.

    Prospects whose ASSIGNED_ME_ID has no match in me_profile are dropped.

    Columns returned:
        PROSPECT_ID, PROSPECT_NAME, ME_CAI_ID,
        PROSPECT_NAICS_CODE, PROSPECT_STATE, PROSPECT_REGION, PROSPECT_MSA_CODE
    """
    return spark.sql(f"""
        SELECT
            t.PROSPECT_ID                                  AS PROSPECT_ID,
            t.name                                         AS PROSPECT_NAME,
            t.ASSIGNED_ME_ID                               AS ME_CAI_ID,
            t.NAICS_industry_group_code                    AS PROSPECT_NAICS_CODE,
            t.STATE                                        AS PROSPECT_STATE,
            t.REGION                                       AS PROSPECT_REGION,
            t.Prospect_MSA_CODE                            AS PROSPECT_MSA_CODE,
            t.Prospect_MSA_NAME                            AS PROSPECT_MSA_NAME,
            t.source_type                                  AS PROSPECT_SOURCE_TYPE,
            t.Referred_RM_CAI_ID                            AS PROSPECT_REFERRED_RM_CAI_ID
        FROM (
            SELECT *,
                ROW_NUMBER() OVER (PARTITION BY PROSPECT_ID ORDER BY hive_sys_dt DESC) AS rn
            FROM {DATABASE}.{TABLE_LEAD_MASTER}
        ) t
        WHERE t.rn = 1 AND t.ASSIGNED_ME_ID IS NOT NULL
          AND t.STATUS = '{STATUS_READ}'
            Order by t.ASSIGNED_ME_ID asc
    """)


def select_all_null_assigned_me_id_records_from_lead_master(spark: SparkSession) -> DataFrame:
    """SELECT latest row per prospect FROM lead_master, where ASSIGNED_ME_ID is null.

    Performs:
        1. Deduplicates lead_master by PROSPECT_ID (latest hive_sys_dt wins).
        2. Filters to status = 'READY_TO_SCORE' with a null ASSIGNED_ME_ID.
    """
    return spark.sql(f"""
        SELECT
            t.PROSPECT_ID                                  AS PROSPECT_ID,
            t.name                                         AS PROSPECT_NAME,
            t.ASSIGNED_ME_ID                               AS ME_CAI_ID,
            t.NAICS_industry_group_code                    AS PROSPECT_NAICS_CODE,
            t.STATE                                        AS PROSPECT_STATE,
            t.REGION                                       AS PROSPECT_REGION,
            t.Prospect_MSA_CODE                            AS PROSPECT_MSA_CODE,
            t.Prospect_MSA_NAME                            AS PROSPECT_MSA_NAME,
            t.source_type                                  AS PROSPECT_SOURCE_TYPE,
            t.Referred_RM_CAI_ID                            AS PROSPECT_REFERRED_RM_CAI_ID
        FROM (
            SELECT *,
                ROW_NUMBER() OVER (PARTITION BY PROSPECT_ID ORDER BY hive_sys_dt DESC) AS rn
            FROM {DATABASE}.{TABLE_LEAD_MASTER}
        ) t
        WHERE t.rn = 1
          AND t.ASSIGNED_ME_ID IS NULL
          AND t.STATUS = '{STATUS_READ}'
    """)


def select_all_assigned_me_id_records_from_lead_master_test(spark: SparkSession) -> DataFrame:
    """SELECT latest row per prospect FROM lead_master, with ME_CAI_ID resolved.

    Performs:
        1. Deduplicates lead_master by PROSPECT_ID (latest hive_sys_dt wins).
        2. Filters to status = 'READY_TO_SCORE' with a non-null ASSIGNED_ME_ID.
        3. Deduplicates me_profile by me_id (latest hive_sys_dt wins) to avoid
           fan-out: me_profile.me_id is NOT unique and can have multiple rows per
           me_id, each with a different cai_id, which would multiply prospect rows.
        4. JOINs the deduped me_profile to resolve ASSIGNED_ME_ID -> ME_CAI_ID.

    Prospects whose ASSIGNED_ME_ID has no match in me_profile are dropped.

    Columns returned:
        PROSPECT_ID, PROSPECT_NAME, ME_CAI_ID,
        PROSPECT_NAICS_CODE, PROSPECT_STATE, PROSPECT_REGION, PROSPECT_MSA_CODE
    """
    return spark.sql(f"""
        SELECT
            t.PROSPECT_ID                                  AS PROSPECT_ID,
            t.name                                         AS PROSPECT_NAME,
            t.ASSIGNED_ME_ID                               AS ME_CAI_ID,
            t.NAICS_industry_group_code                    AS PROSPECT_NAICS_CODE,
            t.STATE                                        AS PROSPECT_STATE,
            t.REGION                                       AS PROSPECT_REGION,
            t.Prospect_MSA_CODE                            AS PROSPECT_MSA_CODE,
            t.Prospect_MSA_NAME                            AS PROSPECT_MSA_NAME,
            t.source_type                                  AS PROSPECT_SOURCE_TYPE,
            t.Referred_RM_CAI_ID                            AS PROSPECT_REFERRED_RM_CAI_ID
        FROM (
            SELECT *,
                ROW_NUMBER() OVER (PARTITION BY PROSPECT_ID ORDER BY hive_sys_dt DESC) AS rn
            FROM {DATABASE}.{TABLE_LEAD_MASTER_TEST}
        ) t
        WHERE t.rn = 1
          AND t.ASSIGNED_ME_ID IS NOT NULL
          AND t.STATUS = '{STATUS_READ}'
            order by t.ASSIGNED_ME_ID asc
    """)


# ---------------------------------------------------------------------------
# rm_prospect_mapping - existing RM-prospect coverage (for gearing)
# ---------------------------------------------------------------------------

# select
#     slp.External_Unique_ID__c                       AS PROSPECT_ID,
#     slp.NAME                                         AS PROSPECT_NAME,
#     slp.STATUS                                       AS PROSPECT_STATUS,
#     sfnp.NAICSCODE__C                                AS PROSPECT_NAICS_CODE,
#     assc.CAIID__C                                    AS RM_CAI_ID,
#     assc.NAME                                        AS RM_NAME
# from GB_DATA.SF_LEAD_PROSPECT slp left join GB_DATA.LKP_SF_ASSOCIATE_PROSPECT assc on slp.Receiving_Associate__c = assc.id join gb_data.SF_NAICSCODE_PROSPECT sfnp on slp.NAICSIndustryGroupCode__c = sfnp.id order by assc.CAIID__C desc;


def select_rm_prospect_mapping(spark: SparkSession) -> DataFrame:
    """SELECT ... FROM SF_Lead JOIN LKP_SF_ASSOCIATE_C - existing prospect assignments.

    Used in gearing calculation to account for already-assigned prospects
    in an RM's book of business.
    Also includes assignment/outreach timestamps available in SF_Lead,
    which can be used as RM9 inputs.

    Columns returned:
        RM_CAI_ID, RM_NAME, PROSPECT_ID, PROSPECT_NAME, PROSPECT_STATUS,
        ASSIGNMENT_TS, REASSIGNMENT_TS, FIRST_CALL_TS, LAST_ACTIVITY_TS
    """
    return spark.sql(f"""
        SELECT
            cv.cai                      AS RM_CAI_ID,
            cp.family_gci               AS PROSPECT_ID,
            cp.PRIMARY_NAME             AS PROSPECT_NAME,
            ind.naics_code              AS PROSPECT_NAICS_CODE
        FROM {RM_MAPPING_DATABASE}.{RM_MAPPING_TABLE_company_profile_current_vw} cp
        INNER JOIN {RM_MAPPING_DATABASE}.{RM_MAPPING_TABLE_coverage_current_vw} cv
            ON cv.primary_gci = cp.family_gci
           AND cp.primary_gci = cv.primary_gci
           AND cv.primary_ind = 'Y'
        LEFT OUTER JOIN {RM_MAPPING_DATABASE}.{RM_MAPPING_TABLE_industry_current_vw} ind
            ON ind.primary_gci = cp.family_gci
           AND ind.naics_type = 'RISK'
           AND ind.indicator_flag = 'Y'
        WHERE ind.naics_code > 0 and GCB_REL_LIFE_CYCLE_CODE IN ('PRO', 'FRM')
    """)


def read_all_previously_recommended_prospects(spark: SparkSession) -> DataFrame:
    """SELECT all previously recommended prospects from rm_prospect_fitment.

    Used to avoid re-recommending the same prospect to the same or different RM.
    """
    return spark.sql(f"""
        SELECT DISTINCT PROSPECT_ID
        FROM {DATABASE}.{TABLE_RM_PROSPECT_FITMENT}
    """)