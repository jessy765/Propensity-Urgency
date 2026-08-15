"""Utilities package for the RM Recommendation Engine."""

from utils.config import (
    DATABASE,
    TABLE_RM_PROFILE,
    TABLE_LEAD_MASTER,
    TABLE_LEAD_MASTER_TEST,
    TABLE_RM_PROSPECT_FITMENT,
    TABLE_RM_PROSPECT_FITMENT_TEST,
    TARGET_GEARING_RATIO,
    IDEAL_FIT,
    GOOD_FIT,
    OTHER_RMS,
    SOURCE_TYPE,
    STATUS_FILTERED,
    FILTERED_REASON_NO_ELIGIBLE_RM,
    RM_MAPPING_DATABASE,
    RM_MAPPING_TABLE_company_profile_current_vw,
    RM_MAPPING_TABLE_coverage_current_vw,
    RM_MAPPING_TABLE_industry_current_vw,
)
from utils.hive_reader import (
    create_spark_session,
    select_all_from_rm_profile,
    select_rm_client_mapping,
    select_rm_prospect_mapping,
    select_all_assigned_me_id_records_from_lead_master,
    select_all_assigned_me_id_records_from_lead_master_test,
    select_all_null_assigned_me_id_records_from_lead_master,
    read_all_previously_recommended_prospects,
)
from utils.hive_writer import (
    insert_into_rm_prospect_fitment,
    insert_into_rm_prospect_fitment_test,
    update_lead_master_status,
    update_lead_master_status_test,
    update_lead_master_filtered_reason,
)
from utils.region_mapping import normalize_region