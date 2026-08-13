"""Configuration constants for the RM Recommendation Engine."""

# ---------------------------------------------------------------------------
# Hive database
# ---------------------------------------------------------------------------
DATABASE = "sgs_1h_cmpny"

# ---------------------------------------------------------------------------
# Source tables (read directly)
# ---------------------------------------------------------------------------
TABLE_RM_PROFILE = "rm_profile"
TABLE_LEAD_MASTER = "sgs_lead_profile"
TABLE_LEAD_MASTER_TEST = "sgs_lead_profile_test"  # For testing with smaller dataset
TABLE_ME_PROFILE = "me_profile"

# ---------------------------------------------------------------------------
# Source tables for RM current clients & prospects
# ---------------------------------------------------------------------------
RM_MAPPING_DATABASE = "vsgs_1h_cmpny_dpb"
RM_MAPPING_TABLE_company_profile_current_vw = "company_profile_current_vw"
RM_MAPPING_TABLE_coverage_current_vw = "coverage_current_vw"
RM_MAPPING_TABLE_industry_current_vw = "industry_current_vw"

# ---------------------------------------------------------------------------
# Output table
# ---------------------------------------------------------------------------
TABLE_RM_PROSPECT_FITMENT = "rm_prospect_fitment"
TABLE_RM_PROSPECT_FITMENT_TEST = "rm_prospect_fitment_test"  # For testing with smaller dataset

# ---------------------------------------------------------------------------
# RM17 - Target gearing ratio (number of clients per RM)
# Pending business confirmation (DR85). Used to normalise gearing to 1.0.
# ---------------------------------------------------------------------------
TARGET_GEARING_RATIO = 20

# ---------------------------------------------------------------------------
# Lead status (pipeline reads READY_FOR_RM, writes READY_PRS_MEM after processing)
# ---------------------------------------------------------------------------
STATUS_READ = "READY_FOR_RM"
STATUS_WRITE = "READY_PRS_MEM"
STATUS_FILTERED = "RM_FILTERED_OUT"

# ---------------------------------------------------------------------------
# Filtered reason (written to lead_master when a prospect cannot proceed)
# ---------------------------------------------------------------------------
FILTERED_REASON_NO_ELIGIBLE_RM = "No eligible RMs found in ME team"

# ---------------------------------------------------------------------------
# Classification labels
# ---------------------------------------------------------------------------
IDEAL_FIT = "Ideal Fit"
GOOD_FIT = "Good Fit"
OTHER_RMS = "Other RM"