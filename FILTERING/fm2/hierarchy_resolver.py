"""
fm2/hierarchy_resolver.py
-------------------
FM2 Step 1: Parent / subsidiary hierarchy resolution.
Logic per FM2 spec:
  Non-US prospects are suppressed immediately (NON_US_SUPRESSED).
  For US prospects:
    a. parent_company_name is Null or Empty
       -> retain as active
    b. parent_company_name is populated
       - if parent_company_name matches prospect name -> retain as active
       - if parent_company_name does NOT match prospect name -> suppress
         (SUBSIDIARY_SUPPRESSED)
Removed (old rules):
  - retain US subsidiary of foreign parent
  - raise missing parent as a new prospect
  - retain subsidiary when parent cannot be found in lead_master/batch
No lead_master / batch parent lookup is performed.
"""
import logging
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, StringType
from core.base_filter import FilterReason
logger = logging.getLogger(__name__)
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
    fm2_config   : FM2 section from config.yaml (unused; kept for call compatibility).
    db, table    : Hive source coordinates (unused; kept for call compatibility).
    Returns
    -------
    (suppressed_df, resolved_df, new_parent_rows)
        suppressed_df  : Filtered-out rows (non-US + subsidiaries).
        resolved_df    : Active rows that proceed to revenue eligibility.
        new_parent_rows: Always empty (raising parents removed from FM2).
    """
    logger.info("Hierarchy resolution started")
    # --- Split input into US vs non-US (unchanged pipeline guard) ----------
    us_prospect_df = prospect_df.filter(
        F.col("prospect_country").isin("United States", "US", "USA")
    )
    non_us_prospect_df = prospect_df.filter(
        ~F.col("prospect_country").isin("United States", "US", "USA")
        | F.col("prospect_country").isNull()
    )
    suppressed_non_us_df = (
        non_us_prospect_df
        .withColumn("prospect_filtered", F.lit(True).cast(BooleanType()))
        .withColumn("filtered_reason", F.lit(FilterReason.NON_US_SUPRESSED).cast(StringType()))
    )
    if suppressed_non_us_df.isEmpty():
        logger.info("No non-US prospects to suppress.")
    else:
        logger.info("Non-US prospects tagged NON_US_SUPRESSED and removed from active flow.")
    # --- New FM2 parent/subsidiary rules (US only) -------------------------
    # Active:
    #   parent null/empty OR parent_company_name matches name
    # Suppressed:
    #   parent populated AND parent_company_name does NOT match name
    active_us_df = us_prospect_df.filter(
        F.col("parent_company_name").isNull()
        | (F.trim(F.col("parent_company_name")) == "")
        | (F.upper(F.trim(F.col("name"))) == F.upper(F.trim(F.col("parent_company_name"))))
    )
    suppressed_subs_df = (
        us_prospect_df.filter(
            F.col("parent_company_name").isNotNull()
            & (F.trim(F.col("parent_company_name")) != "")
            & (F.upper(F.trim(F.col("name"))) != F.upper(F.trim(F.col("parent_company_name"))))
        )
        .withColumn("prospect_filtered", F.lit(True).cast(BooleanType()))
        .withColumn(
            "filtered_reason",
            F.lit(FilterReason.SUBSIDIARY_SUPPRESSED).cast(StringType()),
        )
    )
    if suppressed_subs_df.isEmpty():
        logger.info("No subsidiaries to suppress among US prospects.")
    else:
        logger.info("US subsidiaries with non-matching parent tagged SUBSIDIARY_SUPPRESSED.")
    suppressed_df = suppressed_subs_df.unionByName(suppressed_non_us_df)
    resolved_df = active_us_df
    # Interface compatibility with fm2_pipeline.py — never raise parents
    new_parent_rows = spark.createDataFrame([], prospect_df.schema)
    logger.info(
        "Hierarchy resolution complete | suppressed=%s | resolved(US)=%s",
        "none" if suppressed_df.isEmpty() else "present",
        "none" if resolved_df.isEmpty() else "present",
    )
    return suppressed_df, resolved_df, new_parent_rows