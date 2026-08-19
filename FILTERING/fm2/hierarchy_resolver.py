"""
fm2/hierarchy_resolver.py
-----------------------
FM2 Step 1: Parent / subsidiary hierarchy (bigger spec, minus two removed rules).

Kept from the spec:
  - Non-US prospects -> suppressed immediately (NON_US_SUPPRESSED)
  - parent_company_name populated and name == parent_company_name -> keep (resolved_df)
  - parent_company_name populated and name != parent_company_name
      -> subsidiary_df, filtered_reason = SUBSIDIARY_SUPPRESSED (kept for reference)
  - parent_company_name Null or Empty -> keep (resolved_df)

Removed from this module (not implemented):
  - Retain US-headquartered subsidiary of a foreign company
  - Raise missing parent as a new prospect and append it to the list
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
) -> tuple:
    """
    Split the FM1 batch into suppressed_df vs resolved_df.

    Returns
    -------
    (suppressed_df, resolved_df)
        suppressed_df : non-US + subsidiaries (do not continue)
        resolved_df   : active US rows -> check_revenue_eligibility in fm2_pipeline.run
    """
    logger.info("Hierarchy resolution started")

    # -- Split input into US vs non-US ---------------------------------------
    us_prospect_df = prospect_df.filter(
        F.col("prospect_country").isin("United States", "US", "USA")
    )
    non_us_prospect_df = prospect_df.filter(
        ~F.col("prospect_country").isin("United States", "US", "USA")
        | F.col("prospect_country").isNull()
    )

    # Tag all non-US records as suppressed immediately (NON_US_SUPPRESSED)
    supressed_non_us_df = (
        non_us_prospect_df
        .withColumn("prospect_filtered", F.lit(True).cast(BooleanType()))
        .withColumn("filtered_reason", F.lit(FilterReason.NON_US_SUPPRESSED).cast(StringType()))
    )
    if supressed_non_us_df.isEmpty():
        logger.info("No non-US prospects to suppress.")
    else:
        logger.info("Non-US prospects tagged NON_US_SUPPRESSED and removed from active flow.")

    # us_non_sub_df: parent_company_name is Null / Empty, OR name == parent_company_name
    # These rows stay in resolved_df and continue to check_revenue_eligibility
    us_non_sub_df = us_prospect_df.filter(
        F.col("parent_company_name").isNull()
        | (F.trim(F.col("parent_company_name")) == "")
        | (F.upper(F.trim(F.col("name"))) == F.upper(F.trim(F.col("parent_company_name"))))
    )

    # subsidiary_df: parent_company_name is populated AND name != parent_company_name
    # Exclude with filtered_reason = SUBSIDIARY_SUPPRESSED (does not go to resolved_df)
    subsidiary_df = (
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

    # Fold subsidiary_df + supressed_non_us_df into suppressed_df
    suppressed_df = subsidiary_df.unionByName(supressed_non_us_df)
    # us_non_sub_df is the active set -> resolved_df (next: revenue in fm2_pipeline.run)
    resolved_df = us_non_sub_df

    logger.info("Hierarchy resolution complete")
    return suppressed_df, resolved_df
