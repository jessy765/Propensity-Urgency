"""
fm2/revenue_eligibility.py
--------------------------
FM2 Step 2: Revenue eligibility check.

Middle-market revenue range is read from config (fm2.min_revenue_usd / fm2.max_revenue_usd).
Revenue is sourced from lead_master.sales_size (annual revenue in USD).

Outcomes:
  • sales_size < min_revenue -> FILTERED_OUT (reason: REVENUE_INELIGIBLE_BELOW_THRESHOLD)
  • sales_size > max_revenue -> FILTERED_OUT (reason: REVENUE_INELIGIBLE_ABOVE_THRESHOLD)
  • min_revenue <= sales_size <= max_revenue -> retained

Records where sales_size IS NULL are retained with a warning (revenue unknown; cannot filter).
"""

import logging

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, StringType

from core.base_filter import FilterReason

logger = logging.getLogger(__name__)


def check_revenue_eligibility(prospect_df: DataFrame, fm2_config: dict) -> tuple:
    """
    Apply middle-market revenue eligibility filter.

    Parameters
    ----------
    prospect_df : Input prospects (post-hierarchy resolution).
    fm2_config  : FM2 section from config.yaml.

    Returns
    -------
    (filtered_df, clean_df)
    """
    min_rev = fm2_config["min_revenue_usd"]
    max_rev = fm2_config["max_revenue_usd"]
    # lead_master column is sales_size. Some local frames use prospect_revenue.
    # Pick whichever exists so FM2 Step 2 does not fail after hierarchy.
    revenue_col = (
        "sales_size" if "sales_size" in prospect_df.columns else "prospect_revenue"
    )

    input_count = prospect_df.count()
    logger.info(
        "Revenue eligibility check | input=%d | range=[%s %s]",
        input_count,
        f"${min_rev:,.0f}",
        f"${max_rev:,.0f}",
    )

    null_count = prospect_df.filter(F.col(revenue_col).isNull()).count()
    if null_count > 0:
        logger.warning(
            "%d record(s) have NULL sales_size retained (revenue unknown, cannot filter). "
            "Enrich via D&B / ZoomInfo before next run.",
            null_count,
        )

    # Below minimum
    below_df = (
        prospect_df
        .filter(F.col(revenue_col).isNotNull() & (F.col(revenue_col) < min_rev))
        .withColumn("prospect_filtered", F.lit(True).cast(BooleanType()))
        .withColumn(
            "filtered_reason",
            F.lit(FilterReason.REVENUE_INELIGIBLE_BELOW).cast(StringType()),
        )
    )

    # Above maximum
    above_df = (
        prospect_df
        .filter(F.col(revenue_col).isNotNull() & (F.col(revenue_col) > max_rev))
        .withColumn("prospect_filtered", F.lit(True).cast(BooleanType()))
        .withColumn(
            "filtered_reason",
            F.lit(FilterReason.REVENUE_INELIGIBLE_ABOVE).cast(StringType()),
        )
    )

    filtered_df = below_df.union(above_df)

    # In-range OR null revenue -> clean
    clean_df = prospect_df.filter(
        F.col(revenue_col).isNull()
        | ((F.col(revenue_col) >= min_rev) & (F.col(revenue_col) <= max_rev))
    )

    below_count = below_df.count()
    above_count = above_df.count()
    filtered_count = filtered_df.count()
    clean_count = clean_df.count()

    logger.info(
        "Revenue eligibility complete | below_min=%d | above_max=%d | "
        "total_filtered=%d | clean=%d",
        below_count,
        above_count,
        filtered_count,
        clean_count,
    )

    return filtered_df, clean_df
