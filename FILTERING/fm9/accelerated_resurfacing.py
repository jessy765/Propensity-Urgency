"""
fm9/accelerated_resurfacing.py
------------------------------
FM9: Accelerated Resurfacing check for recently-declined prospects.

Input : Prospects whose declined_date is within the last 12 months
        (output of FM4 Step 1 - decline_checker.py).

Logic :
  • identification_reason ∈ ACCELERATED_RESURFACING_LIST
      -> Resurface: populate resurfacing_trigger_event_type with
         the identification_reason, resurfacing_trigger_event_date with
         today's date. Prospect passes clean -> FM10.
  • identification_reason NOT in the list (or NULL)
      -> FILTERED_OUT (reason: DECLINED_IN_LAST_12_MONTHS)

Null handling: A NULL identification_reason is treated as "not on the
accelerated resurfacing list" -> FILTERED_OUT.
"""

import logging

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, StringType

from core.base_filter import FilterReason

logger = logging.getLogger(__name__)

# Default accelerated resurfacing identifiers
DEFAULT_ACCELERATED_LIST = ["ID1", "ID2", "ID12", "ID18"]


def check_resurfacing(
    recent_decline_df: DataFrame,
    resurfacing_list: list = None,
) -> tuple:
    """
    Evaluate recently-declined prospects for accelerated resurfacing eligibility.

    Parameters
    ----------
    recent_decline_df : Prospects with declined_date <= 12 months (from FM4).
    resurfacing_list  : Identification reason codes that qualify for resurfacing.
                        Defaults to [ID1, ID2, ID12, ID18].

    Returns
    -------
    (resurfaced_df, suppressed_df)
        resurfaced_df : On the accelerated list - resurfacing columns populated, passes clean.
        suppressed_df : NOT on the list - tagged FILTERED_OUT.
    """
    if resurfacing_list is None:
        resurfacing_list = DEFAULT_ACCELERATED_LIST

    input_count = recent_decline_df.count()
    logger.info(
        "Accelerated resurfacing check started | input_records=%d | list=%s",
        input_count, resurfacing_list,
    )

    # -------------------------------------------------------------------------
    # On the accelerated resurfacing list -> resurface
    # -------------------------------------------------------------------------
    on_list_condition = (
        F.col("identification_reason").isNotNull()
        & F.col("identification_reason").isin(resurfacing_list)
    )

    resurfaced_df = (
        recent_decline_df
        .filter(on_list_condition)
        .withColumn("resurfacing_trigger_event_type", F.col("identification_reason"))
        .withColumn("resurfacing_trigger_event_date", F.current_date())
    )

    # -------------------------------------------------------------------------
    # NOT on the list (or NULL) -> FILTERED_OUT
    # -------------------------------------------------------------------------
    suppressed_df = (
        recent_decline_df
        .filter(~on_list_condition)
        .withColumn("prospect_filtered", F.lit(True).cast(BooleanType()))
        .withColumn("filtered_reason", F.lit(FilterReason.DECLINED_IN_LAST_12_MONTHS).cast(StringType()))
    )

    resurfaced_count = resurfaced_df.count()
    suppressed_count = suppressed_df.count()

    logger.info(
        "Accelerated resurfacing complete | resurfaced=%d | suppressed=%d",
        resurfaced_count, suppressed_count,
    )

    return resurfaced_df, suppressed_df