"""
fm4/decline_checker.py
----------------------
FM4 Step 1: Check decline recency on each prospect.

Splits the incoming DataFrame into two buckets:

1. no_decline_or_stale_df
    - declined_date IS NULL  (no decline on record) -> skip FM4/FM9, pass clean
    - declined_date > threshold months ago          -> stale decline, pass clean

2. recent_decline_df
    - declined_date <= threshold months ago         -> forwarded to FM9
    (Accelerated Resurfacing) for further evaluation

Null handling: A NULL declined_date is treated as "no decline" and the prospect
passes through cleanly (no FM9 check required).
"""

import logging

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

logger = logging.getLogger(__name__)


def check_decline(
    prospect_df: DataFrame,
    months_threshold: int = 12,
) -> tuple:
    """
    Split prospects by decline recency.

    Parameters
    ----------
    prospect_df      : Prospects that passed FM1/FM2 filters.
    months_threshold : Number of months defining "recent" decline (default 12).

    Returns
    -------
    (no_decline_or_stale_df, recent_decline_df)
        no_decline_or_stale_df : NULL declined_date OR declined_date older than threshold.
        recent_decline_df      : declined_date within the last *months_threshold* months.
    """
    input_count = prospect_df.count()
    logger.info(
        "Decline check started | input_records=%d | threshold_months=%d",
        input_count, months_threshold,
    )

    # Cutoff date: today minus threshold months
    # A declined_date >= cutoff means the decline is recent (within threshold)
    cutoff = F.add_months(F.current_date(), -months_threshold)

    no_decline_or_stale_df = prospect_df.filter(
        F.col("declined_date").isNull()
        | (F.col("declined_date") < cutoff)
    )

    recent_decline_df = prospect_df.filter(
        F.col("declined_date").isNotNull()
        & (F.col("declined_date") >= cutoff)
    )

    no_decline_or_stale_count = no_decline_or_stale_df.count()
    recent_count              = recent_decline_df.count()

    logger.info(
        "Decline check complete | no_decline_or_stale=%d | recent_decline=%d",
        no_decline_or_stale_count, recent_count,
    )

    return no_decline_or_stale_df, recent_decline_df