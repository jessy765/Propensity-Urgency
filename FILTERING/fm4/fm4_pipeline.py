"""
fm4/fm4_pipeline.py
-------------------
FM4: Decline Check and Accelerated Resurfacing Filter

Orchestrates two sub-steps in sequence:
  Step 1. Decline recency check     (fm4/decline_checker.py)
  Step 2. Accelerated resurfacing (fm9/accelerated_resurfacing.py)

Flow
----
  prospect_df
     |
     +- Step 1: check_decline --------------------------+
     |    |                                             |
     |    +- no_decline_or_stale_df -> CLEAN            |
     |    L_ recent_decline_df -> Step 2                |
     |                                                  |
     +- Step 2: check_resurfacing ----------------------+
          |
          +- resurfaced_df -> CLEAN
          L_ suppressed_df -> FILTERED_OUT

clean_df    = no_decline_or_stale_df U resurfaced_df
filtered_df = suppressed_df
"""

import logging
from functools import reduce
from typing import Tuple

from pyspark.sql import DataFrame, SparkSession

from core.base_filter import BaseFMFilter
from fm4.decline_checker import check_decline
from fm9.accelerated_resurfacing import check_resurfacing

logger = logging.getLogger(__name__)


class FM4Pipeline(BaseFMFilter):

    @property
    def filter_id(self) -> str:
        return "FM4"

    @property
    def filter_name(self) -> str:
        return "Decline Check and Accelerated Resurfacing"

    def run(
        self,
        spark: SparkSession,
        prospect_df: DataFrame,
        **kwargs,
    ) -> Tuple[DataFrame, DataFrame]:
        """
        Execute FM4.

        Optional kwargs
        ---------------
        months_threshold : int  - override decline recency window (default 12).
        resurfacing_list : list - override accelerated resurfacing IDs.
        
        Returns
        -------
        (filtered_df, clean_df)
        """
        fm4_cfg          = self.config.get("fm4", {})
        months_threshold = kwargs.get(
            "months_threshold",
            fm4_cfg.get("months_threshold", 12),
        )
        resurfacing_list = kwargs.get(
            "resurfacing_list",
            fm4_cfg.get("resurfacing_list", None),
        )

        # -------------------------------------------------------------------------
        # Step 1 - Decline recency check
        # -------------------------------------------------------------------------
        self.logger.info("[FM4] Step 1: Decline recency check")
        no_decline_or_stale_df, recent_decline_df = check_decline(
            prospect_df, months_threshold
        )

        clean_parts = [no_decline_or_stale_df]

        # -------------------------------------------------------------------------
        # Step 2 - Accelerated resurfacing (only if Step 1 found recent declines)
        # -------------------------------------------------------------------------
        recent_count = recent_decline_df.count()

        if recent_count > 0:
            self.logger.info(
                "[FM4] Step 2: Accelerated resurfacing (%d recently-declined prospects)",
                recent_count,
            )
            resurfaced_df, suppressed_df = check_resurfacing(
                recent_decline_df, resurfacing_list
            )
            clean_parts.append(resurfaced_df)
            filtered_df = suppressed_df
        else:
            self.logger.info(
                "[FM4] Step 2: Accelerated resurfacing SKIPPED "
                "(no recently-declined prospects)"
            )
            filtered_df = spark.createDataFrame([], prospect_df.schema)

        # -------------------------------------------------------------------------
        # Combine clean records from both steps
        # -------------------------------------------------------------------------
        clean_df = reduce(DataFrame.union, clean_parts)

        self.logger.info(
            "[FM4] Complete | total_filtered=%d | total_clean=%d",
            filtered_df.count(), clean_df.count(),
        )

        return filtered_df, clean_df