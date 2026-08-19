"""
fm2/fm2_pipeline.py
------------------
FM2 - Hierarchy then revenue (bigger spec).

Step 1. resolve_hierarchy   -> suppressed_df + resolved_df
Step 2. check_revenue_eligibility on resolved_df only

Does not raise a missing parent or retain US-sub-of-foreign-parent.
"""

import logging
from functools import reduce
from typing import Tuple

from pyspark.sql import DataFrame, SparkSession

from core.base_filter import BaseFMFilter
from fm2.hierarchy_resolver import resolve_hierarchy
from fm2.revenue_eligibility import check_revenue_eligibility

logger = logging.getLogger(__name__)


class FM2Pipeline(BaseFMFilter):

    @property
    def filter_id(self) -> str:
        return "FM2"

    @property
    def filter_name(self) -> str:
        return "Revenue Eligibility and Hierarchy Filter"

    def run(
        self,
        spark: SparkSession,
        prospect_df: DataFrame,
        **kwargs,
    ) -> Tuple[DataFrame, DataFrame]:
        """
        Execute FM2.

        1. Hierarchy: non-US + subsidiaries -> filtered_df.
           resolved_df continues to revenue.
        2. Revenue: outside config range -> filtered_df.
           In range (or null revenue) -> clean_df (next FM).

        Returns
        -------
        (filtered_df, clean_df)
        """
        fm2_cfg = self.config["fm2"]
        all_filtered = []

        # -------------------------------------------------------------------------
        # Step 1 - Hierarchy resolution
        # -------------------------------------------------------------------------
        self.logger.info("[FM2] Step 1: Hierarchy resolution")
        suppressed_df, resolved_clean_df = resolve_hierarchy(
            spark,
            prospect_df,
            fm2_cfg,
        )

        suppressed_count = suppressed_df.count()
        self.logger.info(
            "[FM2] Hierarchy result | suppressed=%d | retained_for_rev_check=%d",
            suppressed_count, resolved_clean_df.count(),
        )

        if suppressed_count > 0:
            all_filtered.append(suppressed_df)

        # -------------------------------------------------------------------------
        # Step 2 - Revenue eligibility (active rows only)
        # -------------------------------------------------------------------------
        self.logger.info("[FM2] Step 2: Revenue eligibility check")
        rev_filtered_df, clean_df = check_revenue_eligibility(resolved_clean_df, fm2_cfg)

        rev_filtered_count = rev_filtered_df.count()
        self.logger.info(
            "[FM2] Revenue filter result | filtered=%d | clean=%d",
            rev_filtered_count, clean_df.count(),
        )

        if rev_filtered_count > 0:
            all_filtered.append(rev_filtered_df)

        # -------------------------------------------------------------------------
        # Combine all FM2 filtered records
        # -------------------------------------------------------------------------
        if all_filtered:
            filtered_df = reduce(DataFrame.union, all_filtered)
        else:
            filtered_df = spark.createDataFrame([], prospect_df.schema)

        self.logger.info(
            "[FM2] Complete | total_filtered=%d | total_clean=%d",
            filtered_df.count(), clean_df.count(),
        )

        return filtered_df, clean_df
