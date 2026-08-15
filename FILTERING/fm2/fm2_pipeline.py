"""
fm2/fm2_pipeline.py
-------------------
FM2 - Revenue Eligibility and Hierarchy Filter

Orchestrates FM2 sub-steps in sequence:
  Step 1. Hierarchy resolution     (fm2/hierarchy_resolver.py)
  Step 2. Revenue eligibility      (fm2/revenue_eligibility.py)

Records suppressed in Step 1 do not proceed to Step 2.
"""

import logging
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

        Steps
        -----
        1. Resolve parent/subsidiary hierarchy.
           Suppressed subsidiaries -> filtered_df.
           Retained records (including non-subsidiaries) -> proceed to Step 2.
        2. Check revenue eligibility against middle-market thresholds.
           Outside range -> filtered_df.
           In range      -> clean_df (passed to next FM or written as READY_TO_SCORE).

        Returns
        -------
        (filtered_df, clean_df)
        """
        db_cfg = self.config["database"]
        fm2_cfg = self.config["fm2"]

        all_filtered = []

        # ------------------------------------------------------------------
        # Step 1 - Hierarchy resolution
        # ------------------------------------------------------------------
        self.logger.info("[FM2] Step 1: Hierarchy resolution")
        hierarchy_result = resolve_hierarchy(
            spark,
            prospect_df,
            fm2_cfg,
            db_cfg["source_db"],
            db_cfg["source_table"],
        )

        # resolve_hierarchy returns (suppressed_df, resolved_clean_df, new_parent_rows)
        suppressed_df, resolved_clean_df, new_parent_rows = hierarchy_result

        suppressed_count = suppressed_df.count()
        new_parent_count = new_parent_rows.count() if new_parent_rows is not None else 0

        self.logger.info(
            "[FM2] Hierarchy result | suppressed=%d | retained_for_rev_check=%d | new_parent_rows=%d",
            suppressed_count,
            resolved_clean_df.count(),
            new_parent_count,
        )

        if suppressed_count > 0:
            all_filtered.append(suppressed_df)

        if new_parent_count > 0:
            self.logger.info(
                "[FM2] %d new parent record(s) to be raised "
                "inserting via hive_client (production: implement in persist step).",
                new_parent_count,
            )

        # Production: call hive_client.insert_new_prospects(spark, db, table, new_parent_rows)

        # ------------------------------------------------------------------
        # Step 2 - Revenue eligibility
        # ------------------------------------------------------------------
        self.logger.info("[FM2] Step 2: Revenue eligibility check")
        rev_filtered_df, clean_df = check_revenue_eligibility(resolved_clean_df, fm2_cfg)

        rev_filtered_count = rev_filtered_df.count()
        self.logger.info(
            "[FM2] Revenue filter result | filtered=%d | clean=%d",
            rev_filtered_count,
            clean_df.count(),
        )

        if rev_filtered_count > 0:
            all_filtered.append(rev_filtered_df)

        # ------------------------------------------------------------------
        # Combine all FM2 filtered records
        # ------------------------------------------------------------------
        if all_filtered:
            from functools import reduce
            filtered_df = reduce(DataFrame.union, all_filtered)
        else:
            filtered_df = spark.createDataFrame([], prospect_df.schema)

        self.logger.info(
            "[FM2] Complete | total_filtered=%d | total_clean=%d",
            filtered_df.count(),
            clean_df.count(),
        )

        return filtered_df, clean_df