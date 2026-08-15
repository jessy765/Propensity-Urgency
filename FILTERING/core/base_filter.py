"""
core/base_filter.py
-------------------
Abstract base class for all Feature Module (FM) filters, plus shared constants.

Adding a new FM:
  1. Create a folder fm<N>/
  2. Implement a class that extends BaseFMFilter
  3. Register it in registry.py <- that is the ONLY file that needs to change
"""

from abc import ABC, abstractmethod
from typing import Tuple

from pyspark.sql import DataFrame, SparkSession


# ------------------------------------------------------------------
# Shared constants
# ------------------------------------------------------------------


class FilterReason:
    """
    Canonical values written to lead_master.filtered_reason.
    Use these constants everywhere; never hard-code strings in filter logic.
    """

    EXISTING_CLIENT_COVERED  = "CLIENT_MATCH"
    PCO_COVERED              = "CLIENT_MATCH"
    INDIVIDUAL_OWNER         = "CLIENT_MATCH"
    INTRA_LIST_DUPLICATE     = "INTRA_LIST_DUPLICATE"
    RECENT_MATCH_DUPLICATE   = "RECENT_MATCH_DUPLICATE"
    REVENUE_INELIGIBLE_BELOW = "REVENUE_INELIGIBLE"
    REVENUE_INELIGIBLE_ABOVE = "REVENUE_INELIGIBLE"
    SUBSIDIARY_SUPPRESSED    = "SUBSIDIARY_SUPPRESSED"
    NON_US_SUPPRESSED        = "NON_US_SUPPRESSED"
    DECLINED_IN_LAST_12_MONTHS = "DECLINED_IN_LAST_12_MONTHS"


class ProspectStatus:
    """
    Full lifecycle status flow for lead_master.status.
    Additive-only: original READY rows are never updated or archived.

    Research Pod
      READY              -> initial state from upstream research pod (stays forever)

    FM1 / FM2 filter phase  (appended rows)
      FILTERED_OUT       -> failed client match, dedup, hierarchy, or revenue check

    FM10 assignment phase   (appended rows)
      READY_TO_SCORE     -> passed all filters; ME assigned or queued for review
                            (routing_status carries MATCHED / UNMATCHED distinction)
    """

    READY           = "READY"
    FILTERED_OUT     = "FILTERED_OUT"
    READY_TO_SCORE  = "READY_TO_SCORE"
    READY_TO_PUSH_S = "READY_TO_PUSH_S"


# ------------------------------------------------------------------
# Abstract base
# ------------------------------------------------------------------


class BaseFMFilter(ABC):
    """
    Contract every FM filter module must satisfy.

    Design rules enforced by this base:
    • run() must NOT modify any column except prospect_filtered and filtered_reason.
    • filtered_df rows -> prospect_filtered=True, filtered_reason set to a FilterReason
    • clean_df rows    -> returned exactly as received (no mutation).
    • FMs are stateless; all state lives in the Hive table and the config dict.
    """

    def __init__(self, config: dict) -> None:
        import logging
        self.config = config
        self.logger = logging.getLogger(
            f"{self.__class__.__module__}.{self.__class__.__name__}"
        )

    @property
    @abstractmethod
    def filter_id(self) -> str:
        """Short identifier shown in logs, e.g. 'FM1'."""

    @property
    @abstractmethod
    def filter_name(self) -> str:
        """Human-readable name shown in logs."""

    @abstractmethod
    def run(
        self,
        spark: SparkSession,
        prospect_df: DataFrame,
        **kwargs,
    ) -> Tuple[DataFrame, DataFrame]:
        """
        Execute filter logic.

        Parameters
        ----------
        spark       : Active SparkSession (Hive-enabled in production).
        prospect_df : READY prospects not yet filtered by any prior FM.
        **kwargs    : Reserved for FM-specific supplemental data.

        Returns
        -------
        (filtered_df, clean_df)
        """

    def __repr__(self) -> str:
        return f"<{self.filter_id}: {self.filter_name}>"