import logging

import pyspark.sql.functions as F
from pyspark.sql import DataFrame

from utils import SOURCE_TYPE

logger = logging.getLogger(__name__)


def check_if_prospects_can_skipped(
    lead_master_df: DataFrame,
    previously_recommended_prospects_df: DataFrame,
) -> DataFrame:
    """Return prospects that can be skipped based on source type or previous recommendations.

    Skip conditions (union, deduplicated):
        1. PROSPECT_SOURCE_TYPE == 'Agent Sourced' and `PROSPECT_REFERRED_RM_CAI_ID` is not null.
        2. PROSPECT_ID already exists in rm_prospect_fitment (previously recommended).

    Parameters
    ----------
    lead_master_df : DataFrame
        Current batch of prospects to evaluate.
    previously_recommended_prospects_df : DataFrame
        Distinct PROSPECT_IDs already written to rm_prospect_fitment.

    Returns
    -------
    DataFrame
        Subset of lead_master_df rows that should be skipped (may be empty).
    """
    # Condition 1: Agent-sourced prospect with an explicit referred RM
    agent_sourced = lead_master_df.filter(
        (F.col("PROSPECT_SOURCE_TYPE") == SOURCE_TYPE)
        & F.col("PROSPECT_REFERRED_RM_CAI_ID").isNotNull()
    )

    # Condition 2: Prospect was already recommended in a previous pipeline run
    previously_recommended = lead_master_df.join(
        previously_recommended_prospects_df.select("PROSPECT_ID"),
        on="PROSPECT_ID",
        how="inner",
    )

    skippable = agent_sourced.unionByName(previously_recommended).distinct()

    skippable_count = skippable.count()
    logger.info("[skip] %d prospect(s) identified as skippable.", skippable_count)
    return skippable