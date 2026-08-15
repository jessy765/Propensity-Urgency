"""
fm10/fm10_pipeline.py
-------------------
FM10 - ME Assignment Routing Pipeline (Simplified - Region Only)

Runs in-memory on clean prospects that passed FM1 -> FM2 -> FM4/FM9 filters.
Routes each prospect to a Market Executive by matching on **region** only.

Tables used:
  lead_master   - source of clean prospects (read) and destination for
                  assigned_me_id (written by main.py via additive INSERT INTO).
  me_profile    - ME lookup table (region, me_id).

No overrides, no scoring engine, no me_assignment_results table.

Routing output columns added to source dataframe:
  assigned_me_id   INT          (NULL when unmatched)
  routing_basis    VARCHAR(50)  GEOGRAPHY   (NULL when unmatched)
  routing_status   VARCHAR(20)  MATCHED | UNMATCHED
  assignment_dt    TIMESTAMP    run timestamp (NULL when unmatched)
"""

import logging
from typing import Tuple

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType

from fm10.me_router import route_to_me

logger = logging.getLogger(__name__)

FILTER_ID = "FM10"
FILTER_NAME = "ME Assignment Routing"

# Prospects flagged as manually sourced bypass the NAICS/ZIP/CAI routing engine
# and are assigned an ME directly via a CAI join against ME_PROFILE.
SOURCE_TYPE_MANUAL = "manual"


class FM10Pipeline:
    """
    FM10 Assignment pipeline (region-only matching).

    Unlike FM1/FM2/FM4 (which extend BaseFMFilter and return filtered/clean splits),
    FM10 returns (assigned_df, unmatched_df) - all records are retained,
    just split by whether an ME could be assigned.

    Registered in registry.FM_ASSIGNMENT_PIPELINE.
    """

    def __init__(self, config: dict) -> None:
        self.config = config
        self.logger = logging.getLogger(
            f"{self.__class__.__module__}.{self.__class__.__name__}"
        )

    @property
    def filter_id(self) -> str:
        return FILTER_ID

    @property
    def filter_name(self) -> str:
        return FILTER_NAME

    def run(
        self,
        spark: SparkSession,
        prospect_df: DataFrame,
        me_df: DataFrame,
        **kwargs,
    ) -> Tuple[DataFrame, DataFrame]:
        """
        Execute FM10 ME assignment routing (region-only).

        Parameters
        ----------
        spark       : Active SparkSession.
        prospect_df : Clean prospects that passed FM1 -> FM2 -> FM4/FM9 filters.
        me_df       : ME_PROFILE records.

        Returns
        -------
        (assigned_df, unmatched_df)
            assigned_df : prospects with assigned_me_id set (routing_status='MATCHED')
            unmatched_df: prospects with no ME match      (routing_status='UNMATCHED')
        """
        self.logger.info("[FM10] Starting ME assignment routing ...")

        if prospect_df.isEmpty():
            self.logger.info("[FM10] No clean records to route; returning empty splits.")
            return (
                spark.createDataFrame([], prospect_df.schema),
                spark.createDataFrame([], prospect_df.schema),
            )

        # -------------------------------------------------------------------------
        # Split manual-sourced prospects from the rest.
        #   • source_type == "manual" -> assigned directly via CAI join (below)
        #   • everything else         -> routed by route_to_me
        # -------------------------------------------------------------------------
        if "source_type" in prospect_df.columns:
            is_manual = (
                F.lower(F.trim(F.col("source_type"))) == F.lit(SOURCE_TYPE_MANUAL)
            )
            manual_df     = prospect_df.filter(is_manual)
            non_manual_df = prospect_df.filter(~F.coalesce(is_manual, F.lit(False)))
            self.logger.info(
                "[FM10] Split prospects on source_type='%s' | "
                "manual rows -> direct CAI assignment | "
                "non-manual rows -> route_to_me",
                SOURCE_TYPE_MANUAL,
            )
        else:
            self.logger.warning(
                "[FM10] 'source_type' column not present; routing ALL prospects "
                "through route_to_me."
            )
            manual_df     = spark.createDataFrame([], prospect_df.schema)
            non_manual_df = prospect_df

        has_manual = not manual_df.isEmpty()
        self.logger.info(
            "[FM10] Manual-sourced prospects present=%s", has_manual
        )

        # -------------------------------------------------------------------------
        # Route non-manual prospects to MEs (NAICS -> ZIP -> CAI -> ME, region fallback)
        # -------------------------------------------------------------------------
        source_db = self.config["database"]["source_db"]
        self.logger.info(
            "[FM10] Routing non-manual prospects to MEs | mapping_db=%s ...", source_db
        )
        assigned_df, unmatched_df = route_to_me(spark, non_manual_df, me_df, source_db)
        self.logger.info(
            "[FM10] route_to_me complete | assigned=%s | unmatched=%s",
            "non-empty" if not assigned_df.isEmpty() else "empty",
            "non-empty" if not unmatched_df.isEmpty() else "empty",
        )

        # -------------------------------------------------------------------------
        # Assign manual-sourced prospects directly via CAI join and merge
        # them into assigned_df.
        # -------------------------------------------------------------------------
        if has_manual:
            self.logger.info(
                "[FM10] Assigning manual-sourced prospects via CAI join "
                "(prospect.cai = me_profile.cai_id) ..."
            )
            manual_assigned_df = self._assign_manual_overrides(manual_df, me_df)
            assigned_df = assigned_df.unionByName(
                manual_assigned_df, allowMissingColumns=True
            )
            self.logger.info(
                "[FM10] Merged manual assignments into assigned_df."
            )
        else:
            self.logger.info(
                "[FM10] No manual-sourced prospects to assign; skipping CAI join."
            )

        self.logger.info(
            "[FM10] Complete | assigned=%s | unmatched=%s",
            "non-empty" if not assigned_df.isEmpty() else "empty",
            "non-empty" if not unmatched_df.isEmpty() else "empty",
        )

        return assigned_df, unmatched_df

    def _assign_manual_overrides(
        self,
        manual_df: DataFrame,
        me_df:     DataFrame,
    ) -> DataFrame:
        """
        Assign manually-sourced prospects an ME by joining `manual_df` to
        `me_df` on the CAI column.

            prospect.cai = me_profile.cai_id
              -> assigned_me_id = me_profile.me_id
              -> me_name        = me_profile.me_name

        Output columns mirror route_to_me's assigned_df so the two can be
        combined with unionByName.
        """
        # Drop pre-existing output columns to avoid ambiguity after the join.
        cols_to_drop = [c for c in ["assigned_me_id", "me_name", "routing_basis",
                                    "routing_status", "assignment_dt"]
                        if c in manual_df.columns]
        manual_clean = manual_df
        for c in cols_to_drop:
            manual_clean = manual_clean.drop(c)

        me_sel = me_df.select(
            F.col("cai_id").alias("_me_cai_id"),
            F.col("me_id").alias("_me_id"),
            F.col("me_name").alias("_me_name"),
        )

        return (
            manual_clean.join(
                me_sel,
                manual_clean["cai"] == me_sel["_me_cai_id"],
                "left",
            )
            .withColumn("assigned_me_id", F.col("_me_id").cast(IntegerType()))
            .withColumn("me_name",        F.col("_me_name").cast(StringType()))
            .withColumn("assignment_dt",  F.current_timestamp())
            .drop("_me_cai_id", "_me_id", "_me_name")
        )

    def __repr__(self) -> str:
        return f"<{self.filter_id}: {self.filter_name}>"