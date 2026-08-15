"""
fm10/me_router.py
------------------
FM10 Core: Assign each clean prospect an ME (assigned_me_id + me_name).

Matching flow
-------------
A flag-driven market-code routing flow (no region logic anywhere).

Step 1 : NAICS mapping    : lead_master.naics_industry_group_code =
                            naics_mapping.naics_code (LEFT JOIN -> brings flags).
                            No NAICS match -> GI path (Step 4).
Step 2 : ZIP mapping      : lead_master.zipcode = zip_mapping.zip_code
                            (LEFT JOIN -> brings the 6 market-code columns).
Step 3 : Flag selection   : if a flag (on naics_mapping) is TRUE, route through
                            its matching market-code column (on zip_mapping):
                            dfs_flag        -> dfs_market_code
                            creb_flag       -> creb_market_code
                            henfp_flag      -> henfp_market_code
                            htrsa_flag      -> htrsa_market_code
                            restaurant_flag -> restaurant_group_market_code
Step 4 : GI path          : if none of the 5 flags is TRUE (or NAICS unmatched),
                            route through mm_market_code (gi_flag value is
                            irrelevant; mm_market_code is the default).
Step 5 : Market->CAI      : selected_market_code = me_mapping_table.hierarchy_code_5dot
                            (LEFT JOIN -> cai), then me_mapping_table.cai =
                            me_profile.cai (LEFT JOIN -> me_id, me_name).
Step 6 : Resolve MEs      : multiple ME rows -> take the lowest me_id.

Output columns added to prospect rows:
  assigned_me_id   INT         ME's me_id (NULL when no ME matched)
  me_name          STRING      ME's name (NULL when no ME matched)
  assignment_dt    TIMESTAMP   timestamp of this assignment run

Tables read by this module: naics_mapping, zip_mapping, me_mapping_table (the
three mapping tables are read here only). me_profile is supplied by the caller.
"""

import logging

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import Window
from pyspark.sql.types import IntegerType, StringType, TimestampType

logger = logging.getLogger(__name__)


# -------------------------------------------------------------------------
# Mapping-table readers (owned by me_router)
# -------------------------------------------------------------------------

def _read_naics_mapping(spark: SparkSession, db: str) -> DataFrame:
    """Read NAICS -> routing flags (dfs/creb/henfp/htrsa/restaurant/gi)."""
    logger.info("Reading NAICS mapping | source=%s.naics_mapping", db)
    return spark.sql(
        "SELECT naics_code, dfs_flag, creb_flag, henfp_flag, htrsa_flag, "
        f"restaurant_flag, gi_flag FROM {db}.naics_mapping"
    )


def _read_zip_mapping(spark: SparkSession, db: str) -> DataFrame:
    """Read ZIP -> the 6 market-code columns."""
    logger.info("Reading ZIP mapping | source=%s.zip_mapping", db)
    return spark.sql(
        "SELECT zip_code, dfs_market_code, creb_market_code, henfp_market_code, "
        f"htrsa_market_code, restaurant_group_market_code, mm_market_code "
        f"FROM {db}.zip_mapping"
    )


def _read_me_mapping(spark: SparkSession, db: str) -> DataFrame:
    """Read market hierarchy code -> CAI."""
    logger.info("Reading ME mapping | source=%s.me_mapping_table", db)
    return spark.sql(
        f"SELECT hierarchy_code_5dot, cai FROM {db}.me_mapping_table"
    )


# -------------------------------------------------------------------------
# Flag-driven market-code ME matching
# -------------------------------------------------------------------------

def route_to_me(
    spark: SparkSession,
    prospect_df: DataFrame,
    me_df: DataFrame,
    db: str,
) -> tuple:
    """
    Assign every clean prospect an ME via the flag-driven market-code flow.

    Parameters
    ----------
    spark       : Active SparkSession.
    prospect_df : Clean prospects that passed FM1 -> FM2 -> FM4/FM9 filters.
    me_df       : Full ME_PROFILE dataset (me_id, cai, me_name, ...).
    db          : Database holding naics_mapping, zip_mapping, me_mapping_table.

    Returns
    -------
    (matched_df, unmatched_df)
        matched_df   : prospects with assigned_me_id + me_name set.
        unmatched_df : prospects with no ME matched (assigned_me_id IS NULL).
    """
    logger.info(
        "ME routing started | flow=NAICS->ZIP->flag market code->CAI->ME | db=%s", db
    )

    if prospect_df.isEmpty():
        logger.info("No prospects to route.")
        empty = spark.createDataFrame([], prospect_df.schema)
        return empty, empty

    # -------------------------------------------------------------------------
    # Drop pre-existing output columns to avoid ambiguity after joins.
    # -------------------------------------------------------------------------
    cols_to_drop = [c for c in ["assigned_me_id", "me_name", "routing_basis",
                                "routing_status", "assignment_dt"]
                    if c in prospect_df.columns]
    prospect_clean = prospect_df
    for c in cols_to_drop:
        prospect_clean = prospect_clean.drop(c)

    # -------------------------------------------------------------------------
    # Read the three mapping tables (owned by me_router).
    # -------------------------------------------------------------------------
    logger.info("Loading mapping tables (naics_mapping, zip_mapping, me_mapping_table) ...")
    naics_df  = _read_naics_mapping(spark, db)
    zip_df    = _read_zip_mapping(spark, db)
    me_map_df = _read_me_mapping(spark, db)

    # ME profile lookup (cai -> me_id, me_name).
    logger.info("Building ME profile lookup (me_id, cai, me_name) ...")
    me_sel = (
        me_df.select(
            F.col("me_id").alias("_me_id"),
            F.col("cai").alias("_me_cai"),
            F.col("me_name").alias("_me_name"),
        )
        .filter(F.col("_me_id").isNotNull())
    )

    # =========================================================================
    # Step 1 - NAICS mapping (LEFT JOIN -> flags). No match -> GI path.
    # =========================================================================
    logger.info(
        "Step 1 | NAICS mapping | LEFT JOIN lead_master.naics_industry_group_code = "
        "naics_mapping.naics_code | unmatched NAICS routes to GI path"
    )
    s1 = prospect_clean.join(
        naics_df,
        prospect_clean["naics_industry_group_code"] == naics_df["naics_code"],
        "left",
    )

    # =========================================================================
    # Step 2 - ZIP mapping (LEFT JOIN -> the 6 market-code columns).
    # =========================================================================
    logger.info(
        "Step 2 | ZIP mapping | LEFT JOIN lead_master.zipcode = zip_mapping.zip_code"
    )
    s2 = s1.join(zip_df, s1["zipcode"] == zip_df["zip_code"], "left")

    # =========================================================================
    # Steps 3 & 4 - Select market code from the active flag, else GI.
    # =========================================================================
    logger.info(
        "Step 3/4 | Selecting market code | flag TRUE -> matching market code, "
        "else GI path -> mm_market_code"
    )

    selected_market_code = (
        F.when(F.coalesce(naics_df["dfs_flag"], F.lit(False)),
               zip_df["dfs_market_code"])
        .when(F.coalesce(naics_df["creb_flag"], F.lit(False)),
              zip_df["creb_market_code"])
        .when(F.coalesce(naics_df["henfp_flag"], F.lit(False)),
              zip_df["henfp_market_code"])
        .when(F.coalesce(naics_df["htrsa_flag"], F.lit(False)),
              zip_df["htrsa_market_code"])
        .when(F.coalesce(naics_df["restaurant_flag"], F.lit(False)),
              zip_df["restaurant_group_market_code"])
        .otherwise(zip_df["mm_market_code"])
    )

    s2 = s2.select(
        prospect_clean["prospect_id"],
        selected_market_code.alias("market_code"),
    )

    # =========================================================================
    # Step 5 - market_code -> CAI -> ME profile.
    # =========================================================================
    logger.info(
        "Step 5 | Market->CAI | LEFT JOIN market_code = me_mapping_table.hierarchy_code_5dot"
    )
    s5 = s2.join(
        me_map_df,
        s2["market_code"] == me_map_df["hierarchy_code_5dot"],
        "left",
    ).select(s2["prospect_id"], me_map_df["cai"])

    logger.info(
        "Step 5 | CAI->ME profile | LEFT JOIN me_mapping_table.cai = me_profile.cai"
    )
    s5 = s5.join(
        me_sel, s5["cai"] == me_sel["_me_cai"], "left"
    ).select(
        s5["prospect_id"], me_sel["_me_id"], me_sel["_me_name"],
    )

    # =========================================================================
    # Step 6 - Resolve multiple ME rows: take the lowest me_id.
    # =========================================================================
    logger.info("Step 6 | Resolve multiple MEs | pick lowest me_id")
    rank_w = Window.partitionBy("prospect_id").orderBy(F.col("_me_id").asc_nulls_last())

    me_mapped = (
        s5.withColumn("_rk", F.row_number().over(rank_w))
        .filter(F.col("_rk") == 1)
        .select(
            "prospect_id",
            F.col("_me_id").alias("m_me_id"),
            F.col("_me_name").alias("m_me_name"),
        )
    )

    routed = (
        prospect_clean.join(me_mapped, "prospect_id", "left")
        .withColumn("assigned_me_id", F.col("m_me_id").cast(IntegerType()))
        .withColumn("me_name",        F.col("m_me_name").cast(StringType()))
        .withColumn(
            "assignment_dt",
            F.when(F.col("m_me_id").isNotNull(), F.current_timestamp())
            .otherwise(F.lit(None).cast(TimestampType())),
        )
        .drop("m_me_id", "m_me_name")
    )

    matched_df   = routed.filter(F.col("assigned_me_id").isNotNull())
    unmatched_df = routed.filter(F.col("assigned_me_id").isNull())

    if unmatched_df.isEmpty():
        logger.info("ME routing complete | every prospect assigned an ME.")
    else:
        logger.warning(
            "ME routing complete | some prospects had no ME match and remain "
            "unassigned (assigned_me_id IS NULL)."
        )

    return matched_df, unmatched_df