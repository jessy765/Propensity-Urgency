"""RM1 - Industry Capability Assessment.

Compares each prospect's NAICS code to the NAICS codes of each eligible RM's
existing clients (from rm_client_mapping). Two-pass classification hierarchy:

    Pass 1 - Client NAICS (primary):
        4-digit NAICS exact match on clients  -> Ideal Fit
        2-digit sector match on clients       -> Good Fit

    Pass 2 - Prospect NAICS fallback (if no client match found):
        4-digit or 2-digit match on RM's existing assigned prospects -> Good Fit

    No match in either pass -> Other RM

The fallback to prospect NAICS ensures RMs without a matching client portfolio
(e.g. new RMs or those working in a new sector) are not unfairly penalised.
Prospect-backed matches are capped at Good Fit to distinguish proven (client)
from in-progress (prospect) capability.

Also derives SIMILAR_CLIENTS and SIMILAR_PROSPECTS: for each RM-prospect pair,
lists the RM's existing clients/prospects whose NAICS matches the incoming
prospect's NAICS (4- or 2-digit). Self-comparison is excluded from
SIMILAR_PROSPECTS so the incoming prospect never appears in its own list.

Input:
    - eligible_df: eligible RM-prospect pairs (from RM18)
    - prospects_df: prospect master with PROSPECT_NAICS_CODE
    - rm_client_mapping_df: RM-to-client mapping with CLIENT_NAICS_CODE
    - rm_prospect_mapping_df: existing RM-to-prospect mapping with PROSPECT_NAICS_CODE

Output:
    DataFrame with columns:
        PROSPECT_ID, RM_CAI_ID, CAPABILITY_CATEGORY,
        SIMILAR_CLIENTS, SIMILAR_CLIENTS_COUNT,
        SIMILAR_PROSPECTS, SIMILAR_PROSPECTS_COUNT
"""

import logging
from typing import Dict, List

import pyspark.sql.functions as F
from pyspark.sql import DataFrame

from utils.config import IDEAL_FIT, GOOD_FIT, OTHER_RMS

logger = logging.getLogger(__name__)


# -----------------------------------------------------------------------------
# Public entry point
# -----------------------------------------------------------------------------

def join_and_classify_naics_capability(
    eligible_df: DataFrame,
    prospects_df: DataFrame,
    rm_client_mapping_df: DataFrame,
    rm_prospect_mapping_df: DataFrame,
) -> DataFrame:
    """Two-pass NAICS capability classification.

    Composes the private pipeline steps in order:
        1. Validate inputs
        2. Attach prospect NAICS substrings to eligible pairs
        3. Build per-RM client NAICS sets (Pass 1)
        4. Build per-RM prospect NAICS sets (Pass 2 fallback)
        5. Classify each pair
        6. Derive SIMILAR_CLIENTS aggregation
        7. Derive SIMILAR_PROSPECTS aggregation
        8. Assemble final output

    Parameters
    ----------
    eligible_df : DataFrame
        Columns: PROSPECT_ID, RM_CAI_ID, RM_NAME, ME_CAI_ID, ME_NAME
    prospects_df : DataFrame
        Columns include: PROSPECT_ID, PROSPECT_NAICS_CODE
    rm_client_mapping_df : DataFrame
        Columns include: RM_CAI_ID, CLIENT_ID, CLIENT_NAME, CLIENT_NAICS_CODE
    rm_prospect_mapping_df : DataFrame
        Columns include: RM_CAI_ID, PROSPECT_ID, PROSPECT_NAME, PROSPECT_NAICS_CODE

    Returns
    -------
    DataFrame
        Columns: PROSPECT_ID, RM_CAI_ID, CAPABILITY_CATEGORY,
                 SIMILAR_CLIENTS, SIMILAR_CLIENTS_COUNT,
                 SIMILAR_PROSPECTS, SIMILAR_PROSPECTS_COUNT

    Raises
    ------
    ValueError
        If any required input DataFrame is missing an expected column.
    RuntimeError
        If any pipeline step fails unexpectedly.
    """
    _validate_inputs(eligible_df, prospects_df, rm_client_mapping_df, rm_prospect_mapping_df)

    try:
        classified = _classify(
            _fill_empty_naics_sets(
                _attach_prospect_naics_sets(rm_prospect_mapping_df)(
                    _attach_client_naics_sets(rm_client_mapping_df)(
                        _attach_prospect_naics(prospects_df)(eligible_df)
                    )
                )
            )
        )
    except Exception as exc:
        raise RuntimeError(f"[RM1] NAICS classification failed: {exc}") from exc

    try:
        similar_clients_agg = _aggregate_similar_clients(
            eligible_df, prospects_df, rm_client_mapping_df
        )
    except Exception as exc:
        raise RuntimeError(f"[RM1] SIMILAR_CLIENTS derivation failed: {exc}") from exc

    try:
        similar_prospects_agg = _aggregate_similar_prospects(
            eligible_df, prospects_df, rm_prospect_mapping_df
        )
    except Exception as exc:
        raise RuntimeError(f"[RM1] SIMILAR_PROSPECTS derivation failed: {exc}") from exc

    try:
        result = _assemble_output(classified, similar_clients_agg, similar_prospects_agg)
    except Exception as exc:
        raise RuntimeError(f"[RM1] Final output assembly failed: {exc}") from exc

    logger.info("[RM1] Classification complete.")
    return result


# -----------------------------------------------------------------------------
# Pipeline steps - each is a pure DataFrame -> DataFrame transformation
# -----------------------------------------------------------------------------

def _attach_prospect_naics(prospects_df: DataFrame):
    """Return a function that joins prospect NAICS onto an eligible-pairs DataFrame.

    Prospects with a NULL NAICS code are retained - they fall through all
    WHEN clauses in _classify and correctly land in Other RM.
    substring() on NULL returns NULL, so null keys never match any set.
    """
    def _apply(eligible_df: DataFrame) -> DataFrame:
        logger.debug("[RM1] Step 1: Joining prospect NAICS onto eligible pairs.")
        return (
            eligible_df
            .join(prospects_df.select("PROSPECT_ID", "PROSPECT_NAICS_CODE"), on="PROSPECT_ID", how="inner")
            .withColumn("prospect_naics_4", F.substring("PROSPECT_NAICS_CODE", 1, 4))
            .withColumn("prospect_naics_2", F.substring("PROSPECT_NAICS_CODE", 1, 2))
        )
    return _apply


def _attach_client_naics_sets(rm_client_mapping_df: DataFrame):
    """Return a function that left-joins per-RM client NAICS sets (Pass 1).

    collect_set excludes NULLs automatically - no extra filter needed.
    """
    def _apply(df: DataFrame) -> DataFrame:
        logger.debug("[RM1] Pass 1: Building client NAICS sets per RM.")
        client_sets = (
            rm_client_mapping_df
            .withColumn("CLIENT_NAICS_4", F.substring("CLIENT_NAICS_CODE", 1, 4))
            .withColumn("CLIENT_NAICS_2", F.substring("CLIENT_NAICS_CODE", 1, 2))
            .groupBy("RM_CAI_ID")
            .agg(
                F.collect_set("CLIENT_NAICS_4").alias("rm_client_naics_4_set"),
                F.collect_set("CLIENT_NAICS_2").alias("rm_client_naics_2_set"),
            )
        )
        return df.join(client_sets, on="RM_CAI_ID", how="left")
    return _apply


def _attach_prospect_naics_sets(rm_prospect_mapping_df: DataFrame):
    """Return a function that left-joins per-RM existing-prospect NAICS sets (Pass 2 fallback).

    The incoming prospect is not yet in rm_prospect_mapping, so no
    self-comparison risk at this aggregation stage.
    """
    def _apply(df: DataFrame) -> DataFrame:
        logger.debug("[RM1] Pass 2: Building existing-prospect NAICS sets per RM (fallback).")
        prospect_sets = (
            rm_prospect_mapping_df
            .select("RM_CAI_ID", "PROSPECT_NAICS_CODE")
            .withColumn("EP_NAICS_4", F.substring("PROSPECT_NAICS_CODE", 1, 4))
            .withColumn("EP_NAICS_2", F.substring("PROSPECT_NAICS_CODE", 1, 2))
            .groupBy("RM_CAI_ID")
            .agg(
                F.collect_set("EP_NAICS_4").alias("rm_prospect_naics_4_set"),
                F.collect_set("EP_NAICS_2").alias("rm_prospect_naics_2_set"),
            )
        )
        return df.join(prospect_sets, on="RM_CAI_ID", how="left")
    return _apply


def _fill_empty_naics_sets(df: DataFrame) -> DataFrame:
    """Replace NULLs from left joins with empty arrays.

    array_contains(NULL, x) returns NULL (not False), which would cause
    the WHEN chain to skip a branch incorrectly. Empty arrays return False.
    """
    return (
        df
        .withColumn("rm_client_naics_4_set", F.coalesce("rm_client_naics_4_set", F.array()))
        .withColumn("rm_client_naics_2_set", F.coalesce("rm_client_naics_2_set", F.array()))
        .withColumn("rm_prospect_naics_4_set", F.coalesce("rm_prospect_naics_4_set", F.array()))
        .withColumn("rm_prospect_naics_2_set", F.coalesce("rm_prospect_naics_2_set", F.array()))
    )


def _classify(df: DataFrame) -> DataFrame:
    """Apply two-pass NAICS classification, returning CAPABILITY_CATEGORY.

    Pass 1 is evaluated first; an RM that matches Pass 1 is NOT re-evaluated
    by Pass 2. Prospect-backed matches are capped at Good Fit.
    """
    logger.debug("[RM1] Step 3: Applying NAICS classification (Pass 1 -> Pass 2 -> Other RM).")
    return df.withColumn(
        "CAPABILITY_CATEGORY",
        F.when(
            # Pass 1a: client 4-digit exact match -> Ideal Fit
            F.array_contains("rm_client_naics_4_set", F.col("prospect_naics_4")),
            F.lit(IDEAL_FIT),
        ).when(
            # Pass 1b: client 2-digit sector match -> Good Fit
            F.array_contains("rm_client_naics_2_set", F.col("prospect_naics_2")),
            F.lit(GOOD_FIT),
        ).when(
            # Pass 2a: existing-prospect 4-digit match -> Good Fit (capped; no Ideal)
            F.array_contains("rm_prospect_naics_4_set", F.col("prospect_naics_4")),
            F.lit(GOOD_FIT),
        ).when(
            # Pass 2b: existing-prospect 2-digit match -> Good Fit (capped)
            F.array_contains("rm_prospect_naics_2_set", F.col("prospect_naics_2")),
            F.lit(GOOD_FIT),
        ).otherwise(F.lit(OTHER_RMS))
    )


def _aggregate_similar_clients(
    eligible_df: DataFrame,
    prospects_df: DataFrame,
    rm_client_mapping_df: DataFrame,
) -> DataFrame:
    """Return per-(PROSPECT_ID, RM_CAI_ID) similar-client names and count.

    Keeps only clients whose NAICS matches the incoming prospect at the
    4-digit (exact) or 2-digit (sector) level.
    """
    logger.debug("[RM1] Step 4a: Deriving SIMILAR_CLIENTS.")
    matched = (
        eligible_df.select("PROSPECT_ID", "RM_CAI_ID")
        .join(prospects_df.select("PROSPECT_ID", "PROSPECT_NAICS_CODE"), on="PROSPECT_ID", how="inner")
        .join(rm_client_mapping_df.select("RM_CAI_ID", "CLIENT_NAME", "CLIENT_NAICS_CODE"), on="RM_CAI_ID", how="inner")
        .filter(
            (F.substring("CLIENT_NAICS_CODE", 1, 4) == F.substring("PROSPECT_NAICS_CODE", 1, 4))
            | (F.substring("CLIENT_NAICS_CODE", 1, 2) == F.substring("PROSPECT_NAICS_CODE", 1, 2))
        )
    )
    return (
        matched
        .groupBy("PROSPECT_ID", "RM_CAI_ID")
        .agg(
            F.concat_ws("; ", F.collect_set("CLIENT_NAME")).alias("SIMILAR_CLIENTS"),
            F.size(F.collect_set("CLIENT_NAME")).alias("SIMILAR_CLIENTS_COUNT"),
        )
    )


def _aggregate_similar_prospects(
    eligible_df: DataFrame,
    prospects_df: DataFrame,
    rm_prospect_mapping_df: DataFrame,
) -> DataFrame:
    """Return per-(PROSPECT_ID, RM_CAI_ID) similar existing-prospect names and count.

    Self-comparison is explicitly excluded: the incoming prospect must not
    appear in its own SIMILAR_PROSPECTS list.
    """
    logger.debug("[RM1] Step 4b: Deriving SIMILAR_PROSPECTS (self-comparison excluded).")
    existing = (
            rm_prospect_mapping_df
            .select("RM_CAI_ID", "PROSPECT_ID", "PROSPECT_NAME", "PROSPECT_NAICS_CODE")
            .withColumnRenamed("PROSPECT_ID", "EXISTING_PROSPECT_ID")
            .withColumnRenamed("PROSPECT_NAME", "EXISTING_PROSPECT_NAME")
            .withColumnRenamed("PROSPECT_NAICS_CODE", "EXISTING_PROSPECT_NAICS_CODE"),
    )
    matched = (
        eligible_df.select("PROSPECT_ID", "RM_CAI_ID")
        .join(prospects_df.select("PROSPECT_ID", "PROSPECT_NAICS_CODE"), on="PROSPECT_ID", how="inner")
        .join(existing, on="RM_CAI_ID", how="inner")
        .filter(
                (F.substring("EXISTING_PROSPECT_NAICS_CODE", 1, 4) == F.substring("PROSPECT_NAICS_CODE", 1, 4))
                | (F.substring("EXISTING_PROSPECT_NAICS_CODE", 1, 2) == F.substring("PROSPECT_NAICS_CODE", 1, 2))
            )
        )
    return (
        existing
        .groupBy("PROSPECT_ID", "RM_CAI_ID")
        .agg(
            F.concat_ws("; ", F.collect_set("EXISTING_PROSPECT_NAME")).alias("SIMILAR_PROSPECTS"),
            F.size(F.collect_set("EXISTING_PROSPECT_NAME")).alias("SIMILAR_PROSPECTS_COUNT"),
        )
    )

def _assemble_output(
        classified_df: DataFrame,
        similar_clients_agg_df: DataFrame,
        similar_prospects_agg_df: DataFrame,
) -> DataFrame:
    """Left-join similarity aggregations onto classified pairs, returning final output.
    Every eligible pair is present in the output even when the RM has no 
    matching clients or prospects (NULLs -> "" for strings, NULL -> 0 for counts).
    """
    logger.debug("[RM1] Step 5: Assembling final output DataFrame.")
    return (
        "PROSPECT_ID", "RM_CAI_ID", "CAPABILITY_CATEGORY",
        F.coalesce(F.col("SIMILAR_CLIENTS"), F.lit("")).alias("SIMILAR_CLIENTS"),
        F.coalesce(F.col("SIMILAR_CLIENTS_COUNT"), F.lit(0)).alias("SIMILAR_CLIENTS_COUNT"),
        F.coalesce(F.col("SIMILAR_PROSPECTS"), F.lit("")).alias("SIMILAR_PROSPECTS"),
        F.coalesce(F.col("SIMILAR_PROSPECTS_COUNT"), F.lit(0)).alias("SIMILAR_PROSPECTS_COUNT")
    )


# -----------------------------------------------------------------------------
# Input validation
# -----------------------------------------------------------------------------

def _validate_inputs(
    eligible_df: DataFrame,
    prospects_df: DataFrame,
    rm_client_mapping_df: DataFrame,
    rm_prospect_mapping_df: DataFrame,
) -> None:
    """Raise ValueError if any required column is missing from an input DataFrame."""
    required: Dict[str, tuple[DataFrame, List[str]]] = {
        "eligible_df": (eligible_df, ["PROSPECT_ID", "RM_CAI_ID"]),
        "prospects_df": (prospects_df, ["PROSPECT_ID", "PROSPECT_NAICS_CODE"]),
        "rm_client_mapping_df": (rm_client_mapping_df, ["RM_CAI_ID", "CLIENT_ID", "CLIENT_NAME", "CLIENT_NAICS_CODE"]),
        "rm_prospect_mapping_df": (rm_prospect_mapping_df, ["RM_CAI_ID", "PROSPECT_ID", "PROSPECT_NAME", "PROSPECT_NAICS_CODE"]),
    }
    for param_name, (df, cols) in required.items():
        missing = [c for c in cols if c not in df.columns]
        if missing:
            raise ValueError(
                f"[RM1] Input '{param_name}' is missing required column(s): {missing}. "
                f"Available columns: {df.columns}"
            )




