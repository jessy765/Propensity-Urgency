#!/usr/bin/env python3
"""
main.py - Filter & Match Pipeline Entry Point
=============================================

Single-pass, additive-only execution:

  1. Read READY prospects (skip any previously processed via NOT IN subquery).
  2. Run FM1/FM2 filters -> FILTERED_OUT rows + clean rows.
  3. Run FM10 ME-assignment routing in-memory on clean rows -> assigned / unmatched.
  4. Append FILTERED_OUT + READY_TO_SCORE rows to lead_master (INSERT INTO).

Original READY rows are NEVER updated or overwritten.
Status lifecycle: READY -> FILTERED_OUT | READY_TO_SCORE  (append-only)

Usage
-----
  python main.py                              # BATCH mode, default config
  python main.py --config /path/to/cfg.yaml   # custom config
  python main.py --prospect-ids 1000001,1000002 # TARGETED mode by ID
  python main.py --prospect-names "Acme Corp,Beta Co" # TARGETED mode by name

Trigger query (upstream pod hands off):
  SELECT * FROM sgs_1h_cmpny.lead_master WHERE status = 'READY';
"""

import argparse
import logging
import os
import sys
import time
from functools import reduce
from pathlib import Path

import yaml

from core.spark_session import create_spark_session
from core.base_filter import ProspectStatus
from core.hive_client import (
    read_ready_prospects,
    read_me_profiles,
    persist_filter_results,
)
from registry import FM_FILTER_PIPELINE, FM_ASSIGNMENT_PIPELINE


# -------------------------------------------------------------------------
# DATA OUTPUT LOGGING - Comment/uncomment this entire block as needed
# -------------------------------------------------------------------------

def show_data_output(spark, db: str, table: str, sample_size: int = 3) -> None:
    """
    Print pipeline output as side-by-side transposed tables (attribute per row).
    Comment out the call to this function in run_pipeline() to disable.

    Parameters
    ----------
    sample_size : int
        Number of sample records to show per status group (default 3).
    """
    log = logging.getLogger("data_output")
    sep = "=" * 120

    def _side_by_side(df, n, label):
        """Print n records from df in transposed format: attribute | rec1 | rec2 | ..."""
        rows = df.limit(n).collect()
        if not rows:
            log.info("  (no records)")
            return
        cols = df.columns
        total = df.count()
        ncols = len(rows)

        # Column widths
        attr_w = max(len(c) for c in cols)
        attr_w = max(attr_w, 30)
        val_w = 32

        # Header
        hdr = f"{'Attribute':<{attr_w}}"
        for i in range(ncols):
            hdr += f" | {'Record ' + str(i+1):<{val_w}}"
        log.info("-" * len(hdr))
        log.info(hdr)
        log.info("-" * len(hdr))

        # Rows
        for c in cols:
            line = f"{c:<{attr_w}}"
            for i in range(ncols):
                v = rows[i][c]
                s = "NULL" if v is None else str(v)
                if len(s) > val_w:
                    s = s[:val_w - 1] + "..."
                line += f" | {s:<{val_w}}"
            log.info(line)

        log.info("-" * len(hdr))
        if total > ncols:
            log.info("    ... showing %d of %d total records", ncols, total)
        log.info("")

    # =========================================================================
    # lead_master -- schema + side-by-side per status
    # =========================================================================
    log.info(sep)
    log.info("DATA OUTPUT -- %s.%s", db, table)
    log.info(sep)

    lm_df = spark.sql(f"SELECT * FROM {db}.{table}")

    # Schema
    log.info("Schema (%d columns):", len(lm_df.columns))
    for i, f in enumerate(lm_df.schema.fields):
        log.info("  [%2d] %-40s %s", i, f.name, f.dataType.simpleString())

    # Status counts
    log.info("")
    log.info("Row counts by status:")
    for r in spark.sql(f"""
        SELECT status, COUNT(*) AS cnt FROM {db}.{table}
        GROUP BY status ORDER BY cnt DESC
    """).collect():
        log.info("  %-20s : %d", r["status"], r["cnt"])

    # Side-by-side for each status
    for status in ["READY", "FILTERED_OUT", "READY_TO_SCORE"]:
        log.info("")
        log.info("--- %s (side-by-side, %d sample) ---", status, sample_size)
        status_df = spark.sql(f"""
            SELECT * FROM {db}.{table}
            WHERE status = '{status}'
            ORDER BY prospect_id
        """)
        _side_by_side(status_df, sample_size, status)

    log.info(sep)
    log.info("END DATA OUTPUT")
    log.info(sep)

# -------------------------------------------------------------------------
# END DATA OUTPUT LOGGING
# -------------------------------------------------------------------------


# -------------------------------------------------------------------------
# Logging setup
# -------------------------------------------------------------------------

def setup_logging(log_cfg: dict) -> None:
    level    = getattr(logging, log_cfg.get("level", "INFO").upper(), logging.INFO)
    log_file = log_cfg.get("log_file", "logs/filter_match.log")

    os.makedirs(os.path.dirname(log_file), exist_ok=True)

    fmt     = "%(asctime)s | %(levelname)-8s | %(name)-40s | %(message)s"
    datefmt = "%Y-%m-%d %H:%M:%S"

    handlers = [
        logging.StreamHandler(sys.stdout),
        logging.FileHandler(log_file, mode="a", encoding="utf-8"),
    ]
    logging.basicConfig(level=level, format=fmt, datefmt=datefmt, handlers=handlers)


# -------------------------------------------------------------------------
# Config loader
# -------------------------------------------------------------------------

def load_config(config_path: str) -> dict:
    path = Path(config_path)
    if not path.exists():
        raise FileNotFoundError(f"Config file not found: {config_path}")
    with open(path, "r") as fh:
        cfg = yaml.safe_load(fh)
    return cfg


# -------------------------------------------------------------------------
# Pipeline orchestrator
# -------------------------------------------------------------------------

def run_pipeline(config: dict, prospect_ids: list = None, prospect_names: list = None) -> None:
    logger = logging.getLogger("main")

    db_cfg     = config["database"]
    source_db  = db_cfg["source_db"]
    source_tbl = db_cfg["source_table"]

    run_start = time.time()

    logger.info("=" * 70)
    logger.info("Filter & Match Pipeline  RUN START")
    logger.info("Source : %s.%s", source_db, source_tbl)
    logger.info("Filters: %s", [fm.__name__ for fm in FM_FILTER_PIPELINE])
    logger.info("Scoring: %s", FM_ASSIGNMENT_PIPELINE.__name__)
    if prospect_ids:
        logger.info("Run mode     : TARGETED | prospect_ids=%s", prospect_ids)
    elif prospect_names:
        logger.info("Run mode     : TARGETED | prospect_names=%s", prospect_names)
    else:
        logger.info("Run mode     : BATCH (all READY records)")
    logger.info("=" * 70)

    # -------------------------------------------------------------------------
    # Initialize Spark
    # -------------------------------------------------------------------------
    spark = create_spark_session(config)

    try:
        # -------------------------------------------------------------------------
        # Step 1 - Load READY prospects
        # -------------------------------------------------------------------------
        logger.info("STEP 1 | Loading READY prospects from %s.%s", source_db, source_tbl)
        prospect_df = read_ready_prospects(
            spark, source_db, source_tbl,
            prospect_ids=prospect_ids,
            prospect_names=prospect_names,
        )

        initial_count = prospect_df.count()
        if initial_count == 0:
            logger.info("No READY prospects found. Pipeline run complete (nothing to do).")
        else:
            logger.info("READY prospects to process: %d", initial_count)

        if initial_count > 0:
            # -------------------------------------------------------------------------
            # Step 2 - Run FM modules in registered order
            # -------------------------------------------------------------------------
            logger.info("STEP 2 | Running %d FM module(s) ...", len(FM_FILTER_PIPELINE))

            current_clean_df = prospect_df
            all_filtered_dfs = []

            for fm_class in FM_FILTER_PIPELINE:
                fm = fm_class(config)

                logger.info("")
                logger.info(" --- %s: %s ---", fm.filter_id, fm.filter_name)
                logger.info(" Input (unfiltered) records : %d", current_clean_df.count())

                fm_start = time.time()

                filtered_df, clean_df = fm.run(spark, current_clean_df)

                fm_elapsed     = time.time() - fm_start
                filtered_count = filtered_df.count()
                clean_count    = clean_df.count()

                logger.info(
                    " %s result | filtered=%d | clean=%d | elapsed=%.2fs",
                    fm.filter_id, filtered_count, clean_count, fm_elapsed,
                )

                if filtered_count > 0:
                    all_filtered_dfs.append(filtered_df)

                current_clean_df = clean_df

            # -------------------------------------------------------------------------
            # Step 3 - Aggregate filter results
            # -------------------------------------------------------------------------
            from pyspark.sql import DataFrame
            from pyspark.sql import functions as F

            if all_filtered_dfs:
                combined_filtered_df = reduce(DataFrame.union, all_filtered_dfs)
            else:
                combined_filtered_df = spark.createDataFrame([], prospect_df.schema)

            final_clean_df = current_clean_df
            total_filtered = combined_filtered_df.count()
            total_clean    = final_clean_df.count()

            logger.info("")
            logger.info("=" * 70)
            logger.info("FILTER SUMMARY")
            logger.info("  Total input (READY)          : %d", initial_count)
            logger.info("  Total FILTERED_OUT           : %d", total_filtered)
            logger.info("  Total clean   (pass -> FM10) : %d", total_clean)
            logger.info("  Accounted for                : %d / %d", total_filtered + total_clean, initial_count)
            logger.info("=" * 70)

            accounted = total_filtered + total_clean
            if accounted != initial_count:
                logger.warning(
                    "Record count mismatch: input=%d, accounted=%d. "
                    "Investigate filter logic for lost records.",
                    initial_count, accounted,
                )

            # -------------------------------------------------------------------------
            # Step 4 - ME Assignment (FM10) in-memory on clean prospects
            # -------------------------------------------------------------------------
            me_db  = db_cfg.get("me_db", source_db)
            me_tbl = db_cfg.get("me_table", "me_profile")

            if total_clean > 0:
                logger.info("STEP 4 | Loading ME profiles from %s.%s", me_db, me_tbl)
                me_df = read_me_profiles(spark, me_db, me_tbl)

                logger.info("STEP 4 | Running FM10 ME assignment routing ...")
                fm10          = FM_ASSIGNMENT_PIPELINE(config)
                fm10_start    = time.time()
                assigned_df, unmatched_df = fm10.run(spark, final_clean_df, me_df)
                fm10_elapsed  = time.time() - fm10_start

                assigned_count  = assigned_df.count()
                unmatched_count = unmatched_df.count()

                logger.info("")
                logger.info("FM10 SUMMARY")
                logger.info("  Input clean prospects : %d", total_clean)
                logger.info("  MATCHED               : %d", assigned_count)
                logger.info("  UNMATCHED             : %d", unmatched_count)
                logger.info("  FM10 elapsed          : %.2fs", fm10_elapsed)

                if assigned_count + unmatched_count != total_clean:
                    logger.warning(
                        "FM10 record count mismatch: input=%d, accounted=%d. "
                        "Investigate routing logic for lost records.",
                        total_clean, assigned_count + unmatched_count,
                    )

                # Build scored_df: all clean rows tagged READY_TO_SCORE
                scored_df = (
                    assigned_df.unionByName(unmatched_df)
                    .withColumn("status", F.lit(ProspectStatus.READY_TO_SCORE))
                )

            else:
                logger.info("STEP 4 | No clean prospects after filtering; FM10 skipped.")
                scored_df = spark.createDataFrame([], prospect_df.schema)
                assigned_df = scored_df
                unmatched_df = scored_df

            # -------------------------------------------------------------------------
            # Step 5 - Persist results (single additive append)
            # -------------------------------------------------------------------------
            logger.info("STEP 5 | Appending filter + scoring results to %s.%s", source_db, source_tbl)

            # combined_filtered_df = combined_filtered_df.withColumn("prospect_filtered", F.col("prospect_filtered").cast("boolean"))
            # scored_df = scored_df.withColumn("prospect_filtered", F.col("prospect_filtered").cast("boolean"))

            persist_filter_results(
                spark,
                source_db,
                source_tbl,
                combined_filtered_df,
                scored_df,
            )

        else:
            logger.info("STEPS 2-5 | Skipped (no READY records in this run).")

        # -------------------------------------------------------------------------
        # DATA OUTPUT - Comment out the next line to disable
        # -------------------------------------------------------------------------
        # show_data_output(spark, source_db, source_tbl)
        # -------------------------------------------------------------------------

        total_elapsed = time.time() - run_start
        logger.info("")
        logger.info("=" * 70)
        logger.info(
            "Filter & Match Pipeline - RUN COMPLETE | total_elapsed=%.2fs",
            total_elapsed,
        )
        logger.info("=" * 70)

    except Exception as exc:
        logging.getLogger("main").exception(
            "Pipeline failed with unhandled exception: %s", exc
        )
        sys.exit(1)

    finally:
        spark.stop()
        logging.getLogger("main").info("SparkSession stopped.")


# -------------------------------------------------------------------------
# Entry point
# -------------------------------------------------------------------------

def main() -> None:
    parser = argparse.ArgumentParser(
        description="Filter & Match Pipeline - FM1, FM2 (extensible to FM-N)"
    )
    parser.add_argument(
        "--config",
        default="config/config.yaml",
        help="Path to YAML config file (default: config/config.yaml)",
    )
    parser.add_argument(
        "--prospect-ids",
        default=None,
        help=(
            "TARGETED mode: comma-separated prospect_id values to process. "
            "Example: --prospect-ids 1000001,1000002,1000015 "
            "If omitted, runs in BATCH mode (all READY records)."
        ),
    )
    parser.add_argument(
        "--prospect-names",
        default=None,
        help=(
            "TARGETED mode: comma-separated company names to process. "
            "Example: --prospect-names \"BC Corporation,Apex Holdings\" "
            "Ignored when --prospect-ids is also supplied."
        ),
    )

    args = parser.parse_args()

    # Parse targeted lists
    prospect_ids = None
    prospect_names = None

    if args.prospect_ids:
        prospect_ids = [int(i.strip()) for i in args.prospect_ids.split(",") if i.strip()]
    elif args.prospect_names:
        prospect_names = [n.strip() for n in args.prospect_names.split(",") if n.strip()]

    config = load_config(args.config)
    setup_logging(config.get("logging", {}))

    run_pipeline(config, prospect_ids=prospect_ids, prospect_names=prospect_names)


if __name__ == "__main__":
    main()
    
                