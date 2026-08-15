"""
core/hive_client.py
-------------------
All Hive I/O for the Filter & Match pipeline.

Read  : read_ready_prospects(), read_me_profiles()
Write : persist_filter_results()

Additive-only persist pattern
------------------------------
Original READY rows are NEVER updated or archived.  Each pipeline run
appends new rows via INSERT INTO:

+-------------------+-------------------------------------------------------------+
| Input status      | Appended row                                                |
+-------------------+-------------------------------------------------------------+
| READY (filtered)  | status=FILTERED_OUT, prospect_filtered=Y, reason set        |
| READY (clean)     | status=READY_TO_SCORE, routing cols populated by FM10       |
+-------------------+-------------------------------------------------------------+

Re-processing prevention: read_ready_prospects() excludes any prospect_id
that already has a READY_TO_SCORE or FILTERED_OUT row in the table.
"""

import logging

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType
from core.base_filter import ProspectStatus

logger = logging.getLogger(__name__)


def _normalize_lead_master_columns(df: DataFrame) -> DataFrame:
    """
    Normalize internal pipeline columns to the persisted lead_master schema.

    `prospect_filtered` may arrive as boolean (FM filter output) or as a
    string (Y/N/true/false - when rows were read directly from Hive varchar
    column).  Both forms are handled by casting to string first and matching
    on known truthy/falsy literals, avoiding the boolean NOT operator which
    fails on string columns.

    The column is then dropped; the Hive table uses `prospect_filtered_yn`
    (varchar 1) as the persisted flag.
    """
    if "prospect_filtered" in df.columns:
        existing_flag = (
            F.col("prospect_filtered_yn").cast(StringType())
            if "prospect_filtered_yn" in df.columns
            else F.lit(None).cast(StringType())
        )
        # Cast to string so the same expression works for both boolean and
        # varchar source columns.
        pf_str = F.col("prospect_filtered").cast(StringType())
        # prospect_filtered_yn is varchar(1) in lead_master - only 'Y' or 'N'
        # are valid single-character values; anything else maps to the existing
        # flag or NULL, preventing the char/varchar length overflow error.
        df = (
            df.withColumn(
                "prospect_filtered_yn",
                F.when(pf_str.isin("true", "True", "TRUE", "1", "Y", "y"), F.lit("Y"))
                .when(pf_str.isin("false", "False", "FALSE", "0", "N", "n"), F.lit("N"))
                .otherwise(F.substring(existing_flag, 1, 1)),
            )
            .drop("prospect_filtered")
        )
    return df


def _align_schema(df: DataFrame, reference: DataFrame) -> DataFrame:
    """
    Project a DataFrame onto the reference schema.

    - Missing columns are filled with NULL cast to the table type.
    - Extra columns are dropped.
    - Matching columns are cast to the table type.
    """
    df = _normalize_lead_master_columns(df)

    select_exprs = []
    for field in reference.schema.fields:
        if field.name in df.columns:
            select_exprs.append(F.col(field.name).cast(field.dataType).alias(field.name))
        else:
            select_exprs.append(F.lit(None).cast(field.dataType).alias(field.name))

    return df.select(*select_exprs)


# ------------------------------------------------------------------
# Readers
# ------------------------------------------------------------------


def read_ready_prospects(
    spark: SparkSession,
    db: str,
    table: str,
    prospect_ids: list = None,
    prospect_names: list = None,
) -> DataFrame:
    """
    Load READY prospects for processing.

    Two run modes
    -------------
    Batch mode   (prospect_ids=None AND prospect_names=None)
        Reads ALL records with status=READY and no ME assigned, excluding
        prospects that have already been processed (i.e. have a READY_TO_SCORE
        or FILTERED_OUT row).
        SQL: SELECT * FROM lead_master
             WHERE status='READY'
               AND prospect_id NOT IN (SELECT DISTINCT prospect_id
                                      FROM lead_master
                                      WHERE status IN ('READY_TO_SCORE', 'FILTERED_OUT'))

    Targeted mode (prospect_ids or prospect_names supplied)
        Reads ONLY the specified prospects (by ID or company name).
        Used when a specific set of prospects is handed off from a UI or upstream job.
        SQL: ... AND (prospect_id IN (...) OR name IN (...))
    """
    already_processed = (
        f"prospect_id NOT IN ("
        f"SELECT DISTINCT prospect_id FROM {db}.{table} "
        f"WHERE status IN ('{ProspectStatus.READY_TO_SCORE}', '{ProspectStatus.FILTERED_OUT}'))"
    )

    base_where = (
        f"status = '{ProspectStatus.READY}' "
        f"AND {already_processed}"
    )

    if prospect_ids:
        ids_csv = ", ".join(str(i) for i in prospect_ids)
        mode = "TARGETED (by prospect_id)"
        scope_sql = f"({base_where}) AND prospect_id IN ({ids_csv})"
        logger.info("Run mode: %s | ids=%s", mode, ids_csv)

    elif prospect_names:
        names_csv = ", ".join(f"'{n.replace(chr(39), chr(39)*2)}'" for n in prospect_names)
        mode = "TARGETED (by name)"
        scope_sql = f"({base_where}) AND name IN ({names_csv})"
        logger.info("Run mode: %s | names=%s", mode, prospect_names)

    else:
        mode = "BATCH (all READY prospects)"
        scope_sql = base_where
        logger.info("Run mode: %s", mode)

    query = f"SELECT * FROM {db}.{table} WHERE {scope_sql}"
    logger.info("Reading READY prospects | source=%s.%s", db, table)

    try:
        df = spark.sql(query)
        df.persist(StorageLevel.DISK_ONLY)
        count = df.count()
        logger.info("READY prospects loaded | mode=%s | count=%d", mode, count)
        return df
    except Exception as exc:
        logger.exception("Failed to read READY prospects from %s.%s: %s", db, table, exc)
        raise

def read_me_profiles(spark: SparkSession, db: str, table: str) -> DataFrame:
    """Load all ME_PROFILE records for FM10 region-based routing."""
    logger.info("Reading ME profiles | source=%s.%s", db, table)
    try:
        df = spark.sql(f"SELECT * FROM {db}.{table}")
        df.persist(StorageLevel.DISK_ONLY)

        count = df.count()
        logger.info("ME profiles loaded | total=%d", count)
        return df
    except Exception as exc:
        logger.exception("Failed to read ME profiles from %s.%s: %s", db, table, exc)
        raise


# ------------------------------------------------------------------
# Writer
# ------------------------------------------------------------------


def persist_filter_results(
    spark: SparkSession,
    db: str,
    table: str,
    filtered_df: DataFrame,
    scored_df: DataFrame,
) -> None:
    """
    Append FM pipeline results to lead_master (additive-only).

    Original READY rows are never touched.  This function appends:
    • FILTERED_OUT rows (failed FM1/FM2)
    • READY_TO_SCORE rows (passed filters, FM10 routing cols populated)

    Parameters
    ----------
    filtered_df : Rows tagged FILTERED_OUT by FM1/FM2 (prospect_filtered=True).
    scored_df   : Rows that passed all filters, with FM10 routing columns set
                  (status already set to READY_TO_SCORE by caller).
    """
    # Read table schema so we can align both DataFrames
    schema_df = spark.sql(f"SELECT * FROM {db}.{table} WHERE 1=0")

    # --- FILTERED_OUT rows ---
    updated_filtered_df = filtered_df.withColumn(
        "status", F.lit(ProspectStatus.FILTERED_OUT)
    )

    updated_filtered_df = _align_schema(updated_filtered_df, schema_df)

    # --- READY_TO_SCORE rows ---
    aligned_scored_df = _align_schema(scored_df, schema_df)

    # --- Combine and append ---
    combined_df = updated_filtered_df.unionByName(aligned_scored_df)

    # Overwrite hive_sys_dt with the current timestamp so new rows reflect
    # the pipeline-run time instead of carrying stale values from the
    # original Hive read.
    if "hive_sys_dt" in combined_df.columns:
        combined_df = combined_df.withColumn("hive_sys_dt", F.current_timestamp())

    # --- OOM fix: collect and recreate to eliminate the deep execution plan ---
    # At ~1655 rows this is trivial for the driver; completely breaks lineage.
    _schema = combined_df.schema
    _rows = combined_df.collect()
    combined_df = spark.createDataFrame(_rows, _schema)

    logger.info("Appending combined results to %s.%s ...", db, table)

    # Use spark.sql INSERT INTO instead of DataFrame.insertInto() to avoid
    # Spark-side bucketing enforcement failures on bucketed Hive/Parquet tables.
    _tmp_view = f"_tmp_persist_{table}"
    combined_df.createOrReplaceTempView(_tmp_view)
    col_list = ", ".join(f"`{f.name}`" for f in combined_df.schema.fields)
    insert_sql = f"INSERT INTO {db}.{table} SELECT {col_list} FROM {_tmp_view}"

    try:
        spark.sql(insert_sql)
        logger.info("Table appended successfully | %s.%s", db, table)
    except Exception as exc:
        try:
            logger.error(
                "Insert schema diagnostics | target=%s.%s | columns=%s",
                db,
                table,
                [(field.name, str(field.dataType)) for field in combined_df.schema.fields],
            )
        except Exception:
            pass
        logger.exception("Failed to append results to %s.%s: %s", db, table, exc)
        raise
    finally:
        spark.catalog.dropTempView(_tmp_view)