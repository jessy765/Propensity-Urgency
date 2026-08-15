"""
tests/test_filters.py
----------------------
Unit tests for FM1 and FM2 filter logic.

Runs entirely in local Spark mode — no Hive connection required.
Each test constructs a minimal in-memory DataFrame, calls the filter function
directly, and asserts the expected outcome.

Run:
    pip install pyspark pytest
    cd filter_match/
    pytest tests/test_filters.py -v
"""

import sys
import os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import pytest
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, ArrayType,
    IntegerType, StringType, TimestampType, BooleanType, LongType, DoubleType,
)

from core.base_filter import FilterReason
from fm1.client_matcher import match_existing_clients
from fm1.deduplicator import _find_intralib_duplicates
from fm2.revenue_eligibility import check_revenue_eligibility
from fm10.me_router import route_to_me


# -------------------------------------------------------------------------
# Session fixture  (shared across all tests in this file)
# -------------------------------------------------------------------------

@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder
        .master("local[2]")
        .appName("FilterMatch_UnitTests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.crossJoin.enabled", "true")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


# -------------------------------------------------------------------------
# Schema helpers
# -------------------------------------------------------------------------

PROSPECT_SCHEMA = StructType([
    StructField("prospect_id",          IntegerType(),   True),
    StructField("name",                 StringType(),    True),
    StructField("company_name",         StringType(),    True),
    StructField("region",               StringType(),    True),
    StructField("market",               StringType(),    True),
    StructField("city",                 StringType(),    True),
    StructField("state",                StringType(),    True),
    StructField("zip_code",             StringType(),    True),
    StructField("prospect_country",     StringType(),    True),
    StructField("naics_industry_group", StringType(),    True),
    StructField("naics_industry_group_code", StringType(), True),
    StructField("naics_sub_industry_code",   StringType(), True),
    StructField("naics_sub_industry",        StringType(), True),
    StructField("sales_size",           LongType(),      True),
    StructField("created_dt",           TimestampType(), True),
    StructField("status",               StringType(),    True),
    StructField("sub_status",           StringType(),    True),
    StructField("gci_number",           StringType(),    True),
    StructField("assigned_me_id",       IntegerType(),   True),
    StructField("data_source",          StringType(),    True),
    StructField("sub_source",           StringType(),    True),
    StructField("decision",             StringType(),    True),
    StructField("parent_company_name",  StringType(),    True),
    StructField("lead_owner",           IntegerType(),   True),
    StructField("prospect_filtered",    BooleanType(),   True),
    StructField("pco",                  StringType(),    True),
    StructField("portfolio_owner",      StringType(),    True),
    StructField("entity_owner",         StringType(),    True),
    StructField("filtered_reason",      StringType(),    True),
])

CLIENT_SCHEMA = StructType([
    StructField("gci_number",     StringType(), True),
    StructField("company_name",   StringType(), True),
    StructField("pco",            StringType(), True),
    StructField("portfolio_owner", StringType(), True),
    StructField("entity_owner",    StringType(), True),
])

FM1_CONFIG = {}

FM2_CONFIG = {
    "min_revenue_usd": 50_000_000,     # $50M
    "max_revenue_usd": 2_000_000_000, # $2B
    "raise_parent_on_missing": True,
}


def _ts(s: str):
    return datetime.strptime(s, "%Y-%m-%d %H:%M:%S")


def make_prospect(spark, rows):
    """Create a prospect DataFrame from a list of dicts (partial columns ok)."""
    defaults = {
        "name": "Test Contact", "region": "NAM", "market": "Mid-Atlantic",
        "city": "New York", "state": "NY", "zip_code": "10001",
        "prospect_country": "United States", "naics_industry_group": "Finance",
        "naics_industry_group_code": "5221", "naics_sub_industry_code": "522110",
        "naics_sub_industry": "Commercial Banking", "sales_size": 100_000_000,
        "status": "READY",
        "sub_status": "AWAITING_REVIEW", "gci_number": None, "assigned_me_id": None,
        "data_source": "DNB", "sub_source": "Direct", "decision": None,
        "parent_company_name": None, "lead_owner": 1001,
        "prospect_filtered": None, "pco": "PCO-001",
        "portfolio_owner": None, "entity_owner": None, "filtered_reason": None,
        "created_dt": _ts("2024-01-15 10:00:00"),
    }
    data = []
    for r in rows:
        row = {**defaults, **r}
        data.append(tuple(row[f.name] for f in PROSPECT_SCHEMA))
    return spark.createDataFrame(data, schema=PROSPECT_SCHEMA)


def make_client(spark, rows):
    defaults = {
        "gci_number": None, "company_name": "Test Client Corp",
        "pco": None, "portfolio_owner": None, "entity_owner": None,
    }
    data = []
    for r in rows:
        row = {**defaults, **r}
        data.append(tuple(row[f.name] for f in CLIENT_SCHEMA))
    return spark.createDataFrame(data, schema=CLIENT_SCHEMA)


# =========================================================================
# FM1 - Client Matcher Tests
# =========================================================================

class TestFM1ClientMatcher:

    def test_gci_match_pco_populated_is_filtered(self, spark):
        """GCI match with a real PCO (not 'default') -> PCO_COVERED."""
        prospects = make_prospect(spark, [
            {"prospect_id": 1001, "company_name": "Acme Corporation", "gci_number": "GCI-001"},
        ])
        clients = make_client(spark, [
            {"gci_number": "GCI-001", "company_name": "Acme Corporation", "pco": "PCO-001"},
        ])

        filtered_df, clean_df = match_existing_clients(spark, prospects, clients, FM1_CONFIG)

        assert filtered_df.count() == 1, "GCI match + real PCO must be filtered"
        assert clean_df.count() == 0

        row = filtered_df.collect()[0]
        assert row["prospect_filtered"] is True
        assert row["filtered_reason"] == FilterReason.PCO_COVERED

    def test_gci_match_pco_null_is_retained(self, spark):
        """GCI match but PCO is NULL -> KEEP (no active coverage)."""
        prospects = make_prospect(spark, [
            {"prospect_id": 1002, "company_name": "Beta Industries LLC", "gci_number": "GCI-002"},
        ])
        clients = make_client(spark, [
            {"gci_number": "GCI-002", "company_name": "Beta Industries LLC", "pco": None},
        ])

        filtered_df, clean_df = match_existing_clients(spark, prospects, clients, FM1_CONFIG)

        assert clean_df.count() == 1, "GCI match + null PCO must be retained"
        assert filtered_df.count() == 0

    def test_gci_match_pco_default_individual_owner_is_filtered(self, spark):
        """GCI match, PCO='default', portfolio_owner populated -> INDIVIDUAL_OWNER."""
        prospects = make_prospect(spark, [
            {"prospect_id": 1003, "company_name": "Summit Holdings", "gci_number": "GCI-003"},
        ])
        clients = make_client(spark, [
            {"gci_number": "GCI-003", "company_name": "Summit Holdings",
             "pco": "default", "portfolio_owner": "John Smith", "entity_owner": None},
        ])

        filtered_df, clean_df = match_existing_clients(spark, prospects, clients, FM1_CONFIG)

        assert filtered_df.count() == 1
        assert clean_df.count() == 0

        row = filtered_df.collect()[0]
        assert row["prospect_filtered"] is True
        assert row["filtered_reason"] == FilterReason.INDIVIDUAL_OWNER

    def test_gci_match_pco_default_no_owner_is_retained(self, spark):
        """GCI match, PCO='default', both owner fields NULL -> KEEP."""
        prospects = make_prospect(spark, [
            {"prospect_id": 1004, "company_name": "Gamma Corp", "gci_number": "GCI-004"},
        ])
        clients = make_client(spark, [
            {"gci_number": "GCI-004", "company_name": "Gamma Corp",
             "pco": "default", "portfolio_owner": None, "entity_owner": None},
        ])

        filtered_df, clean_df = match_existing_clients(spark, prospects, clients, FM1_CONFIG)

        assert clean_df.count() == 1, "PCO default + no owner must be retained"
        assert filtered_df.count() == 0

    def test_no_gci_match_is_retained(self, spark):
        """Prospect with no GCI match must pass through untouched."""
        prospects = make_prospect(spark, [
            {"prospect_id": 1005, "company_name": "Completely Unknown Corp"},
        ])
        clients = make_client(spark, [
            {"gci_number": "GCI-999", "company_name": "Totally Different Company", "pco": "PCO-X"},
        ])

        filtered_df, clean_df = match_existing_clients(spark, prospects, clients, FM1_CONFIG)

        assert clean_df.count() == 1
        assert filtered_df.count() == 0

    def test_multiple_prospects_mixed_outcomes(self, spark):
        """Mixed batch: PCO filtered, PCO-default+owner filtered, null PCO kept, no GCI kept."""
        prospects = make_prospect(spark, [
            {"prospect_id": 2001, "company_name": "Alpha Corp", "gci_number": "GCI-A"},
            {"prospect_id": 2002, "company_name": "Beta Corp", "gci_number": "GCI-B"},
            {"prospect_id": 2003, "company_name": "Gamma Corp", "gci_number": "GCI-C"},
            {"prospect_id": 2004, "company_name": "Delta Corp"},
        ])
        clients = make_client(spark, [
            {"gci_number": "GCI-A", "company_name": "Alpha Corp", "pco": "PCO-100"},
            {"gci_number": "GCI-B", "company_name": "Beta Corp", "pco": None},
            {"gci_number": "GCI-C", "company_name": "Gamma Corp", "pco": "default", "entity_owner": "Jane Doe"},
        ])

        filtered_df, clean_df = match_existing_clients(spark, prospects, clients, FM1_CONFIG)

        assert filtered_df.count() == 2   # Alpha (PCO_COVERED) + Gamma (INDIVIDUAL_OWNER)
        assert clean_df.count() == 2      # Beta (null PCO) + Delta (no GCI)

        filtered_rows = {r.prospect_id: r.filtered_reason for r in filtered_df.collect()}
        assert filtered_rows[2001] == FilterReason.PCO_COVERED
        assert filtered_rows[2003] == FilterReason.INDIVIDUAL_OWNER


# =========================================================================
# FM1 - Deduplicator Tests
# =========================================================================

class TestFM1Deduplicator:

    def test_exact_duplicate_older_kept(self, spark):
        """Two identical company names: the older (earlier created_dt) record is kept."""
        prospects = make_prospect(spark, [
            {"prospect_id": 3001, "company_name": "Meridian Group",
             "created_dt": _ts("2023-06-01 09:00:00")},
            {"prospect_id": 3002, "company_name": "Meridian Group",
             "created_dt": _ts("2024-01-10 09:00:00")},  # newer -> duplicate
        ])
        dup_ids = _find_intralib_duplicates(prospects)
        dup_set = {r.prospect_id for r in dup_ids.collect()}

        assert 3002 in dup_set, "Newer record must be tagged as duplicate"
        assert 3001 not in dup_set, "Older record must be kept"

    def test_case_insensitive_match(self, spark):
        """Same company name in different case must be treated as duplicate."""
        prospects = make_prospect(spark, [
            {"prospect_id": 3003, "company_name": "Summit Capital",
             "created_dt": _ts("2023-01-01 00:00:00")},
            {"prospect_id": 3004, "company_name": "SUMMIT CAPITAL",
             "created_dt": _ts("2023-06-01 00:00:00")},
        ])
        dup_ids = _find_intralib_duplicates(prospects)
        dup_set = {r.prospect_id for r in dup_ids.collect()}

        assert 3004 in dup_set, "Case-insensitive duplicate must be caught"
        assert 3003 not in dup_set

    def test_distinct_companies_not_flagged(self, spark):
        """Two clearly different companies must not be flagged as duplicates."""
        prospects = make_prospect(spark, [
            {"prospect_id": 3005, "company_name": "Pacific Logistics Corp",
             "created_dt": _ts("2024-01-01 00:00:00")},
            {"prospect_id": 3006, "company_name": "Atlantic Healthcare Ltd",
             "created_dt": _ts("2024-01-02 00:00:00")},
        ])
        dup_ids = _find_intralib_duplicates(prospects)

        assert dup_ids.count() == 0, "Distinct company names must not be marked duplicate"

    def test_tiebreak_by_prospect_id(self, spark):
        """When created_dt is identical, lower prospect_id is retained."""
        ts = _ts("2024-03-15 12:00:00")
        prospects = make_prospect(spark, [
            {"prospect_id": 4001, "company_name": "Global Ventures", "created_dt": ts},
            {"prospect_id": 4002, "company_name": "Global Ventures", "created_dt": ts},
        ])
        dup_ids = _find_intralib_duplicates(prospects)
        dup_set = {r.prospect_id for r in dup_ids.collect()}

        assert 4002 in dup_set
        assert 4001 not in dup_set


# =========================================================================
# FM2 - Revenue Eligibility Tests
# =========================================================================

class TestFM2RevenueEligibility:

    def test_below_minimum_is_filtered(self, spark):
        """Revenue below $50M must be tagged FILTERED_OUT with BELOW_THRESHOLD reason."""
        prospects = make_prospect(spark, [
            {"prospect_id": 5001, "company_name": "Tiny Shop Inc", "sales_size": 10_000_000},
        ])
        filtered_df, clean_df = check_revenue_eligibility(prospects, FM2_CONFIG)

        assert filtered_df.count() == 1
        assert clean_df.count() == 0

        row = filtered_df.collect()[0]
        assert row["prospect_filtered"] is True
        assert row["filtered_reason"] == FilterReason.REVENUE_INELIGIBLE_BELOW

    def test_above_maximum_is_filtered(self, spark):
        """Revenue above $2B must be tagged FILTERED_OUT with ABOVE_THRESHOLD reason."""
        prospects = make_prospect(spark, [
            {"prospect_id": 5002, "company_name": "Mega Conglomerate PLC", "sales_size": 5_000_000_000},
        ])
        filtered_df, clean_df = check_revenue_eligibility(prospects, FM2_CONFIG)

        assert filtered_df.count() == 1
        assert clean_df.count() == 0

        row = filtered_df.collect()[0]
        assert row["filtered_reason"] == FilterReason.REVENUE_INELIGIBLE_ABOVE

    def test_in_range_revenue_is_clean(self, spark):
        """Revenue squarely in middle-market range must pass through."""
        prospects = make_prospect(spark, [
            {"prospect_id": 5003, "company_name": "Mid-Market Co", "sales_size": 500_000_000},
        ])
        filtered_df, clean_df = check_revenue_eligibility(prospects, FM2_CONFIG)

        assert clean_df.count() == 1
        assert filtered_df.count() == 0

    def test_boundary_values_are_clean(self, spark):
        """Exactly $50M (lower bound) and exactly $2B (upper bound) must be retained."""
        prospects = make_prospect(spark, [
            {"prospect_id": 5004, "company_name": "Lower Bound Corp", "sales_size": 50_000_000},
            {"prospect_id": 5005, "company_name": "Upper Bound Corp", "sales_size": 2_000_000_000},
        ])
        filtered_df, clean_df = check_revenue_eligibility(prospects, FM2_CONFIG)

        assert clean_df.count() == 2
        assert filtered_df.count() == 0

    def test_null_revenue_is_retained_with_warning(self, spark):
        """Prospects with NULL sales_size must be retained (revenue unknown; cannot filter)."""
        prospects = make_prospect(spark, [
            {"prospect_id": 5006, "company_name": "Unknown Revenue LLC", "sales_size": None},
        ])
        filtered_df, clean_df = check_revenue_eligibility(prospects, FM2_CONFIG)

        assert clean_df.count() == 1
        assert filtered_df.count() == 0

    def test_mixed_revenue_batch(self, spark):
        """Batch with below, in-range, above, and null revenue is split correctly."""
        prospects = make_prospect(spark, [
            {"prospect_id": 6001, "company_name": "Below Co", "sales_size": 5_000_000},
            {"prospect_id": 6002, "company_name": "In Range Co", "sales_size": 250_000_000},
            {"prospect_id": 6003, "company_name": "Above Co", "sales_size": 10_000_000_000},
            {"prospect_id": 6004, "company_name": "No Rev Co", "sales_size": None},
        ])
        filtered_df, clean_df = check_revenue_eligibility(prospects, FM2_CONFIG)

        assert filtered_df.count() == 2  # Below Co + Above Co
        assert clean_df.count() == 2     # In Range Co + No Rev Co

        filtered_reasons = {r.filtered_reason for r in filtered_df.collect()}
        assert FilterReason.REVENUE_INELIGIBLE_BELOW in filtered_reasons
        assert FilterReason.REVENUE_INELIGIBLE_ABOVE in filtered_reasons


# =========================================================================
# FM10 - ME Router Schemas and Helpers
# =========================================================================

# Minimal prospect schema for FM10 routing tests.
# Only columns actually consumed by me_router.route_to_me are needed.
FM10_PROSPECT_SCHEMA = StructType([
    StructField("prospect_id", IntegerType(), False),
    StructField("name", StringType(), True),
    StructField("region", StringType(), True),
])

# Simplified ME_PROFILE schema - region-only matching (Phase 1).
ME_SCHEMA = StructType([
    StructField("me_id", IntegerType(), False),
    StructField("me_name", StringType(), True),
    StructField("region", StringType(), True),
    StructField("market", StringType(), True),
    StructField("covered_zip_codes", ArrayType(StringType()), True),
    StructField("covered_naics_industry_group_code", ArrayType(StringType()), True),
    StructField("covered_naics_sub_industry_code", ArrayType(StringType()), True),
])


def make_fm10_prospect(spark, rows):
    data = []
    defaults = {
        "name": "Test Prospect Inc",
        "region": "NAM",
    }
    for r in rows:
        row = {**defaults, **r}
        data.append(tuple(row[f.name] for f in FM10_PROSPECT_SCHEMA))
    return spark.createDataFrame(data, schema=FM10_PROSPECT_SCHEMA)


def make_me(spark, rows):
    data = []
    defaults = {
        "me_name": "Test ME",
        "region": "NAM", "market": "Northeast",
        "covered_zip_codes": None,
        "covered_naics_industry_group_code": None,
        "covered_naics_sub_industry_code": None,
    }
    for r in rows:
        row = {**defaults, **r}
        data.append(tuple(row[f.name] for f in ME_SCHEMA))
    return spark.createDataFrame(data, schema=ME_SCHEMA)


# =========================================================================
# FM10 - ME Router Tests (Region-only matching, Phase 1)
# =========================================================================

class TestFM10MERouter:

    def test_region_match_assigns_lowest_me_id(self, spark):
        """Prospect matched to a single ME in the same region."""
        prospect_df = make_fm10_prospect(spark, [
            {"prospect_id": 7001, "region": "NAM"},
        ])
        me_df = make_me(spark, [
            {"me_id": 70001, "region": "NAM"},
        ])
        assigned_df, unmatched_df = route_to_me(spark, prospect_df, me_df)

        assert assigned_df.count() == 1
        assert unmatched_df.count() == 0

        row = assigned_df.collect()[0]
        assert row["assigned_me_id"] == 70001
        assert row["routing_status"] == "MATCHED"
        assert row["routing_basis"] == "GEOGRAPHY"

    def test_no_region_match_returns_unmatched(self, spark):
        """Prospect with no ME in the same region must land in unmatched_df."""
        prospect_df = make_fm10_prospect(spark, [
            {"prospect_id": 7002, "region": "LATAM"},
        ])
        me_df = make_me(spark, [
            {"me_id": 70002, "region": "NAM"},
        ])
        assigned_df, unmatched_df = route_to_me(spark, prospect_df, me_df)

        assert assigned_df.count() == 0
        assert unmatched_df.count() == 1

        row = unmatched_df.collect()[0]
        assert row["routing_status"] == "UNMATCHED"

    def test_multiple_mes_same_region_lowest_wins(self, spark):
        """When multiple MEs cover the same region, the one with lowest me_id is assigned."""
        prospect_df = make_fm10_prospect(spark, [
            {"prospect_id": 7003, "region": "NAM"},
        ])
        me_df = make_me(spark, [
            {"me_id": 70010, "region": "NAM"},
            {"me_id": 70005, "region": "NAM"},
            {"me_id": 70020, "region": "NAM"},
        ])
        assigned_df, unmatched_df = route_to_me(spark, prospect_df, me_df)

        assert assigned_df.count() == 1
        row = assigned_df.collect()[0]
        assert row["assigned_me_id"] == 70005, "Lowest me_id in region must win"

    def test_empty_me_table_all_unmatched(self, spark):
        """When ME table is empty, every prospect must be UNMATCHED."""
        prospect_df = make_fm10_prospect(spark, [
            {"prospect_id": 7004, "region": "NAM"},
            {"prospect_id": 7005, "region": "EMEA"},
        ])
        me_df = make_me(spark, [])  # empty
        assigned_df, unmatched_df = route_to_me(spark, prospect_df, me_df)

        assert assigned_df.count() == 0
        assert unmatched_df.count() == 2

    def test_mixed_regions_correct_routing(self, spark):
        """Multiple prospects across different regions route correctly."""
        prospect_df = make_fm10_prospect(spark, [
            {"prospect_id": 7006, "region": "NAM"},
            {"prospect_id": 7007, "region": "EMEA"},
            {"prospect_id": 7008, "region": "APAC"},  # no ME for APAC
        ])
        me_df = make_me(spark, [
            {"me_id": 70001, "region": "NAM"},
            {"me_id": 70002, "region": "EMEA"},
        ])
        assigned_df, unmatched_df = route_to_me(spark, prospect_df, me_df)

        assert assigned_df.count() == 2
        assert unmatched_df.count() == 1

        assigned_rows = {r["prospect_id"]: r["assigned_me_id"]
                         for r in assigned_df.collect()}
        assert assigned_rows[7006] == 70001
        assert assigned_rows[7007] == 70002

        unmatched_row = unmatched_df.collect()[0]
        assert unmatched_row["prospect_id"] == 7008
        assert unmatched_row["routing_status"] == "UNMATCHED"
        