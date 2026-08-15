-- =========================================================================
-- Filter & Match Pipeline - DDL
-- Target platform : Apache Hive 3.x / 4.x on YARN cluster
-- Database        : sgs_1h_cmpny (update to match your cluster DB name)
-- Run once        : beeline -u "jdbc:hive2://<hs2-host>:10000/" -f 01_create_tables.hql
-- =========================================================================

-- TABLE DESIGN NOTES
-- ------------------
-- LEAD_MASTER
--   • TEXTFILE with '|' delimiter. No skip.header.line.count - the FM
--     pipeline writes part-files via Spark insertInto (no header rows).
--     Load the initial CSV without a header row (generate_data.py writes
--     headerless by default).
--   • Spark's insertInto(overwrite=True) is the write mechanism; it is safe
--     for non-concurrent batch runs on TEXTFILE tables. For concurrent /
--     ACID workloads, migrate to ORC + MERGE INTO.
--
-- ME_PROFILE
--   • Read-only from the pipeline perspective; written by the HR/CRM feed.
--   • skip.header.line.count=1 because it is loaded via LOAD DATA from a
--     CSV that includes a header row.
--   • ARRAY<STRING> columns (covered_zip_codes, covered_naics_*) use
--     COLLECTION ITEMS TERMINATED BY ',' inside the pipe-delimited row.
-- =========================================================================

-- -------------------------------------------------------------------------
-- 0. Database
--    Change 'sgs_1h_cmpny' to the actual database name on your cluster.
-- -------------------------------------------------------------------------
CREATE DATABASE IF NOT EXISTS sgs_1h_cmpny
    COMMENT 'Global Consumer Banking - Lead Management';

USE sgs_1h_cmpny;

-- -------------------------------------------------------------------------
-- 1. LEAD_MASTER
--    Master prospect/lead table. All pipeline status transitions land here.
--
--    Status lifecycle managed by the FM pipeline:
--      READY            -> initial state from upstream research pod
--      FILTERED_OUT     -> failed FM1 (duplicate/client) or FM2 (revenue)
--      FILTER_COMPLETE  -> original READY record archived after passing filters
--      READY_TO_SCORE   -> inserted by Phase 1; consumed by FM10 (Phase 2)
--      ASSIGNED         -> ME matched by FM10 routing engine or manual override
--      UNMATCHED        -> no eligible ME found; queued for FM12 manual review
-- -------------------------------------------------------------------------
DROP TABLE IF EXISTS LEAD_MASTER;

CREATE TABLE LEAD_MASTER (
    -- Core prospect identity ------------------------------------------------
    prospect_id                 INT            COMMENT 'Primary key - unique prospect identifier',
    company_name                VARCHAR(255)   COMMENT 'Legal name of the prospect company',
    name                        VARCHAR(150)   COMMENT 'Primary contact name at prospect',

    -- Geography -------------------------------------------------------------
    region                      VARCHAR(50)    COMMENT 'Global region: NAM | EMEA | APAC | LATAM',
    market                      VARCHAR(100)   COMMENT 'Sub-region / market name',
    city                        VARCHAR(100)   COMMENT 'City of prospect HQ',
    state                       VARCHAR(50)    COMMENT 'State / province',
    zip_code                    VARCHAR(20)    COMMENT 'Postal code',
    prospect_country            VARCHAR(50)    COMMENT 'Prospect country name',

    -- NAICS industry classification -----------------------------------------
    naics_industry_group        VARCHAR(150)   COMMENT 'NAICS industry group description',
    naics_industry_group_code   VARCHAR(10)    COMMENT 'NAICS 4-digit industry group code',
    naics_sub_industry_code     VARCHAR(10)    COMMENT 'NAICS 6-digit sub-industry code',
    naics_sub_industry          VARCHAR(200)   COMMENT 'NAICS sub-industry description',

    -- Financials ------------------------------------------------------------
    sales_size                  BIGINT         COMMENT 'Annual revenue / sales size in USD',

    -- Record metadata -------------------------------------------------------
    created_dt                  TIMESTAMP      COMMENT 'Record creation timestamp',
    status                      VARCHAR(50)    COMMENT 'Pipeline status (see lifecycle above)',
    sub_status                  VARCHAR(100)   COMMENT 'Detailed sub-status',
    gci_number                  VARCHAR(30)    COMMENT 'Global Client Identifier (GCI / Party ID)',
    assigned_me_id              INT            COMMENT 'ME assigned - populated by FM10',

    -- Source / channel ------------------------------------------------------
    data_source                 VARCHAR(50)    COMMENT 'Source system: DNB | ZOOMINFO | INTERNAL | REFERRAL | CAMPAIGN',
    sub_source                  VARCHAR(100)   COMMENT 'Granular source within data_source',
    decision                    VARCHAR(50)    COMMENT 'Final decision on the lead',
    parent_company_name         VARCHAR(255)   COMMENT 'Parent company name (corporate hierarchy)',
    lead_owner                  INT            COMMENT 'Employee ID of current lead owner',

    -- FM1 / FM2 filter outputs (populated by Phase 1) ------------------------
    prospect_filtered           BOOLEAN        COMMENT 'True if prospect was filtered out',
    pco                         VARCHAR(50)    COMMENT 'Primary Client Officer code',
    filtered_reason             VARCHAR(255)   COMMENT 'Reason prospect was filtered (FM1 / FM2 code)'
)
COMMENT 'Master table of all leads/prospects for consumer banking sales pipeline'
ROW FORMAT DELIMITED
FIELDS TERMINATED BY '|'
STORED AS TEXTFILE;
-- NOTE: No skip.header.line.count here.
--       Spark insertInto writes headerless part-files; adding this property
--       would silently drop one data row per part-file on every pipeline write.
--       Load the initial CSV without a header (see generate_data.py).


-- -------------------------------------------------------------------------
-- 2. ME_PROFILE
--    Market Executive master - simplified to region-only matching (Phase 1).
--    Read-only from the pipeline; populated by the HR/CRM feed.
-- -------------------------------------------------------------------------
DROP TABLE IF EXISTS ME_PROFILE;

CREATE TABLE ME_PROFILE (
    me_id                               INT            COMMENT 'Unique Market Executive identifier',
    me_name                             STRING         COMMENT 'Full name of the Market Executive',
    region                              STRING         COMMENT 'Global region: NAM | EMEA | APAC | LATAM',
    market                              STRING         COMMENT 'Market / sub-region covered',
    covered_zip_codes                   ARRAY<STRING>  COMMENT 'Zip/postal codes covered (reserved for future use)',
    covered_naics_industry_group_code   ARRAY<STRING>  COMMENT 'NAICS 4-digit group codes (reserved for future use)',
    covered_naics_sub_industry_code     ARRAY<STRING>  COMMENT 'NAICS 6-digit sub-industry codes (reserved for future use)'
)
COMMENT 'Market Executive profiles - region-only matching in Phase 1'
ROW FORMAT DELIMITED
FIELDS TERMINATED BY '|'
COLLECTION ITEMS TERMINATED BY ','
STORED AS TEXTFILE
TBLPROPERTIES ('skip.header.line.count'='1');