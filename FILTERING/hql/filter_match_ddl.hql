-- =========================================================================
-- Filter & Match Pipeline - Complete Hive DDL
-- =========================================================================
-- Single-file DDL: database, tables, and validation queries.
-- Data is already loaded in the Hadoop cluster - no CSV load steps needed.
--
-- Target platform : Apache Hive 3.x / 4.x on YARN cluster
-- Database        : sgs_1h_cmpny  (update to match your cluster DB name)
--
-- Usage:
--   beeline -u "jdbc:hive2://<hs2-host>:10000/" -f filter_match_ddl.hql
-- =========================================================================


-- #########################################################################
-- SECTION 1: DATABASE
-- #########################################################################

CREATE DATABASE IF NOT EXISTS sgs_1h_cmpny
    COMMENT 'Global Consumer Banking - Lead Management & Filter-Match Pipeline';

USE sgs_1h_cmpny;


-- #########################################################################
-- SECTION 2: TABLE DDL
-- #########################################################################


-- 2A. LEAD_MASTER
--     Master prospect/lead table.  All pipeline status transitions land here.
--
--     Status lifecycle managed by the FM pipeline (additive-only - original
--     READY rows are never updated or archived):
--       READY          -> initial state from upstream research pod (stays forever)
--       FILTERED_OUT   -> failed FM1 (duplicate/client) or FM2 (revenue)
--       READY_TO_SCORE -> passed all filters; ME assigned or queued for review
--
--     NOTE: No skip.header.line.count.
--       Spark insertInto writes headerless part-files; adding this property
--       would silently drop one data row per part-file on every pipeline write.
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

    -- FM10 routing outputs (populated by ME assignment phase) ---------------
    routing_basis               VARCHAR(50)    COMMENT 'GEOGRAPHY (region match) - future phases may add NAICS | REVENUE | COMBINATION',
    routing_status              VARCHAR(20)    COMMENT 'MATCHED | UNMATCHED',
    assignment_dt               TIMESTAMP      COMMENT 'Timestamp when ME was assigned',

    -- Source / channel ------------------------------------------------------
    data_source                 VARCHAR(50)    COMMENT 'Source system: DNB | ZOOMINFO | INTERNAL | REFERRAL | CAMPAIGN',
    sub_source                  VARCHAR(100)   COMMENT 'Granular source within data_source',
    decision                    VARCHAR(50)    COMMENT 'Final decision on the lead',
    parent_company_name         VARCHAR(255)   COMMENT 'Parent company name (corporate hierarchy)',
    lead_owner                  INT            COMMENT 'Employee ID of current lead owner',

    -- FM1 / FM2 filter outputs (populated by Phase 1) ------------------------
    prospect_filtered           BOOLEAN        COMMENT 'True if prospect was filtered out',
    pco                         VARCHAR(50)    COMMENT 'Primary Client Officer code',
    portfolio_owner             VARCHAR(255)   COMMENT 'Portfolio owner name from client record (used in GCI 3-step filter)',
    entity_owner                VARCHAR(255)   COMMENT 'Entity owner name from client record (used in GCI 3-step filter)',
    filtered_reason             VARCHAR(255)   COMMENT 'Reason prospect was filtered (FM1 / FM2 code)'
)
COMMENT 'Master table of all leads/prospects - 32 columns, includes FM10 routing metadata'
ROW FORMAT DELIMITED
FIELDS TERMINATED BY '|'
STORED AS TEXTFILE;


-- -------------------------------------------------------------------------
-- 2B. ME_PROFILE
--     Market Executive master. Simplified for Phase 1 - only identity and
--     coverage geography columns are populated. Industry-specialty columns
--     (covered_zip_codes, covered_naics_*) are kept as stubs for future use.
--
--     skip.header.line.count=1 because the source data includes a header row.
-- -------------------------------------------------------------------------
DROP TABLE IF EXISTS ME_PROFILE;

CREATE TABLE ME_PROFILE (
    -- Identity --------------------------------------------------------------
    me_id                               INT            COMMENT 'Unique Market Executive identifier',
    me_name                             STRING         COMMENT 'Full name of the Market Executive',

    -- Coverage geography ----------------------------------------------------
    region                              STRING         COMMENT 'Global region: NAM | EMEA | APAC | LATAM',
    market                              STRING         COMMENT 'Market / sub-region covered',

    -- Industry-specialty stubs (not yet populated - future phase) -----------
    covered_zip_codes                   ARRAY<STRING>  COMMENT 'Zip/postal codes covered (stub - future phase)',
    covered_naics_industry_group_code   ARRAY<STRING>  COMMENT 'NAICS 4-digit group codes covered (stub - future phase)',
    covered_naics_sub_industry_code     ARRAY<STRING>  COMMENT 'NAICS 6-digit sub-industry codes covered (stub - future phase)'
)
COMMENT 'Market Executive profiles - simplified for Phase 1 (region-only matching)'
ROW FORMAT DELIMITED
FIELDS TERMINATED BY '|'
COLLECTION ITEMS TERMINATED BY ','
STORED AS TEXTFILE
TBLPROPERTIES ('skip.header.line.count'='1');


-- #########################################################################
-- SECTION 3: VERIFICATION QUERIES
-- #########################################################################

-- 3A. Row counts
SELECT 'LEAD_MASTER' AS tbl, COUNT(*) AS row_count FROM LEAD_MASTER
UNION ALL
SELECT 'ME_PROFILE',         COUNT(*)             FROM ME_PROFILE;

-- 3B. Confirm business-logic columns are empty before pipeline run
SELECT
    COUNT(*)                                                         AS total_rows,
    SUM(CASE WHEN status              = 'READY' THEN 1 ELSE 0 END) AS ready_count,
    SUM(CASE WHEN assigned_me_id     IS NULL   THEN 1 ELSE 0 END) AS null_assigned_me_id,
    SUM(CASE WHEN prospect_filtered   IS NULL   THEN 1 ELSE 0 END) AS null_prospect_filtered,
    SUM(CASE WHEN filtered_reason     IS NULL
               OR filtered_reason     = ''      THEN 1 ELSE 0 END) AS null_filtered_reason
FROM LEAD_MASTER;

-- 3C. Spot-check ME_PROFILE: MEs available per region for FM10
SELECT region, COUNT(*) AS me_count
FROM ME_PROFILE
GROUP BY region
ORDER BY region;


-- #########################################################################
-- SECTION 4: SAMPLE EXPLORATION QUERIES
-- #########################################################################

-- 4A. LEAD_MASTER: distribution by region and status
SELECT region, status, COUNT(*) AS leads
FROM LEAD_MASTER
GROUP BY region, status
ORDER BY region, leads DESC;

-- 4B. LEAD_MASTER: sales-size banding for portfolio sizing
SELECT
    CASE
        WHEN sales_size <  10000000 THEN 'SMB (<$10M)'
        WHEN sales_size < 500000000 THEN 'Middle Market ($10M-$500M)'
        ELSE                             'Large Corporate ($500M+)'
    END AS size_band,
    COUNT(*) AS prospects,
    ROUND(AVG(sales_size), 0) AS avg_rev
FROM LEAD_MASTER
GROUP BY
    CASE
        WHEN sales_size <  10000000 THEN 'SMB (<$10M)'
        WHEN sales_size < 500000000 THEN 'Middle Market ($10M-$500M)'
        ELSE                             'Large Corporate ($500M+)'
    END;

-- 4C. ME_PROFILE: MEs by region
SELECT me_id, me_name, region, market
FROM ME_PROFILE
ORDER BY region, me_id
LIMIT 20;

-- 4D. Assignment candidate preview (join prospects to MEs on region)
SELECT l.prospect_id, l.company_name, l.region,
       m.me_id, m.me_name
FROM LEAD_MASTER l
JOIN ME_PROFILE m
  ON l.region = m.region
WHERE l.assigned_me_id IS NULL
LIMIT 10;


-- #########################################################################
-- SECTION 5: POST-PIPELINE OUTPUT QUERIES  (run after pipeline execution)
-- #########################################################################

-- 5A. Status distribution after pipeline run
SELECT status, COUNT(*) AS cnt
FROM LEAD_MASTER
GROUP BY status
ORDER BY cnt DESC;

-- 5B. Filter breakdown
SELECT filtered_reason, COUNT(*) AS cnt
FROM LEAD_MASTER
WHERE status = 'FILTERED_OUT'
GROUP BY filtered_reason
ORDER BY cnt DESC;

-- 5C. Assigned prospects with ME routing detail (READY_TO_SCORE + MATCHED)
SELECT l.prospect_id, l.company_name, l.region, l.state, l.sales_size,
       l.assigned_me_id, l.routing_basis, l.routing_status, l.assignment_dt
FROM LEAD_MASTER l
WHERE l.status = 'READY_TO_SCORE'
  AND l.routing_status = 'MATCHED'
ORDER BY l.prospect_id;

-- 5D. Unmatched prospects (queued for FM12 manual review)
SELECT l.prospect_id, l.company_name, l.region, l.state,
       l.naics_industry_group_code, l.sales_size
FROM LEAD_MASTER l
WHERE l.status = 'READY_TO_SCORE'
  AND l.routing_status = 'UNMATCHED'
ORDER BY l.prospect_id;

-- 5E. ME assignment routing summary (from LEAD_MASTER)
SELECT routing_basis, routing_status, COUNT(*) AS cnt
FROM LEAD_MASTER
WHERE routing_status IS NOT NULL
GROUP BY routing_basis, routing_status
ORDER BY cnt DESC;

-- =========================================================================
-- END
-- =========================================================================