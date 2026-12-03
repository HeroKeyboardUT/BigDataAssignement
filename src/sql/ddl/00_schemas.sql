-- Three layers, one schema each, plus the build's own record:
--   staging : raw CSV columns we use, typed; plus cleaned/aggregated helper tables
--   dw      : star schema (dimensions + facts) with PK / FK / CHECK constraints
--   mart    : read-only views for KPIs, dashboard and DSS (no data copied)
--   meta    : how this warehouse was built (05_meta.sql)
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS dw;
CREATE SCHEMA IF NOT EXISTS mart;
CREATE SCHEMA IF NOT EXISTS meta;
