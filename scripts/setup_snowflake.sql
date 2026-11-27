-- ============================================================================
-- Run this script once in Snowflake Web (Snowsight Worksheet)
-- Sets up Warehouse, Database, Medallion Schemas, Stages, and File Formats
-- ============================================================================

USE ROLE ACCOUNTADMIN;

CREATE WAREHOUSE IF NOT EXISTS COMPUTE_WH
  WITH WAREHOUSE_SIZE = 'XSMALL'
  AUTO_SUSPEND = 60
  AUTO_RESUME = TRUE
  INITIALLY_SUSPENDED = TRUE;

CREATE DATABASE IF NOT EXISTS OLIST_DW;
USE DATABASE OLIST_DW;

-- Medallion Schemas
CREATE SCHEMA IF NOT EXISTS RAW_BRONZE;   -- Raw ingested batches (COPY INTO)
CREATE SCHEMA IF NOT EXISTS SILVER;       -- Cleaned & MERGEd tables
CREATE SCHEMA IF NOT EXISTS SNAPSHOTS;    -- dbt SCD Type 2 snapshots
CREATE SCHEMA IF NOT EXISTS GOLD;         -- Star Schema Dimensions, Incremental Facts & BI Marts

-- File Formats & Internal Stage for Snowpipe / COPY INTO
CREATE OR REPLACE FILE FORMAT RAW_BRONZE.PARQUET_FMT
  TYPE = PARQUET
  COMPRESSION = SNAPPY;

CREATE OR REPLACE FILE FORMAT RAW_BRONZE.CSV_FMT
  TYPE = CSV
  FIELD_OPTIONALLY_ENCLOSED_BY = '"'
  SKIP_HEADER = 1
  NULL_IF = ('', 'NULL', 'null');

CREATE STAGE IF NOT EXISTS RAW_BRONZE.OLIST_STAGE
  FILE_FORMAT = RAW_BRONZE.PARQUET_FMT;

-- Optional: Grant permissions if using a dedicated dbt/Airflow role
-- GRANT USAGE ON WAREHOUSE COMPUTE_WH TO ROLE TRANSFORMER;
-- GRANT ALL PRIVILEGES ON DATABASE OLIST_DW TO ROLE TRANSFORMER;
