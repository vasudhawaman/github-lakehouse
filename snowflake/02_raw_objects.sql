USE ROLE LAKEHOUSE_ROLE;
USE WAREHOUSE LAKEHOUSE_WH;

CREATE SCHEMA IF NOT EXISTS GH_LAKEHOUSE.RAW;
CREATE SCHEMA IF NOT EXISTS GH_LAKEHOUSE.OPS;

CREATE FILE FORMAT IF NOT EXISTS GH_LAKEHOUSE.RAW.GH_JSON_FORMAT
  TYPE = JSON COMPRESSION = AUTO;

-- One row per GitHub event, stored untouched as VARIANT (schema-on-read)
CREATE TABLE IF NOT EXISTS GH_LAKEHOUSE.RAW.GITHUB_EVENTS (
  payload            VARIANT,
  source_file        STRING,
  source_row_number  NUMBER,
  loaded_at          TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP()
);

-- Pipeline run log / reconciliation results
CREATE TABLE IF NOT EXISTS GH_LAKEHOUSE.OPS.PIPELINE_RUNS (
  run_id          STRING DEFAULT UUID_STRING(),
  logged_at       TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP(),
  hour_ts         TIMESTAMP_NTZ,
  s3_key          STRING,
  source_rows     NUMBER,
  snowflake_rows  NUMBER,
  status          STRING,
  details         STRING
);
