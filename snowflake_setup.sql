/*
  Snowpipe Streaming – Snowflake-side setup for BSON ingestion
  Run each section with the appropriate role as noted.
*/

-- ============================================================================
-- SECTION 1 — Role & privileges  (run as ACCOUNTADMIN or SECURITYADMIN)
-- ============================================================================
USE ROLE ACCOUNTADMIN;

SET database_name  = '<DATABASE_NAME>';   -- ← edit
SET schema_name    = '<SCHEMA_NAME>';     -- ← edit
SET developer_user = '<YOUR_USER>';       -- ← edit (your interactive user)

CREATE ROLE IF NOT EXISTS STREAMING_ROLE
    COMMENT = 'Role used for Snowpipe Streaming';

GRANT ROLE STREAMING_ROLE TO USER IDENTIFIER($developer_user);

GRANT USAGE ON DATABASE IDENTIFIER($database_name) TO ROLE STREAMING_ROLE;
GRANT USAGE ON SCHEMA   IDENTIFIER($database_name || '.' || $schema_name)
    TO ROLE STREAMING_ROLE;
GRANT CREATE TABLE, CREATE PIPE
    ON SCHEMA IDENTIFIER($database_name || '.' || $schema_name)
    TO ROLE STREAMING_ROLE;

-- ============================================================================
-- SECTION 2 — Service-account user  (run as ACCOUNTADMIN)
-- ============================================================================
CREATE USER IF NOT EXISTS STREAMING_SVC_USER
    TYPE    = SERVICE
    COMMENT = 'Service account for Snowpipe Streaming BSON ingestion';

GRANT ROLE STREAMING_ROLE TO USER STREAMING_SVC_USER;
ALTER USER STREAMING_SVC_USER SET DEFAULT_ROLE = STREAMING_ROLE;

CREATE OR REPLACE AUTHENTICATION POLICY auth_streaming_keypair
    AUTHENTICATION_METHODS = ('KEYPAIR')
    CLIENT_TYPES           = ('DRIVERS');

ALTER USER STREAMING_SVC_USER
    SET AUTHENTICATION POLICY auth_streaming_keypair
      , RSA_PUBLIC_KEY = '<PASTE_PUBLIC_KEY_HERE>';   -- ← from setup.sh output

-- ============================================================================
-- SECTION 3 — Target table & pipe  (run as STREAMING_ROLE)
-- ============================================================================
USE ROLE STREAMING_ROLE;
USE DATABASE IDENTIFIER($database_name);
USE SCHEMA   IDENTIFIER($schema_name);

CREATE OR REPLACE TABLE BSON_RAW (
    raw_data       VARIANT,
    source_file    STRING,
    ingested_at    TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE OR REPLACE PIPE BSON_PIPE
AS COPY INTO BSON_RAW (raw_data, source_file) FROM (
    SELECT $1, $1:_source_file
    FROM TABLE(DATA_SOURCE(TYPE => 'STREAMING'))
);

-- ============================================================================
-- SECTION 4 — (Optional) Flattened table with auto-column matching
-- ============================================================================
CREATE OR REPLACE TABLE BSON_FLAT (
    _id            STRING,
    name           STRING,
    value          NUMBER,
    tags           VARIANT,
    created_at     TIMESTAMP_NTZ,
    ingested_at    TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE OR REPLACE PIPE BSON_FLAT_PIPE
AS COPY INTO BSON_FLAT
FROM TABLE(DATA_SOURCE(TYPE => 'STREAMING'))
MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;

-- ============================================================================
-- SECTION 5 — Verify channels  (run anytime)
-- ============================================================================
SHOW CHANNELS;
