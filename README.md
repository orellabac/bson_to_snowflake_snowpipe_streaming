# Snowpipe Streaming for BSON Ingestion — Step-by-Step Guide

> **Goal**: Stream BSON documents (e.g. MongoDB exports) into Snowflake in near-real-time using the Snowpipe Streaming Python SDK (High-Performance Architecture).

---

## Architecture Overview

```
┌──────────────┐     ┌───────────────────┐     ┌────────────┐     ┌───────────────┐
│  BSON Files  │────▶│  stream_bson.py   │────▶│  Snowpipe   │────▶│  BSON_RAW     │
│  (.bson)     │     │  Python SDK       │     │  Channel    │     │  (VARIANT)    │
└──────────────┘     │  • decode BSON    │     │  auto-flush │     └───────────────┘
                     │  • type-safe conv │     │  (~1 sec)   │
                     │  • batch rows     │     └────────────┘
                     └───────────────────┘
```

**Key benefits of this approach:**
- Near-real-time: data queryable within ~1-2 seconds of production
- Up to 10 GB/s throughput (uncompressed)
- Cost-predictable: charged by input bytes only
- SQL transformations at ingest time via PIPE/COPY integration

---

## Prerequisites

| Requirement | Details |
|---|---|
| Python | 3.9+ |
| Snowflake account | With Snowpipe Streaming enabled (High-Performance Architecture) |
| OpenSSL | For RSA key generation |
| Admin access | ACCOUNTADMIN or equivalent to create roles/users (one-time) |

---

## Step 1 — Run the Setup Script

The `setup.sh` script creates a virtual environment, installs dependencies, and generates an RSA key pair.

```bash
cd snowpipe_streaming_bson/
chmod +x setup.sh
./setup.sh
```

**What it does:**
1. Creates Python venv at `./streaming-lab/`
2. Installs `snowpipe-streaming`, `bson` (via `pymongo`)
3. Generates `rsa_key.p8` (private) and `rsa_key.pub` (public)
4. Prints the public key string you need for Snowflake

**Output** — copy the public key for Step 2:

```
Public key (assign to your Snowflake service-account user):
MIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEA...
```

---

## Step 2 — Snowflake Account Setup (SQL)

Open `snowflake_setup.sql` and replace the placeholder values:

| Placeholder | Replace with |
|---|---|
| `<DATABASE_NAME>` | Your target database |
| `<SCHEMA_NAME>` | Your target schema |
| `<YOUR_USER>` | Your Snowflake username |
| `<PASTE_PUBLIC_KEY_HERE>` | The public key from Step 1 |

Then execute each section in order. The SQL creates:

### Section 1 — Role & Privileges (ACCOUNTADMIN)
```sql
CREATE ROLE IF NOT EXISTS STREAMING_ROLE;
-- Grants: USAGE on DB/schema, CREATE TABLE, CREATE PIPE
```

### Section 2 — Service Account User (ACCOUNTADMIN)
```sql
CREATE USER IF NOT EXISTS STREAMING_SVC_USER TYPE = SERVICE;
-- Assigns STREAMING_ROLE, key-pair auth policy, RSA public key
```

### Section 3 — Target Table & Pipe (STREAMING_ROLE)

**Raw table** — stores the full BSON document as VARIANT plus metadata:

```sql
CREATE TABLE BSON_RAW (
    raw_data    VARIANT,
    source_file STRING,
    ingested_at TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE PIPE BSON_PIPE
AS COPY INTO BSON_RAW (raw_data, source_file) FROM (
    SELECT $1, $1:_source_file
    FROM TABLE(DATA_SOURCE(TYPE => 'STREAMING'))
);
```

The PIPE definition applies **SQL transformation at ingest time** — it extracts `_source_file` from the payload and stores the full document in `raw_data`.

### Section 4 — (Optional) Flattened Table

For auto-matching JSON keys to columns:

```sql
CREATE PIPE BSON_FLAT_PIPE
AS COPY INTO BSON_FLAT
FROM TABLE(DATA_SOURCE(TYPE => 'STREAMING'))
MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;
```

---

## Step 3 — Configure Connection

Edit `profile.json` with your Snowflake account details:

```json
{
    "user": "STREAMING_SVC_USER",
    "account": "ORGNAME-ACCTNAME",
    "url": "https://ORGNAME-ACCTNAME.snowflakecomputing.com:443",
    "private_key_file": "rsa_key.p8",
    "role": "STREAMING_ROLE"
}
```

> **Finding your account identifier**: Go to Snowsight → click your name (bottom-left) → the account locator is shown as `ORG-ACCOUNT`.

---

## Step 4 — Test the Connection

```bash
source streaming-lab/bin/activate

python3 test_connection.py -d MY_DATABASE -s MY_SCHEMA -p BSON_PIPE
```

**Expected output:**
```
Connecting to MY_DATABASE.MY_SCHEMA.BSON_PIPE ...
Client connected: BSON_TEST
Channel opened:   TEST_CHANNEL  (status=SUCCESS)
Channel closed:   TEST_CHANNEL
Client disconnected. Connection test passed!
```

If you see errors:
- `SfApiAuthError` → check `profile.json` user/account/key
- `ChannelNotFound` → verify the PIPE exists and the role has OPERATE privilege

---

## Step 5 — Generate Sample BSON Data (for testing)

```bash
python3 generate_sample_bson.py sample_data 3 500
```

Creates 3 files × 500 documents each in `./sample_data/`:
```
sample_data/
├── sample_000.bson   (500 docs)
├── sample_001.bson   (500 docs)
└── sample_002.bson   (500 docs)
```

Each document contains: `_id` (ObjectId), `name`, `value` (Decimal128), `tags` (array), `nested` (subdocument), `created_at` (datetime) — exercising all common BSON types.

---

## Step 6 — Stream BSON into Snowflake

### Mode A: Single file
```bash
python3 stream_bson.py \
    -d MY_DATABASE -s MY_SCHEMA -p BSON_PIPE \
    --file sample_data/sample_000.bson
```

### Mode B: Entire directory (one-shot)
```bash
python3 stream_bson.py \
    -d MY_DATABASE -s MY_SCHEMA -p BSON_PIPE \
    --dir sample_data/
```

### Mode C: Watch directory (continuous)
```bash
python3 stream_bson.py \
    -d MY_DATABASE -s MY_SCHEMA -p BSON_PIPE \
    --watch /path/to/incoming_bson/
```
This mode polls every 2 seconds for new `.bson` files and streams them as they appear. Press `Ctrl+C` to stop gracefully.

### CLI Options

| Flag | Default | Description |
|---|---|---|
| `-d` / `--database` | (required) | Snowflake database |
| `-s` / `--schema` | (required) | Snowflake schema |
| `-p` / `--pipe` | `BSON_PIPE` | Pipe name |
| `-c` / `--channel` | `BSON_CHANNEL` | Channel name |
| `-b` / `--batch-size` | `1000` | Rows per `append_rows()` call |
| `--profile` | `profile.json` | Path to connection profile |

**Expected output:**
```
Connected to MY_DATABASE.MY_SCHEMA.BSON_PIPE
Channel opened: BSON_CHANNEL
Found 3 .bson file(s)
  [sample_000.bson] Sent 500 rows ...
  [sample_000.bson] Done — 500 rows sent.
  [sample_001.bson] Sent 500 rows ...
  ...
Flushing ...
Rows inserted: 1500  |  Rows parsed: 1500
Done.
```

---

## Step 7 — Query Your Data

```sql
-- Raw VARIANT column — full document
SELECT raw_data, source_file, ingested_at
FROM BSON_RAW
LIMIT 10;

-- Extract nested fields with Snowflake semi-structured syntax
SELECT
    raw_data:_id::STRING            AS doc_id,
    raw_data:name::STRING           AS name,
    raw_data:value::FLOAT           AS value,
    raw_data:tags                   AS tags,
    raw_data:nested.counter::INT    AS counter,
    raw_data:created_at::TIMESTAMP  AS created_at,
    source_file,
    ingested_at
FROM BSON_RAW;

-- Flatten array fields
SELECT
    raw_data:name::STRING AS name,
    t.value::STRING       AS tag
FROM BSON_RAW,
    LATERAL FLATTEN(input => raw_data:tags) t;
```

---

## How BSON Type Conversion Works

The `stream_bson.py` script handles all standard BSON types:

| BSON Type | Python Intermediate | Snowflake Column |
|---|---|---|
| ObjectId | `str` (hex) | STRING / VARIANT |
| Decimal128 | `float` | NUMBER / FLOAT |
| Binary | `str` (hex) | STRING |
| datetime | `str` (ISO 8601) | TIMESTAMP |
| date | `str` (ISO 8601) | DATE |
| Document (nested) | `dict` | VARIANT (nested) |
| Array | `list` | VARIANT (array) |
| int32 / int64 | `int` | NUMBER |
| double | `float` | FLOAT |
| string | `str` | STRING |
| boolean | `bool` | BOOLEAN |
| null | `None` | NULL |

The `bson_value_to_python()` function recursively converts every value to a JSON-serializable Python type before passing it to the SDK's `append_rows()`.

---

## Key Concepts

### Channels
- A channel is a **logical, named streaming connection** to a single table.
- Ordering is preserved **within** a channel but **not across** channels to the same table.
- Channels auto-flush every ~1 second by default.
- Channels survive client disconnects — reopen with the same name to resume from the last offset token.
- Multiple channels can write to the same table (useful for parallel producers).

### Offset Tokens
- Optional string markers to track ingestion progress.
- Use them for **exactly-once semantics**: on restart, read the last committed offset, then resume.
- Retrieved via `channel.get_latest_committed_offset_token()`.

### Flush Behavior
- **Auto-flush**: every ~1 second (default).
- **Manual flush**: `channel.initiate_flush()` (async) or `channel.wait_for_flush(timeout)` (blocking).
- Calling `channel.close()` waits for flush by default.

### Cost Model
- Charged based on **input bytes** only (volume-based).
- No warehouse compute charges for the streaming ingest itself.

---

## Troubleshooting

| Symptom | Likely Cause | Fix |
|---|---|---|
| `SfApiAuthError` | Wrong key or account | Verify `profile.json`, re-check RSA key assignment |
| `ChannelNotFound` | Pipe doesn't exist or wrong role | Run `SHOW PIPES` with STREAMING_ROLE |
| `rows_error_count > 0` | Schema mismatch or bad data | Check `channel.get_channel_status().last_error_message` |
| Slow ingestion | Small batch size | Increase `--batch-size` to 5000–10000 |
| `MemoryThresholdExceeded` | Too much buffered data | Reduce batch size or add more channels |

---

## File Inventory

```
snowpipe_streaming_bson/
├── setup.sh                  # One-time setup: venv + deps + RSA keys
├── snowflake_setup.sql       # SQL to create role, user, table, pipe
├── profile.json              # Connection config (edit before use)
├── test_connection.py        # Verify connectivity
├── stream_bson.py            # Main streaming script (file/dir/watch)
├── generate_sample_bson.py   # Generate test .bson files
└── GUIDE.md                  # This guide
```

---

## References

- [Snowpipe Streaming High-Performance Architecture](https://docs.snowflake.com/en/user-guide/snowpipe-streaming/snowpipe-streaming-high-performance-overview)
- [Python SDK API Reference](https://docs.snowflake.com/en/user-guide/snowpipe-streaming-sdk-python/reference/latest/api/snowflake/ingest/streaming/index)
- [Snowpipe Streaming Python SDK (PyPI)](https://pypi.org/project/snowpipe-streaming/)
- [Official SDK Examples (GitHub)](https://github.com/snowflakedb/snowpipe-streaming-sdk-examples/tree/main/python-example)
- [Original Blog Post by Sabrina Liu](https://medium.com/snowflake/snowpipe-streaming-python-sdk-26327a8e4127)
