#!/usr/bin/env python3
"""
stream_bson.py — Stream BSON files into Snowflake via Snowpipe Streaming Python SDK.

Supported input modes:
  --file   path/to/data.bson           Single BSON file (sequence of documents)
  --dir    path/to/bson_dir/           All .bson files in a directory
  --watch  path/to/bson_dir/           Watch a directory for new .bson files (continuous)

Each BSON document is decoded to a Python dict, then sent as a VARIANT row
through the Snowpipe Streaming channel.  Nested BSON types (ObjectId, Decimal128,
datetime, Binary, etc.) are converted to JSON-safe Python types automatically.
"""

import os
os.environ["SS_LOG_LEVEL"] = "warn"

import argparse
import glob
import json
import sys
import time
import signal
from datetime import datetime, date
from pathlib import Path
from typing import Any, Dict, Generator, List, Optional

import bson
from bson import decode_all, decode_file_iter, ObjectId, Decimal128, Binary
from bson.codec_options import CodecOptions

from snowflake.ingest.streaming import StreamingIngestClient


def bson_value_to_python(val: Any) -> Any:
    if isinstance(val, ObjectId):
        return str(val)
    if isinstance(val, Decimal128):
        return float(val.to_decimal())
    if isinstance(val, Binary):
        return val.hex()
    if isinstance(val, bytes):
        return val.hex()
    if isinstance(val, datetime):
        return val.isoformat()
    if isinstance(val, date):
        return val.isoformat()
    if isinstance(val, dict):
        return {k: bson_value_to_python(v) for k, v in val.items()}
    if isinstance(val, list):
        return [bson_value_to_python(item) for item in val]
    return val


def bson_doc_to_row(doc: dict, source_file: Optional[str] = None) -> Dict[str, Any]:
    cleaned = bson_value_to_python(doc)
    if source_file:
        cleaned["_source_file"] = source_file
    return cleaned


def iter_bson_file(filepath: str) -> Generator[dict, None, None]:
    with open(filepath, "rb") as f:
        for doc in decode_file_iter(f, codec_options=CodecOptions()):
            yield doc


def stream_file(
    channel,
    filepath: str,
    batch_size: int = 1000,
    start_offset: int = 0,
) -> int:
    batch: List[Dict[str, Any]] = []
    offset = start_offset
    total = 0
    fname = Path(filepath).name

    for doc in iter_bson_file(filepath):
        row = bson_doc_to_row(doc, source_file=fname)
        batch.append(row)
        offset += 1

        if len(batch) >= batch_size:
            channel.append_rows(
                batch,
                start_offset_token=str(offset - len(batch)),
                end_offset_token=str(offset - 1),
            )
            total += len(batch)
            print(f"  [{fname}] Sent {total} rows ...", flush=True)
            batch = []

    if batch:
        channel.append_rows(
            batch,
            start_offset_token=str(offset - len(batch)),
            end_offset_token=str(offset - 1),
        )
        total += len(batch)

    print(f"  [{fname}] Done — {total} rows sent.")
    return offset


def main():
    parser = argparse.ArgumentParser(description="Stream BSON into Snowflake")
    parser.add_argument("-d", "--database",   required=True)
    parser.add_argument("-s", "--schema",     required=True)
    parser.add_argument("-p", "--pipe",       default="BSON_PIPE")
    parser.add_argument("-c", "--channel",    default="BSON_CHANNEL")
    parser.add_argument("-b", "--batch-size", type=int, default=1000)
    parser.add_argument("--profile",          default="profile.json")

    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--file",  help="Single .bson file")
    group.add_argument("--dir",   help="Directory of .bson files (one-shot)")
    group.add_argument("--watch", help="Directory to watch for new .bson files (continuous)")

    args = parser.parse_args()

    client = StreamingIngestClient(
        client_name="BSON_STREAMER",
        db_name=args.database,
        schema_name=args.schema,
        pipe_name=args.pipe,
        profile_json=args.profile,
    )
    print(f"Connected to {args.database}.{args.schema}.{args.pipe}")

    channel, status = client.open_channel(args.channel)
    print(f"Channel opened: {channel.channel_name}")

    offset = 0

    if args.file:
        offset = stream_file(channel, args.file, args.batch_size, offset)

    elif args.dir:
        files = sorted(glob.glob(os.path.join(args.dir, "*.bson")))
        if not files:
            print(f"No .bson files found in {args.dir}")
            sys.exit(1)
        print(f"Found {len(files)} .bson file(s)")
        for fp in files:
            offset = stream_file(channel, fp, args.batch_size, offset)

    elif args.watch:
        seen = set()
        running = True

        def _stop(*_):
            nonlocal running
            running = False
            print("\nStopping watcher ...")

        signal.signal(signal.SIGINT, _stop)
        signal.signal(signal.SIGTERM, _stop)

        print(f"Watching {args.watch} for new .bson files (Ctrl+C to stop) ...")
        while running:
            files = set(glob.glob(os.path.join(args.watch, "*.bson")))
            new_files = sorted(files - seen)
            for fp in new_files:
                offset = stream_file(channel, fp, args.batch_size, offset)
                seen.add(fp)
            time.sleep(2)

    print("Flushing ...")
    channel.wait_for_flush(timeout_seconds=30)

    st = channel.get_channel_status()
    print(f"Rows inserted: {st.rows_inserted_count}  |  Rows parsed: {st.rows_parsed_count}")

    channel.close()
    client.close()
    print("Done.")


if __name__ == "__main__":
    main()
