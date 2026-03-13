import os
os.environ["SS_LOG_LEVEL"] = "warn"

import argparse
from snowflake.ingest.streaming import StreamingIngestClient

parser = argparse.ArgumentParser(description="Test Snowpipe Streaming connection")
parser.add_argument("-d", "--database", required=True)
parser.add_argument("-s", "--schema",   required=True)
parser.add_argument("-p", "--pipe",     default="BSON_PIPE")
args = parser.parse_args()

print(f"Connecting to {args.database}.{args.schema}.{args.pipe} ...")

client = StreamingIngestClient(
    client_name="BSON_TEST",
    db_name=args.database,
    schema_name=args.schema,
    pipe_name=args.pipe,
    profile_json="profile.json",
)
print(f"Client connected: {client.client_name}")

channel, status = client.open_channel("TEST_CHANNEL")
print(f"Channel opened:   {channel.channel_name}  (status={status.status_code})")

channel.close()
print(f"Channel closed:   {channel.channel_name}")

client.close()
print("Client disconnected. Connection test passed!")
