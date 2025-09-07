from pyiceberg.catalog import load_catalog
import pyarrow as pa
import time
from pyiceberg.exceptions import CommitFailedException
import random

region = "eu-central-1"

print("Starting Kafka Consumer")

max_retries = 10
max_backoff = 5
schema = pa.schema([
    ("model", pa.string()),
    ("deviceid", pa.string()),
    ("interface", pa.string()),
    ("interfacestatus", pa.string()),
    ("cpuusage", pa.int32()),
    ("memoryusage", pa.int32()),
    ("event_time", pa.timestamp("ms")),
])

glue_catalog = load_catalog(
    'default',
    **{
        'client.region': region
    },
    type='glue'
)

table_name = 'poc.modem_data'
#print( f"Table loaded from Glue with schema: {table.schema} ")

def append_to_table(rows):
    df = pa.Table.from_pylist(rows, schema=schema)
    for attempt in range(1, max_retries + 1):
        try:
            table = glue_catalog.load_table(table_name)
            table.append(df)
            print(f"✅ Commit succeeded on attempt {attempt}")
            return True
        except CommitFailedException:
            if attempt == max_retries:
                raise  # rethrow after last attempt
            wait_time = random.uniform(1, max_backoff)
            print(f"⚠️ Commit conflict, retrying in {wait_time:.2f}s (attempt {attempt})")
            time.sleep(wait_time)

