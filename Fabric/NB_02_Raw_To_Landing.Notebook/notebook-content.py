# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "2cdb989e-0fc2-42c8-8f0b-d5d05a67f699",
# META       "default_lakehouse_name": "CelebNexa_Lakehouse",
# META       "default_lakehouse_workspace_id": "a2bc0ec6-d699-4c13-a852-c5c026412b1d",
# META       "known_lakehouses": [
# META         {
# META           "id": "2cdb989e-0fc2-42c8-8f0b-d5d05a67f699"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

from pyspark.sql.functions import (
    col,
    lit,
    length,
    substring
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# STEP 1: DYNAMIC RAW FILE DISCOVERY
# ============================================================

import os
import re
from datetime import datetime, timezone

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    TimestampType
)

RAW_PATH = "Files/raw"

inventory_records = []


def discover_files(folder_path, batch_id):

    items = notebookutils.fs.ls(folder_path)

    for item in items:

        if item.isDir:

            discover_files(item.path, batch_id)

        else:

            file_name = item.name

            # Capture file metadata
            extension = os.path.splitext(file_name)[1].lower()

            modified_time = getattr(item, "modifyTime", None)

            modified_at = None

            if modified_time is not None:
                modified_at = datetime.fromtimestamp(
                    modified_time / 1000,
                    tz=timezone.utc
                ).replace(tzinfo=None)

            inventory_records.append({

                "batch_id": batch_id,
                "file_name": file_name,
                "file_extension": extension,
                "raw_file_path": item.path,
                "file_size": int(item.size),
                "source_modified_at": modified_at

            })


# Discover batches dynamically
root_items = notebookutils.fs.ls(RAW_PATH)

batch_folders = [
    item for item in root_items
    if item.isDir
    and re.fullmatch(r"Batch\d+", item.name.rstrip("/"))
]


# Discover files in each batch
for batch in batch_folders:

    batch_id = batch.name.rstrip("/")

    print(f"Discovering: {batch_id}")

    discover_files(batch.path, batch_id)


# Define inventory schema
inventory_schema = StructType([

    StructField("batch_id", StringType(), False),
    StructField("file_name", StringType(), False),
    StructField("file_extension", StringType(), True),
    StructField("raw_file_path", StringType(), False),
    StructField("file_size", LongType(), False),
    StructField("source_modified_at", TimestampType(), True)

])


# Create inventory DataFrame
raw_inventory_df = spark.createDataFrame(
    inventory_records,
    schema=inventory_schema
)


# Display inventory
raw_inventory_df.select(
    "batch_id",
    "file_name",
    "file_extension",
    "file_size",
    "raw_file_path"
).orderBy(
    "file_name"
).show(100, truncate=False)

print("Discovered batches:", len(batch_folders))
print("Discovered physical files:", raw_inventory_df.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import (
    col,
    count,
    sum as spark_sum
)

format_profile_df = (
    raw_inventory_df
    .groupBy("file_extension")
    .agg(
        count("*").alias("file_count"),
        spark_sum("file_size").alias("total_size_bytes")
    )
    .orderBy("file_extension")
)

format_profile_df.show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

for row in raw_inventory_df.orderBy("file_name").collect():

    print("\n" + "=" * 90)
    print(f"FILE: {row.file_name}")
    print(f"SIZE: {row.file_size} bytes")
    print("=" * 90)

    try:
        content = notebookutils.fs.head(row.raw_file_path, 1000)
        print(content[:700])

    except Exception as e:
        print(f"Could not read file: {str(e)}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Detailed structural profiling
# Before creating configuration records, we need to verify record structures, especially:
# - Whether each delimited file has a header.
# - Number of fields in each delimited file.
# - Whether FINWIRE contains multiple record types and different record lengths.
# - Whether any source has inconsistent records.

# CELL ********************

from pyspark.sql.functions import (
    col, count, min, max, size, split, length
)

for row in raw_inventory_df.orderBy("file_name").collect():

    file_name = row.file_name
    file_path = row.raw_file_path

    if file_name in ["BatchDate.txt", "FINWIRE.txt"]:
        continue

    if file_name.endswith((".xml", ".json")):
        continue

    delimiter = "," if file_name.endswith(".csv") else r"\|"

    df = spark.read.text(file_path)

    profile = df.agg(
        count("*").alias("record_count"),
        min(size(split(col("value"), delimiter))).alias("min_fields"),
        max(size(split(col("value"), delimiter))).alias("max_fields"),
        min(length(col("value"))).alias("min_record_length"),
        max(length(col("value"))).alias("max_record_length")
    )

    print(f"\nFILE: {file_name}")
    profile.show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# inspect FINWIRE record types

# CELL ********************

finwire_df = spark.read.text(
    next(
        row.raw_file_path
        for row in raw_inventory_df.collect()
        if row.file_name == "FINWIRE.txt"
    )
)

finwire_df.select(
    substring(col("value"), 15, 3).alias("record_type"),
    length(col("value")).alias("record_length")
).groupBy(
    "record_type",
    "record_length"
).agg(
    count("*").alias("record_count")
).orderBy(
    "record_type",
    "record_length"
).show(100, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Insert file-format metadata

# CELL ********************

format_config_data = [
    (
        "PIPE_HEADER",
        "Pipe Delimited With Header",
        "spark_csv",
        ".txt",
        "|",
        True,
        '"',
        "\\",
        "UTF-8",
        False,
        None,
        "{}",
        True
    ),
    (
        "PIPE_NO_HEADER",
        "Pipe Delimited Without Header",
        "spark_csv",
        ".txt",
        "|",
        False,
        '"',
        "\\",
        "UTF-8",
        False,
        None,
        "{}",
        True
    ),
    (
        "CSV_NO_HEADER",
        "Comma Separated Without Header",
        "spark_csv",
        ".csv",
        ",",
        False,
        '"',
        "\\",
        "UTF-8",
        False,
        None,
        "{}",
        True
    ),
    (
        "FIXED_WIDTH",
        "Fixed Width Text",
        "custom_fixed_width",
        ".txt",
        None,
        None,
        None,
        None,
        "UTF-8",
        False,
        None,
        "{}",
        True
    ),
    (
        "XML",
        "XML Document",
        "custom_xml",
        ".xml",
        None,
        None,
        None,
        None,
        "UTF-8",
        True,
        None,
        "{}",
        True
    ),
    (
        "JSON",
        "JSON Document",
        "spark_json",
        ".json",
        None,
        None,
        None,
        None,
        "UTF-8",
        True,
        None,
        "{}",
        True
    ),
    (
        "SINGLE_LINE_TEXT",
        "Single Line Text",
        "spark_text",
        ".txt",
        None,
        None,
        None,
        None,
        "UTF-8",
        False,
        None,
        "{}",
        True
    )
]

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Create a DataFrame using the table's schema:

# CELL ********************

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    BooleanType
)
from pyspark.sql.functions import current_timestamp

format_schema = StructType([
    StructField("file_format_id", StringType(), False),
    StructField("format_name", StringType(), False),
    StructField("reader_engine", StringType(), False),
    StructField("file_extension", StringType(), True),
    StructField("delimiter", StringType(), True),
    StructField("has_header", BooleanType(), True),
    StructField("quote_char", StringType(), True),
    StructField("escape_char", StringType(), True),
    StructField("encoding", StringType(), True),
    StructField("multiline", BooleanType(), True),
    StructField("compression", StringType(), True),
    StructField("reader_options_json", StringType(), True),
    StructField("is_active", BooleanType(), False)
])

format_df = spark.createDataFrame(
    format_config_data,
    schema=format_schema
)

format_df = (
    format_df
    .withColumn("created_at", current_timestamp())
    .withColumn("updated_at", current_timestamp())
)


format_df.show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# MERGE

# CELL ********************

format_df.createOrReplaceTempView("source_format_config")

spark.sql("""
MERGE INTO operations.file_format_config AS target
USING source_format_config AS source
ON target.file_format_id = source.file_format_id

WHEN MATCHED THEN UPDATE SET
    target.format_name = source.format_name,
    target.reader_engine = source.reader_engine,
    target.file_extension = source.file_extension,
    target.delimiter = source.delimiter,
    target.has_header = source.has_header,
    target.quote_char = source.quote_char,
    target.escape_char = source.escape_char,
    target.encoding = source.encoding,
    target.multiline = source.multiline,
    target.compression = source.compression,
    target.reader_options_json = source.reader_options_json,
    target.is_active = source.is_active,
    target.updated_at = current_timestamp()

WHEN NOT MATCHED THEN INSERT *
""")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Build and Validate Source Metadata

# CELL ********************

from pyspark.sql.types import (
    StructType, StructField,
    StringType, BooleanType
)
from pyspark.sql.functions import current_timestamp, col


# ---------------------------------------------------------
# 1. SOURCE METADATA
# ---------------------------------------------------------

source_config_data = [

    # CONTROL
    ("SRC_BATCH_DATE", "BatchDate", "CONTROL",
     "BatchDate.txt", "SINGLE_LINE_TEXT",
     "Files/raw/{batch_id}/BatchDate.txt",
     "Files/landing/CONTROL/SRC_BATCH_DATE/{batch_id}",
     None, True, "METADATA"),

    # CROSS-DOMAIN REFERENCE
    ("SRC_DATE", "Date", "CROSS_DOMAIN_REFERENCE",
     "Date.txt", "PIPE_HEADER",
     "Files/raw/{batch_id}/Date.txt",
     "Files/landing/CROSS_DOMAIN_REFERENCE/SRC_DATE/{batch_id}",
     None, True, "STATIC_REFERENCE"),

    ("SRC_TIME", "Time", "CROSS_DOMAIN_REFERENCE",
     "Time.txt", "PIPE_HEADER",
     "Files/raw/{batch_id}/Time.txt",
     "Files/landing/CROSS_DOMAIN_REFERENCE/SRC_TIME/{batch_id}",
     None, True, "STATIC_REFERENCE"),

    ("SRC_STATUS_TYPE", "StatusType", "CROSS_DOMAIN_REFERENCE",
     "StatusType.txt", "PIPE_NO_HEADER",
     "Files/raw/{batch_id}/StatusType.txt",
     "Files/landing/CROSS_DOMAIN_REFERENCE/SRC_STATUS_TYPE/{batch_id}",
     None, True, "STATIC_REFERENCE"),

    ("SRC_TAX_RATE", "TaxRate", "CROSS_DOMAIN_REFERENCE",
     "TaxRate.txt", "PIPE_NO_HEADER",
     "Files/raw/{batch_id}/TaxRate.txt",
     "Files/landing/CROSS_DOMAIN_REFERENCE/SRC_TAX_RATE/{batch_id}",
     None, True, "STATIC_REFERENCE"),

    ("SRC_INDUSTRY", "Industry", "CROSS_DOMAIN_REFERENCE",
     "Industry.txt", "PIPE_NO_HEADER",
     "Files/raw/{batch_id}/Industry.txt",
     "Files/landing/CROSS_DOMAIN_REFERENCE/SRC_INDUSTRY/{batch_id}",
     None, True, "STATIC_REFERENCE"),

    ("SRC_TRADE_TYPE", "TradeType", "CROSS_DOMAIN_REFERENCE",
     "TradeType.txt", "PIPE_NO_HEADER",
     "Files/raw/{batch_id}/TradeType.txt",
     "Files/landing/CROSS_DOMAIN_REFERENCE/SRC_TRADE_TYPE/{batch_id}",
     None, True, "STATIC_REFERENCE"),

    # MARKET
    ("SRC_FINWIRE", "FINWIRE", "MARKET",
     "FINWIRE*.txt", "FIXED_WIDTH",
     "Files/raw/{batch_id}/FINWIRE*.txt",
     "Files/landing/MARKET/SRC_FINWIRE/{batch_id}",
     None, True, "FULL_LOAD"),

    ("SRC_DAILY_MARKET", "DailyMarket", "MARKET",
     "DailyMarket.txt", "PIPE_NO_HEADER",
     "Files/raw/{batch_id}/DailyMarket.txt",
     "Files/landing/MARKET/SRC_DAILY_MARKET/{batch_id}",
     None, True, "INCREMENTAL_CDC"),

    # HR / BROKER
    ("SRC_HR", "HR", "HR_BROKER",
     "HR.csv", "CSV_NO_HEADER",
     "Files/raw/{batch_id}/HR.csv",
     "Files/landing/HR_BROKER/SRC_HR/{batch_id}",
     None, True, "FULL_LOAD"),

    # CUSTOMER
    ("SRC_CUSTOMER_MGMT", "CustomerMgmt", "CUSTOMER",
     "CustomerMgmt.xml", "XML",
     "Files/raw/{batch_id}/CustomerMgmt.xml",
     "Files/landing/CUSTOMER/SRC_CUSTOMER_MGMT/{batch_id}",
     None, True, "FULL_LOAD"),

    ("SRC_CUSTOMER", "Customer", "CUSTOMER",
     "Customer.txt", "PIPE_NO_HEADER",
     "Files/raw/{batch_id}/Customer.txt",
     "Files/landing/CUSTOMER/SRC_CUSTOMER/{batch_id}",
     None, True, "CDC_MERGE"),

    ("SRC_PROSPECT", "Prospect", "CUSTOMER",
     "Prospect.json", "JSON",
     "Files/raw/{batch_id}/Prospect.json",
     "Files/landing/CUSTOMER/SRC_PROSPECT/{batch_id}",
     None, True, "FULL_REFRESH"),

    ("SRC_WATCH_HISTORY", "WatchHistory", "CUSTOMER",
     "WatchHistory.txt", "PIPE_NO_HEADER",
     "Files/raw/{batch_id}/WatchHistory.txt",
     "Files/landing/CUSTOMER/SRC_WATCH_HISTORY/{batch_id}",
     None, True, "INCREMENTAL_APPEND"),

    # ACCOUNT
    ("SRC_ACCOUNT", "Account", "ACCOUNT",
     "Account.txt", "PIPE_NO_HEADER",
     "Files/raw/{batch_id}/Account.txt",
     "Files/landing/ACCOUNT/SRC_ACCOUNT/{batch_id}",
     None, True, "CDC_MERGE"),

    ("SRC_CASH_TRANSACTION", "CashTransaction", "ACCOUNT",
     "CashTransaction.txt", "PIPE_NO_HEADER",
     "Files/raw/{batch_id}/CashTransaction.txt",
     "Files/landing/ACCOUNT/SRC_CASH_TRANSACTION/{batch_id}",
     None, True, "INCREMENTAL_APPEND"),

    # TRADE
    ("SRC_TRADE", "Trade", "TRADE",
     "Trade.txt", "PIPE_NO_HEADER",
     "Files/raw/{batch_id}/Trade.txt",
     "Files/landing/TRADE/SRC_TRADE/{batch_id}",
     None, True, "CDC_MERGE"),

    ("SRC_TRADE_HISTORY", "TradeHistory", "TRADE",
     "TradeHistory.txt", "PIPE_NO_HEADER",
     "Files/raw/{batch_id}/TradeHistory.txt",
     "Files/landing/TRADE/SRC_TRADE_HISTORY/{batch_id}",
     None, True, "FULL_LOAD"),

    ("SRC_HOLDING_HISTORY", "HoldingHistory", "TRADE",
     "HoldingHistory.txt", "PIPE_NO_HEADER",
     "Files/raw/{batch_id}/HoldingHistory.txt",
     "Files/landing/TRADE/SRC_HOLDING_HISTORY/{batch_id}",
     None, True, "INCREMENTAL_APPEND")
]


# ---------------------------------------------------------
# 2. DEFINE EXPLICIT SCHEMA
# ---------------------------------------------------------

source_schema = StructType([
    StructField("source_id", StringType(), False),
    StructField("source_name", StringType(), False),
    StructField("domain", StringType(), False),
    StructField("file_pattern", StringType(), False),
    StructField("file_format_id", StringType(), False),
    StructField("source_path_pattern", StringType(), False),
    StructField("landing_path_pattern", StringType(), False),
    StructField("schema_id", StringType(), True),
    StructField("ingestion_enabled", BooleanType(), False),
    StructField("load_strategy", StringType(), False)
])


# ---------------------------------------------------------
# 3. CREATE SOURCE DATAFRAME
# ---------------------------------------------------------

source_df = (
    spark.createDataFrame(source_config_data, source_schema)
    .withColumn("created_at", current_timestamp())
    .withColumn("updated_at", current_timestamp())
)


# ---------------------------------------------------------
# 4. VALIDATE SOURCE METADATA
# ---------------------------------------------------------

assert source_df.count() == 19, \
    "Expected 19 logical source definitions"

assert source_df.select("source_id").distinct().count() == 19, \
    "Duplicate source_id detected"

assert source_df.select("file_pattern").distinct().count() == 19, \
    "Duplicate file_pattern detected"


# Validate file formats against active configuration

valid_formats = {
    row["file_format_id"]
    for row in (
        spark.table("operations.file_format_config")
        .filter(col("is_active") == True)
        .select("file_format_id")
        .collect()
    )
}

invalid_formats = source_df.filter(
    ~col("file_format_id").isin(list(valid_formats))
)

assert invalid_formats.count() == 0, \
    "Source metadata contains undefined or inactive file formats"


# Validate mandatory fields

required_columns = [
    "source_id",
    "source_name",
    "domain",
    "file_pattern",
    "file_format_id",
    "source_path_pattern",
    "landing_path_pattern",
    "load_strategy"
]

for column_name in required_columns:
    assert source_df.filter(
        col(column_name).isNull()
    ).count() == 0, f"NULL found in {column_name}"


print("Source metadata validation passed.")


# ---------------------------------------------------------
# 5. UPSERT INTO OPERATIONS.SOURCE_CONFIG
# ---------------------------------------------------------

source_df.createOrReplaceTempView("source_config_updates")

spark.sql("""
MERGE INTO operations.source_config AS target

USING source_config_updates AS source

ON target.source_id = source.source_id

WHEN MATCHED THEN UPDATE SET
    target.source_name = source.source_name,
    target.domain = source.domain,
    target.file_pattern = source.file_pattern,
    target.file_format_id = source.file_format_id,
    target.source_path_pattern = source.source_path_pattern,
    target.landing_path_pattern = source.landing_path_pattern,
    target.schema_id = source.schema_id,
    target.ingestion_enabled = source.ingestion_enabled,
    target.load_strategy = source.load_strategy,
    target.updated_at = current_timestamp()

WHEN NOT MATCHED THEN INSERT (
    source_id,
    source_name,
    domain,
    file_pattern,
    file_format_id,
    source_path_pattern,
    landing_path_pattern,
    schema_id,
    ingestion_enabled,
    load_strategy,
    created_at,
    updated_at
)
VALUES (
    source.source_id,
    source.source_name,
    source.domain,
    source.file_pattern,
    source.file_format_id,
    source.source_path_pattern,
    source.landing_path_pattern,
    source.schema_id,
    source.ingestion_enabled,
    source.load_strategy,
    source.created_at,
    source.updated_at
)
""")


print("Source configuration successfully upserted.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

source_config_df = spark.table("operations.source_config")


# Create DataFrame using the explicit schema
source_df = spark.createDataFrame(
    source_config_data,
    schema=source_schema
)

# Add audit timestamps
from pyspark.sql.functions import current_timestamp

source_df = (
    source_df
    .withColumn("created_at", current_timestamp())
    .withColumn("updated_at", current_timestamp())
)

# 1. Validate total records
assert source_df.count() == 19, "Expected 19 source records"

# 2. Validate unique source IDs
assert (
    source_df.select("source_id").distinct().count() == 19
), "Duplicate source IDs found"

# 3. Validate unique file patterns
assert (
    source_df.select("file_pattern").distinct().count() == 19
), "Duplicate file patterns found"

# 4. Validate format references
valid_formats = {
    row.file_format_id
    for row in spark.table("operations.file_format_config")
        .filter("is_active = true")
        .select("file_format_id")
        .collect()
}

invalid_formats = (
    source_df
    .filter(~col("file_format_id").isin(list(valid_formats)))
)

assert invalid_formats.count() == 0, "Invalid file format references found"

# 5. Validate required fields
required_columns = [
    "source_id",
    "source_name",
    "domain",
    "file_pattern",
    "file_format_id",
    "source_path_pattern",
    "landing_path_pattern",
    "load_strategy"
]

for column_name in required_columns:
    assert (
        source_df.filter(col(column_name).isNull()).count() == 0
    ), f"Null values found in {column_name}"

print("All source metadata validations passed!")

source_df.groupBy("domain").count().orderBy("domain").show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC select * from operations.source_config

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Match discovered RAW files with source metadata

# CELL ********************

from pyspark.sql.functions import col, expr, when, count

# 1. Read metadata tables
source_config_df = (
    spark.table("operations.source_config")
    .filter(col("ingestion_enabled") == True)
    .alias("s")
)

format_config_df = (
    spark.table("operations.file_format_config")
    .filter(col("is_active") == True)
    .alias("f")
)

# 2. Match discovered files with source definitions
source_matched_df = (
    raw_inventory_df.alias("r")
    .join(
        source_config_df,
        expr("""
            r.file_name LIKE REPLACE(s.file_pattern, '*', '%')
        """),
        "left"
    )
)

# 3. Match source definitions with file-format configuration
matched_inventory_df = (
    source_matched_df
    .join(
        format_config_df,
        col("s.file_format_id") == col("f.file_format_id"),
        "left"
    )
    .select(
        col("r.batch_id"),
        col("r.file_name"),
        col("r.file_extension"),
        col("r.raw_file_path"),
        col("r.file_size"),
        col("r.source_modified_at"),

        col("s.source_id"),
        col("s.source_name"),
        col("s.domain"),
        col("s.file_pattern"),
        col("s.file_format_id"),
        col("s.landing_path_pattern"),
        col("s.load_strategy"),
        col("s.ingestion_enabled"),

        col("f.reader_engine"),
        col("f.delimiter"),
        col("f.has_header"),
        col("f.quote_char"),
        col("f.escape_char"),
        col("f.encoding"),
        col("f.multiline"),
        col("f.compression"),
        col("f.reader_options_json"),

        when(col("s.source_id").isNull(), "UNMATCHED_SOURCE")
        .when(col("f.file_format_id").isNull(), "INVALID_FORMAT_CONFIG")
        .otherwise("MATCHED")
        .alias("match_status")
    )
)

# 4. Validate that each physical file matches at most one source
duplicate_matches_df = (
    matched_inventory_df
    .groupBy("raw_file_path")
    .agg(count("*").alias("match_count"))
    .filter(col("match_count") > 1)
)

assert duplicate_matches_df.count() == 0, \
    "A physical file matched multiple source definitions"

# 5. Display matching results
matched_inventory_df.orderBy(
    "batch_id", "file_name"
).show(50, truncate=False)

# 6. Display match summary
matched_inventory_df.groupBy(
    "match_status"
).count().show()

print("Discovered physical files:", raw_inventory_df.count())
print("Matched inventory records:", matched_inventory_df.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

required_columns = {
    "batch_id",
    "file_name",
    "raw_file_path",
    "file_size",
    "source_id",
    "match_status"
}

inventory_candidates = []

for name, value in globals().copy().items():
    if hasattr(value, "columns"):
        if required_columns.issubset(set(value.columns)):
            inventory_candidates.append(name)

print("Matching DataFrames:", inventory_candidates)

if len(inventory_candidates) != 1:
    raise ValueError(
        f"Expected exactly one matched inventory DataFrame, "
        f"but found: {inventory_candidates}"
    )

matched_inventory = globals()[inventory_candidates[0]]

matched_inventory.select(
    "batch_id",
    "file_name",
    "source_id",
    "file_size",
    "match_status"
).show(30, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Register files

# CELL ********************

from pyspark.sql.functions import (
    col, sha2, concat_ws, current_timestamp, lit
)
from delta.tables import DeltaTable

# --------------------------------------------------
# 1. Validate metadata-matched inventory
# --------------------------------------------------

inventory = matched_inventory_df.filter(
    col("match_status") == "MATCHED"
)

if inventory.count() != 17:
    raise ValueError(
        f"Expected 17 matched files, found {inventory.count()}"
    )

# --------------------------------------------------
# 2. Identify files that passed integrity validation
# --------------------------------------------------

integrity_pass = (
    spark.table("operations.integrity_check")
    .filter(col("status") == "PASS")
    .select(
        col("batch").alias("batch_id"),
        "file_name"
    )
    .distinct()
)

eligible_inventory = inventory.join(
    integrity_pass,
    on=["batch_id", "file_name"],
    how="inner"
)

eligible_count = eligible_inventory.count()

if eligible_count != inventory.count():
    raise ValueError(
        f"Integrity eligibility mismatch: "
        f"{eligible_count}/{inventory.count()} files passed."
    )

# --------------------------------------------------
# 3. Calculate SHA-256 content hashes
# --------------------------------------------------

file_paths = [
    row.raw_file_path
    for row in eligible_inventory.select("raw_file_path").collect()
]

binary_df = (
    spark.read
    .format("binaryFile")
    .load(file_paths)
    .select(
        col("path").alias("raw_file_path"),
        sha2(col("content"), 256).alias("source_file_hash")
    )
)

hashed_inventory = eligible_inventory.join(
    binary_df,
    on="raw_file_path",
    how="inner"
)

if hashed_inventory.count() != eligible_count:
    raise ValueError(
        "Could not calculate content hashes for every eligible file."
    )

# --------------------------------------------------
# 4. Prepare registry records
# --------------------------------------------------

registry_source = (
    hashed_inventory
    .withColumn(
        "file_id",
        sha2(
            concat_ws(
                "|",
                col("batch_id"),
                col("source_id"),
                col("raw_file_path")
            ),
            256
        )
    )
    .select(
        "file_id",
        "batch_id",
        "source_id",
        col("file_name"),
        col("raw_file_path").alias("file_path"),
        col("file_size").cast("long"),
        "source_file_hash"
    )
    .withColumn("discovery_status", lit("DISCOVERED"))
    .withColumn("integrity_status", lit("PASS"))
    .withColumn("processing_status", lit("PENDING"))
    .withColumn("first_discovered_at", current_timestamp())
    .withColumn("last_updated_at", current_timestamp())
    .withColumn("last_successful_run_id", lit(None).cast("string"))
    .withColumn("attempt_count", lit(0))
    .withColumn("error_detail", lit(None).cast("string"))
)

# Ensure the source contains unique file IDs.
if registry_source.count() != registry_source.select("file_id").distinct().count():
    raise ValueError("Duplicate file IDs found in registry source.")

# --------------------------------------------------
# 5. Idempotent MERGE into file_registry
# --------------------------------------------------

target = DeltaTable.forName(spark, "operations.file_registry")

(
    target.alias("t")
    .merge(
        registry_source.alias("s"),
        "t.file_id = s.file_id"
    )
    .whenMatchedUpdate(
        condition="t.source_file_hash <> s.source_file_hash",
        set={
            "source_id": "s.source_id",
            "file_name": "s.file_name",
            "file_path": "s.file_path",
            "file_size": "s.file_size",
            "source_file_hash": "s.source_file_hash",
            "integrity_status": "'PASS'",
            "processing_status": "'PENDING'",
            "last_updated_at": "current_timestamp()",
            "error_detail": "NULL"
        }
    )
    .whenNotMatchedInsertAll()
    .execute()
)

print("File registry initialization completed.")
print(f"Eligible files registered: {eligible_count}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("""
    SELECT
        batch_id,
        discovery_status,
        integrity_status,
        processing_status,
        COUNT(*) AS file_count,
        COUNT(DISTINCT source_file_hash) AS unique_hashes
    FROM operations.file_registry
    GROUP BY
        batch_id,
        discovery_status,
        integrity_status,
        processing_status
""").show(truncate=False)

spark.sql("""
    SELECT
        COUNT(*) AS total_files,
        COUNT(DISTINCT file_id) AS unique_file_ids,
        SUM(CASE WHEN source_file_hash IS NULL THEN 1 ELSE 0 END)
            AS missing_hashes,
        SUM(CASE WHEN processing_status = 'PENDING' THEN 1 ELSE 0 END)
            AS pending_files
    FROM operations.file_registry
""").show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Initialize batch control

# CELL ********************

spark.table("operations.batch_control") \
    .orderBy("batch_id") \
    .show(100, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Build the Batch1 control record

# CELL ********************

# Confirm the manifest file location
mssparkutils.fs.ls("Files/raw/")

# Confirm batch-level integrity
spark.sql("""
    SELECT *
    FROM operations.integrity_check_batch
    ORDER BY batch
""").show(100, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Populate batch_control

# CELL ********************

from delta.tables import DeltaTable

batch_control_updates = spark.sql("""
    SELECT
        i.batch AS batch_id,
        CONCAT(i.raw_folder, '/', i.batch) AS raw_path,
        CONCAT(
            i.raw_folder,
            '/',
            i.batch,
            '_checksum_fast.sha256'
        ) AS manifest_path,
        'DISCOVERED' AS discovery_status,
        i.status AS integrity_status,
        'PENDING' AS processing_status
    FROM operations.integrity_check_batch i
    WHERE i.status = 'PASS'
""")

batch_control_updates.createOrReplaceTempView("batch_control_updates")

delta_batch_control = DeltaTable.forName(
    spark,
    "operations.batch_control"
)

delta_batch_control.alias("target").merge(
    batch_control_updates.alias("source"),
    "target.batch_id = source.batch_id"
).whenMatchedUpdate(
    set={
        "raw_path": "source.raw_path",
        "manifest_path": "source.manifest_path",
        "discovery_status": "source.discovery_status",
        "integrity_status": "source.integrity_status",
        "last_updated_at": "current_timestamp()"
    }
).whenNotMatchedInsert(
    values={
        "batch_id": "source.batch_id",
        "raw_path": "source.raw_path",
        "manifest_path": "source.manifest_path",
        "discovery_status": "source.discovery_status",
        "integrity_status": "source.integrity_status",
        "processing_status": "source.processing_status",
        "first_discovered_at": "current_timestamp()",
        "last_updated_at": "current_timestamp()",
        "last_successful_run_id": "NULL",
        "error_detail": "NULL"
    }
).execute()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.table("operations.batch_control") \
    .orderBy("batch_id") \
    .show(100, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Define file ingestion eligibility

# CELL ********************

from pyspark.sql import functions as F

# Select files that passed metadata matching
matched_files = (
    matched_inventory_df
    .filter(
        (F.col("match_status") == "MATCHED") &
        (F.col("ingestion_enabled") == True)
    )
)

# Join with the persistent file registry
eligible_files_df = (
    matched_files.alias("m")
    .join(
        spark.table("operations.file_registry").alias("r"),
        (
            (F.col("m.batch_id") == F.col("r.batch_id")) &
            (F.col("m.source_id") == F.col("r.source_id")) &
            (F.col("m.raw_file_path") == F.col("r.file_path"))
        ),
        "inner"
    )
    .filter(
        (F.col("r.integrity_status") == "PASS") &
        (F.col("r.processing_status").isin("PENDING", "FAILED"))
    )
    .select(
        F.col("r.file_id"),
        F.col("m.batch_id"),
        F.col("m.source_id"),
        F.col("m.source_name"),
        F.col("m.domain"),
        F.col("m.file_name"),
        F.col("m.raw_file_path"),
        F.col("m.file_format_id"),
        F.col("m.reader_engine"),
        F.col("m.delimiter"),
        F.col("m.has_header"),
        F.col("m.multiline"),
        F.col("r.source_file_hash"),
        F.col("r.processing_status")
    )
)

# Validate uniqueness before ingestion
duplicate_files = (
    eligible_files_df
    .groupBy("file_id")
    .count()
    .filter(F.col("count") > 1)
)

print("Eligible files:", eligible_files_df.count())
print("Duplicate file IDs:", duplicate_files.count())

eligible_files_df.orderBy(
    "batch_id", "source_id", "file_name"
).show(100, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Group files by reader type

# CELL ********************

eligible_files_df.groupBy(
    "file_format_id",
    "reader_engine",
    "delimiter",
    "has_header"
).agg(
    F.count("*").alias("file_count"),
    F.collect_list("file_name").alias("files")
).orderBy(
    "reader_engine",
    "file_format_id"
).show(100, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

def read_delimited_file(file_row):

    reader_options = {
        "header": str(file_row["has_header"]).lower(),
        "delimiter": file_row["delimiter"],
        "inferSchema": "false",
        "encoding": "UTF-8",
        "mode": "PERMISSIVE"
    }

    df = (
        spark.read
        .format("csv")
        .options(**reader_options)
        .load(file_row["raw_file_path"])
    )

    # Add technical lineage
    df = (
        df
        .withColumn("_source_id", F.lit(file_row["source_id"]))
        .withColumn("_batch_id", F.lit(file_row["batch_id"]))
        .withColumn("_source_file_name", F.lit(file_row["file_name"]))
        .withColumn("_file_id", F.lit(file_row["file_id"]))
        .withColumn("_source_file_hash", F.lit(file_row["source_file_hash"]))
        .withColumn("_ingestion_timestamp", F.current_timestamp())
    )

    return df


# Select standard delimited files
delimited_files = (
    eligible_files_df
    .filter(F.col("reader_engine") == "spark_csv")
    .orderBy("file_name")
    .collect()
)

print("Files selected:", len(delimited_files))

# Test the reader using the first file only
test_file = delimited_files[0]

test_df = read_delimited_file(test_file)

print("Testing file:", test_file["file_name"])
print("Columns:", test_df.columns)
print("Rows:", test_df.count())

test_df.show(5, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

validation_results = []

metadata_columns = {
    "_source_id",
    "_batch_id",
    "_source_file_name",
    "_file_id",
    "_source_file_hash",
    "_ingestion_timestamp"
}

for file_row in delimited_files:
    try:
        df = read_delimited_file(file_row)

        source_columns = [
            c for c in df.columns
            if c not in metadata_columns
        ]

        validation_results.append((
            file_row["file_name"],
            df.count(),
            len(source_columns),
            "PASS",
            None
        ))

    except Exception as e:
        validation_results.append((
            file_row["file_name"],
            None,
            None,
            "FAILED",
            str(e)[:500]
        ))

validation_df = spark.createDataFrame(
    validation_results,
    schema=validation_schema
)

validation_df.orderBy("file_name").show(50, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Validate JSON

# CELL ********************

print("Top-level columns:", json_df.columns)

json_df.select(
    F.size("prospects").alias("prospect_count")
).show(truncate=False)

json_df.select(
    F.explode("prospects").alias("prospect")
).select("prospect.*").printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Test JSON explosion

# CELL ********************

prospect_df = (
    json_df
    .select(F.explode("prospects").alias("prospect"))
    .select("prospect.*")
)

print("Prospect records:", prospect_df.count())
print("Columns:", len(prospect_df.columns))

prospect_df.show(5, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Add ingestion metadata and validate JSON Landing output

# CELL ********************

prospect_landing_df = (
    prospect_df
    .withColumn("_source_id", F.lit(json_file["source_id"]))
    .withColumn("_batch_id", F.lit(json_file["batch_id"]))
    .withColumn("_source_file_name", F.lit(json_file["file_name"]))
    .withColumn("_file_id", F.lit(json_file["file_id"]))
    .withColumn("_source_file_hash", F.lit(json_file["source_file_hash"]))
    .withColumn("_ingestion_timestamp", F.current_timestamp())
)

print("Landing rows:", prospect_landing_df.count())
print("Total columns:", len(prospect_landing_df.columns))

prospect_landing_df.printSchema()

prospect_landing_df.show(3, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# BatchDate.txt

# CELL ********************

text_file = (
    eligible_files_df
    .filter(F.col("reader_engine") == "spark_text")
    .first()
)

print("Testing file:", text_file["file_name"])

batch_date_df = spark.read.text(
    text_file["raw_file_path"]
)

print("Rows:", batch_date_df.count())

batch_date_df.show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Add lineage metadata

# CELL ********************

batch_date_landing_df = (
    batch_date_df
    .withColumn("_source_id", F.lit(text_file["source_id"]))
    .withColumn("_batch_id", F.lit(text_file["batch_id"]))
    .withColumn("_source_file_name", F.lit(text_file["file_name"]))
    .withColumn("_file_id", F.lit(text_file["file_id"]))
    .withColumn("_source_file_hash", F.lit(text_file["source_file_hash"]))
    .withColumn("_ingestion_timestamp", F.current_timestamp())
)

print("Rows:", batch_date_landing_df.count())
print("Columns:", len(batch_date_landing_df.columns))

batch_date_landing_df.show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# FINWIRE

# CELL ********************

from pyspark.sql import functions as F

finwire_profile_df = (
    spark.read.text(finwire_file["raw_file_path"])
    .withColumn(
        "record_type",
        F.substring("value", 15, 3)
    )
    .withColumn(
        "record_length",
        F.length("value")
    )
)

# Record type and length distribution
finwire_profile_df.groupBy(
    "record_type",
    "record_length"
).count().orderBy(
    "record_type"
).show(100, truncate=False)

# Three representative records per type
for record_type in ["CMP", "SEC", "FIN"]:
    print(f"\n--- {record_type} SAMPLE RECORDS ---")

    (
        finwire_profile_df
        .filter(F.col("record_type") == record_type)
        .select("record_type", "record_length", "value")
        .show(3, truncate=False)
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

finwire_file = (
    eligible_files_df
    .filter(F.col("reader_engine") == "custom_fixed_width")
    .first()
)

print("Testing file:", finwire_file["file_name"])

finwire_raw_df = spark.read.text(
    finwire_file["raw_file_path"]
)

finwire_raw_df.select(
    F.substring("value", 1, 3).alias("record_type"),
    F.length("value").alias("record_length"),
    "value"
).orderBy("record_type").show(
    6,
    truncate=False
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Inspect FINWIRE character positions

# CELL ********************

from pyspark.sql import functions as F

def inspect_fixed_width_record(record, record_type):
    print(f"\n{'=' * 70}")
    print(f"RECORD TYPE: {record_type}")
    print(f"TOTAL LENGTH: {len(record)}")
    print(f"{'=' * 70}")

    for start in range(0, len(record), 10):
        segment = record[start:start + 10]
        print(
            f"Positions {start + 1:03d}-{start + len(segment):03d} "
            f"| {segment!r}"
        )


for record_type in ["CMP", "SEC", "FIN"]:

    sample = (
        finwire_profile_df
        .filter(F.col("record_type") == record_type)
        .select("value")
        .first()["value"]
    )

    inspect_fixed_width_record(sample, record_type)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Create FINWIRE Landing DataFrame

# CELL ********************

finwire_landing_df = (
    spark.read
    .text(finwire_file["raw_file_path"])
    .withColumnRenamed("value", "raw_record")
    .withColumn("_source_id", F.lit(finwire_file["source_id"]))
    .withColumn("_batch_id", F.lit(finwire_file["batch_id"]))
    .withColumn("_source_file_name", F.lit(finwire_file["file_name"]))
    .withColumn("_file_id", F.lit(finwire_file["file_id"]))
    .withColumn("_source_file_hash", F.lit(finwire_file["source_file_hash"]))
    .withColumn("_ingestion_timestamp", F.current_timestamp())
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

print("Rows:", finwire_landing_df.count())
print("Columns:", len(finwire_landing_df.columns))

finwire_landing_df.printSchema()

finwire_landing_df.groupBy(
    F.substring("raw_record", 15, 3).alias("record_type"),
    F.length("raw_record").alias("record_length")
).count().orderBy("record_type").show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Inspect CustomerMgmt.xml

# CELL ********************

# Check how the XML document is physically stored
print("Total text lines:", xml_raw_df.count())

xml_raw_df.select(
    F.length("value").alias("line_length")
).orderBy(
    F.desc("line_length")
).show(10, truncate=False)

# Display only the beginning of the document
xml_raw_df.select(
    F.substring("value", 1, 2000).alias("xml_preview")
).show(5, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

print("Spark version:", spark.version)

try:
    xml_test_df = (
        spark.read
        .format("xml")
        .option("rowTag", "Action")
        .option("ignoreNamespace", "true")
        .option("inferSchema", "false")
        .load(xml_file["raw_file_path"])
    )

    print("XML reader: AVAILABLE")
    print("Columns:", xml_test_df.columns)
    print("Action records:", xml_test_df.count())

    xml_test_df.printSchema()

except Exception as e:
    print("XML reader: NOT AVAILABLE")
    print("Error:", str(e)[:1500])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Validate XML records before creating Landing data

# CELL ********************

# Record-level validation
xml_validation_df = xml_test_df.agg(
    F.count("*").alias("total_actions"),
    F.sum(
        F.when(F.col("Customer").isNull(), 1).otherwise(0)
    ).alias("missing_customer"),
    F.sum(
        F.when(F.col("Customer._C_ID").isNull(), 1).otherwise(0)
    ).alias("missing_customer_id"),
    F.sum(
        F.when(F.col("_ActionType").isNull(), 1).otherwise(0)
    ).alias("missing_action_type")
)

xml_validation_df.show(truncate=False)

# Understand event types
xml_test_df.groupBy("_ActionType").count().show(
    truncate=False
)

# Inspect representative records
xml_test_df.select(
    "_ActionTS",
    "_ActionType",
    "Customer._C_ID",
    "Customer._C_TIER",
    "Customer.Name.C_F_NAME",
    "Customer.Name.C_L_NAME",
    "Customer.Account._CA_ID"
).show(5, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Create CustomerMgmt Landing DataFrame

# CELL ********************

customer_mgmt_landing_df = (
    xml_test_df
    .withColumn(
        "_source_id",
        F.lit(xml_file["source_id"])
    )
    .withColumn(
        "_batch_id",
        F.lit(xml_file["batch_id"])
    )
    .withColumn(
        "_source_file_name",
        F.lit(xml_file["file_name"])
    )
    .withColumn(
        "_file_id",
        F.lit(xml_file["file_id"])
    )
    .withColumn(
        "_source_file_hash",
        F.lit(xml_file["source_file_hash"])
    )
    .withColumn(
        "_ingestion_timestamp",
        F.current_timestamp()
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Validate

# CELL ********************

print("Rows:", customer_mgmt_landing_df.count())
print("Columns:", len(customer_mgmt_landing_df.columns))

customer_mgmt_landing_df.printSchema()

customer_mgmt_landing_df.select(
    "_ActionTS",
    "_ActionType",
    "Customer._C_ID",
    "Customer._C_TIER",
    "Customer.Name.C_F_NAME",
    "Customer.Name.C_L_NAME",
    "Customer.Account._CA_ID",
    "_batch_id",
    "_source_file_name"
).show(5, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Inspect the actual Landing destination paths

# CELL ********************

(
    spark.table("operations.source_config")
    .select(
        "source_id",
        "source_name",
        "domain",
        "landing_path_pattern",
        "load_strategy",
        "ingestion_enabled"
    )
    .orderBy("domain", "source_id")
    .show(100, truncate=False)
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Check source/batch uniqueness

# CELL ********************

source_batch_check_df = (
    eligible_files_df
    .groupBy("source_id", "batch_id")
    .agg(
        F.count("*").alias("physical_file_count"),
        F.collect_list("file_name").alias("file_names")
    )
)

source_batch_check_df.orderBy(
    "source_id", "batch_id"
).show(100, truncate=False)

duplicate_source_batches_df = source_batch_check_df.filter(
    F.col("physical_file_count") > 1
)

print(
    "Source-batch combinations:",
    source_batch_check_df.count()
)

print(
    "Duplicate source-batch combinations:",
    duplicate_source_batches_df.count()
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Build the metadata-driven Landing writer

# MARKDOWN ********************

# Resolve and inspect the actual target paths

# CELL ********************

landing_targets_df = (
    eligible_files_df
    .join(
        spark.table("operations.source_config").select(
            "source_id",
            "landing_path_pattern"
        ),
        on="source_id",
        how="inner"
    )
    .withColumn(
        "landing_path",
        F.regexp_replace(
            "landing_path_pattern",
            r"\{batch_id\}",
            F.col("batch_id")
        )
    )
    .select(
        "source_id",
        "file_name",
        "batch_id",
        "reader_engine",
        "landing_path"
    )
    .orderBy("source_id")
)

landing_targets_df.show(100, truncate=False)

print("Landing targets:", landing_targets_df.count())
print(
    "Missing paths:",
    landing_targets_df.filter(
        F.col("landing_path").isNull()
    ).count()
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Reader_engine:
# Rather than maintaining separate ingestion code for 17 files, we'll create one reader function that selects the appropriate parser using reader_engine.


# MARKDOWN ********************

# Create the common reader function

# CELL ********************

from pyspark.sql import functions as F


LINEAGE_COLUMNS = [
    "_source_id",
    "_batch_id",
    "_source_file_name",
    "_file_id",
    "_source_file_hash",
    "_ingestion_timestamp"
]


def add_landing_lineage(df, file_row):
    return (
        df
        .withColumn("_source_id", F.lit(file_row["source_id"]))
        .withColumn("_batch_id", F.lit(file_row["batch_id"]))
        .withColumn("_source_file_name", F.lit(file_row["file_name"]))
        .withColumn("_file_id", F.lit(file_row["file_id"]))
        .withColumn("_source_file_hash", F.lit(file_row["source_file_hash"]))
        .withColumn("_ingestion_timestamp", F.current_timestamp())
    )


def read_file_for_landing(file_row):

    reader_engine = file_row["reader_engine"]
    raw_path = file_row["raw_file_path"]

    # 1. Standard CSV / pipe-delimited files
    if reader_engine == "spark_csv":

        reader_options = {
            "header": str(file_row["has_header"]).lower(),
            "delimiter": file_row["delimiter"],
            "inferSchema": "false",
            "encoding": "UTF-8",
            "mode": "PERMISSIVE"
        }

        df = (
            spark.read
            .format("csv")
            .options(**reader_options)
            .load(raw_path)
        )

    # 2. JSON - one row per prospect
    elif reader_engine == "spark_json":

        json_df = (
            spark.read
            .option("multiline", "true")
            .option("inferSchema", "false")
            .json(raw_path)
        )

        df = (
            json_df
            .select(F.explode("prospects").alias("prospect"))
            .select("prospect.*")
        )

    # 3. Single-line text files
    elif reader_engine == "spark_text":

        df = spark.read.text(raw_path)

    # 4. FINWIRE - preserve raw fixed-width records
    elif reader_engine == "custom_fixed_width":

        df = (
            spark.read.text(raw_path)
            .withColumnRenamed("value", "raw_record")
        )

    # 5. Customer management XML
    elif reader_engine == "custom_xml":

        df = (
            spark.read
            .format("xml")
            .option("rowTag", "Action")
            .option("ignoreNamespace", "true")
            .option("inferSchema", "false")
            .load(raw_path)
        )

    else:
        raise ValueError(
            f"Unsupported reader_engine: {reader_engine}"
        )

    return add_landing_lineage(df, file_row)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Test the dispatcher all eligible files

# CELL ********************

from pyspark.sql.types import (
    StructType, StructField,
    StringType, LongType, IntegerType
)

reader_validation_schema = StructType([
    StructField("source_id", StringType(), True),
    StructField("file_name", StringType(), True),
    StructField("reader_engine", StringType(), True),
    StructField("row_count", LongType(), True),
    StructField("column_count", IntegerType(), True),
    StructField("validation_status", StringType(), True),
    StructField("error_detail", StringType(), True)
])

reader_validation_results = []

for file_row in eligible_files_df.orderBy("source_id").collect():

    file_info = file_row.asDict()

    try:
        landing_df = read_file_for_landing(file_info)

        row_count = landing_df.count()
        column_count = len(landing_df.columns)

        reader_validation_results.append((
            file_info["source_id"],
            file_info["file_name"],
            file_info["reader_engine"],
            row_count,
            column_count,
            "PASS",
            None
        ))

        print(
            f"PASS | {file_info['file_name']} | "
            f"Rows: {row_count} | Columns: {column_count}"
        )

    except Exception as e:

        reader_validation_results.append((
            file_info["source_id"],
            file_info["file_name"],
            file_info["reader_engine"],
            None,
            None,
            "FAILED",
            str(e)[:2000]
        ))

        print(
            f"FAILED | {file_info['file_name']} | {str(e)[:500]}"
        )


reader_validation_df = spark.createDataFrame(
    reader_validation_results,
    schema=reader_validation_schema
)

reader_validation_df.orderBy("source_id").show(
    100,
    truncate=False
)

print("Total files:", reader_validation_df.count())

print(
    "Passed:",
    reader_validation_df.filter(
        F.col("validation_status") == "PASS"
    ).count()
)

print(
    "Failed:",
    reader_validation_df.filter(
        F.col("validation_status") == "FAILED"
    ).count()
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Prepare the write configuration

# CELL ********************

landing_root = "Files/landing/"

print("Landing root:", landing_root)

try:
    existing_items = mssparkutils.fs.ls(landing_root)

    print("Landing folder already exists.")
    for item in existing_items:
        print(item.name)

except Exception as e:
    print("Landing folder does not exist yet.")
    print("Details:", str(e)[:500])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# proccess BATCH_DATE.txt first

# CELL ********************

batch_date_row = (
    eligible_files_df
    .filter(F.col("source_id") == "SRC_BATCH_DATE")
    .first()
    .asDict()
)

batch_date_landing_df = read_file_for_landing(batch_date_row)

batch_date_target = (
    landing_targets_df
    .filter(F.col("source_id") == "SRC_BATCH_DATE")
    .first()["landing_path"]
)

batch_date_target_path = f"{batch_date_target}"

print("Target:", batch_date_target_path)
print("Source rows:", batch_date_landing_df.count())

(
    batch_date_landing_df.write
    .mode("overwrite")
    .format("parquet")
    .save(batch_date_target_path)
)

print("Parquet write completed.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

batch_date_readback_df = spark.read.parquet(batch_date_target_path)

source_count = batch_date_landing_df.count()
landing_count = batch_date_readback_df.count()

print("Source row count:", source_count)
print("Landing row count:", landing_count)
print("Row count matches:", source_count == landing_count)

print("\nLanding schema:")
batch_date_readback_df.printSchema()

print("\nPersisted records:")
batch_date_readback_df.show(truncate=False)

print("\nLineage validation:")
batch_date_readback_df.select(
    F.count("*").alias("total_rows"),
    F.count("_file_id").alias("file_id_present"),
    F.count("_source_file_hash").alias("hash_present"),
    F.count("_ingestion_timestamp").alias("timestamp_present")
).show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

batch_date_readback_df.select(
    F.count("*").alias("total_rows"),
    F.sum(
        F.when(F.col("_source_id").isNull(), 1).otherwise(0)
    ).alias("null_source_id"),
    F.sum(
        F.when(F.col("_batch_id").isNull(), 1).otherwise(0)
    ).alias("null_batch_id"),
    F.sum(
        F.when(F.col("_file_id").isNull(), 1).otherwise(0)
    ).alias("null_file_id"),
    F.sum(
        F.when(F.col("_source_file_hash").isNull(), 1).otherwise(0)
    ).alias("null_file_hash"),
    F.sum(
        F.when(F.col("_ingestion_timestamp").isNull(), 1).otherwise(0)
    ).alias("null_ingestion_timestamp")
).show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from delta.tables import DeltaTable
from pyspark.sql import functions as F

file_id = batch_date_row["file_id"]

registry = DeltaTable.forName(
    spark,
    "operations.file_registry"
)

(
    registry.update(
        condition=F.col("file_id") == F.lit(file_id),
        set={
            "processing_status": F.lit("SUCCESS"),
            "attempt_count": F.col("attempt_count") + 1,
            "last_updated_at": F.current_timestamp(),
            "error_detail": F.lit(None).cast("string")
        }
    )
)

print("Registry updated.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.table("operations.file_registry") \
    .filter(F.col("file_id") == file_id) \
    .select(
        "batch_id",
        "file_name",
        "processing_status",
        "integrity_status",
        "attempt_count",
        "error_detail"
    ) \
    .show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

registry_status_df = (
    spark.table("operations.file_registry")
    .filter(F.col("batch_id") == "Batch1")
    .groupBy("processing_status")
    .count()
    .orderBy("processing_status")
)

registry_status_df.show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Build the remaining-file processing list

# CELL ********************

registry_current_df = (
    spark.table("operations.file_registry")
    .select(
        "file_id",
        F.col("processing_status").alias("registry_status")
    )
)

pending_files_df = (
    eligible_files_df.alias("e")
    .join(
        registry_current_df.alias("r"),
        on="file_id",
        how="inner"
    )
    .filter(
        F.col("r.registry_status").isin("PENDING", "FAILED")
    )
    .select("e.*")
)

print("Files to process:", pending_files_df.count())

pending_files_df.select(
    "batch_id",
    "file_name",
    "source_id",
    "reader_engine",
    "processing_status"
).orderBy("file_name").show(30, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Create a pipeline execution record

# CELL ********************

import uuid

run_id = str(uuid.uuid4())

spark.sql(f"""
    INSERT INTO operations.pipeline_run
    VALUES (
        '{run_id}',
        'RAW_TO_LANDING',
        'NB_02_Raw_To_Landing',
        'Batch1',
        'BATCH',
        'RUNNING',
        current_timestamp(),
        NULL,
        16,
        0,
        0,
        NULL
    )
""")

print("Pipeline run created:", run_id)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Verify:

# CELL ********************

spark.table("operations.pipeline_run") \
    .filter(F.col("run_id") == run_id) \
    .show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Process and persist the remaining files
# Our processing loop will follow this sequence for each file:
# 1. Read using read_file_for_landing().
# 2. Write Parquet to its metadata-defined Landing path.
# 3. Read the Parquet output back.
# 4. Validate row count and required lineage fields.
# 5. Update file_registry to SUCCESS only after validation.
# 6. If any step fails, mark that file FAILED and continue with the next file.

# CELL ********************

from delta.tables import DeltaTable
from pyspark.sql import functions as F

# 1. Attach metadata-defined Landing destinations
files_to_process_df = (
    pending_files_df.alias("p")
    .join(
        landing_targets_df.select(
            "source_id",
            "batch_id",
            "file_name",
            "landing_path"
        ).alias("t"),
        on=["source_id", "batch_id", "file_name"],
        how="inner"
    )
)

files_to_process = files_to_process_df.collect()

if len(files_to_process) == 0:
    print("No pending or failed files found.")
    print("All eligible files are already processed.")

else:
    print("Files ready for processing:", len(files_to_process))

registry = DeltaTable.forName(
    spark,
    "operations.file_registry"
)

results = []

# 2. Process each file independently
for row in files_to_process:

    file_row = row.asDict()
    file_id = file_row["file_id"]
    file_name = file_row["file_name"]

    target_path = (
        f"{file_row['landing_path']}"
    )

    try:
        print(f"\nProcessing: {file_name}")

        # Read source using the appropriate reader
        source_df = read_file_for_landing(file_row)

        source_count = source_df.count()

        if source_count == 0:
            raise ValueError("Source file contains zero records.")

        # Write Parquet to Landing
        (
            source_df.write
            .mode("overwrite")
            .format("parquet")
            .save(target_path)
        )

        # Read persisted Parquet
        landing_df = spark.read.parquet(target_path)

        landing_count = landing_df.count()

        # Validate lineage columns
        required_lineage = [
            "_source_id",
            "_batch_id",
            "_source_file_name",
            "_file_id",
            "_source_file_hash",
            "_ingestion_timestamp"
        ]

        missing_columns = [
            c for c in required_lineage
            if c not in landing_df.columns
        ]

        if missing_columns:
            raise ValueError(
                f"Missing lineage columns: {missing_columns}"
            )

        null_checks = landing_df.agg(
            *[
                F.sum(
                    F.when(F.col(c).isNull(), 1).otherwise(0)
                ).alias(c)
                for c in required_lineage
            ]
        ).first().asDict()

        null_columns = [
            c for c, count in null_checks.items()
            if count is None or count > 0
        ]

        if source_count != landing_count:
            raise ValueError(
                f"Row count mismatch: source={source_count}, "
                f"landing={landing_count}"
            )

        if null_columns:
            raise ValueError(
                f"Null lineage values: {null_columns}"
            )

        # 3. Mark successful only after persisted validation
        registry.update(
            condition=F.col("file_id") == F.lit(file_id),
            set={
                "processing_status": F.lit("SUCCESS"),
                "attempt_count": F.col("attempt_count") + 1,
                "last_updated_at": F.current_timestamp(),
                "last_successful_run_id": F.lit(run_id),
                "error_detail": F.lit(None).cast("string")
            }
        )

        results.append({
            "file_name": file_name,
            "status": "SUCCESS",
            "source_rows": source_count,
            "landing_rows": landing_count,
            "error": None
        })

        print(
            f"PASS | {file_name} | "
            f"Rows: {landing_count}"
        )

    except Exception as exc:

        error_message = str(exc)[:4000]

        # 4. Record failure and continue with next file
        registry.update(
            condition=F.col("file_id") == F.lit(file_id),
            set={
                "processing_status": F.lit("FAILED"),
                "attempt_count": F.col("attempt_count") + 1,
                "last_updated_at": F.current_timestamp(),
                "error_detail": F.lit(error_message)
            }
        )

        results.append({
            "file_name": file_name,
            "status": "FAILED",
            "source_rows": None,
            "landing_rows": None,
            "error": error_message
        })

        print(f"FAIL | {file_name} | {error_message}")

# 5. Display execution results
success_count = sum(
    1 for r in results if r["status"] == "SUCCESS"
)

failed_count = sum(
    1 for r in results if r["status"] == "FAILED"
)

print("\n" + "=" * 60)
print("RAW TO LANDING EXECUTION SUMMARY")
print("=" * 60)
print("Run ID:", run_id)
print("Files attempted:", len(results))
print("Successful:", success_count)
print("Failed:", failed_count)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Reconcile file_registry

# CELL ********************

spark.table("operations.file_registry") \
    .filter(F.col("batch_id") == "Batch1") \
    .groupBy("processing_status", "integrity_status") \
    .count() \
    .orderBy("processing_status") \
    .show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.table("operations.file_registry") \
    .filter(
        (F.col("batch_id") == "Batch1") &
        (F.col("last_successful_run_id") == run_id)
    ) \
    .select(
        "file_name",
        "processing_status",
        "last_successful_run_id"
    ) \
    .orderBy("file_name") \
    .show(30, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Reconcile and finalize the run

# CELL ********************

from delta.tables import DeltaTable
from pyspark.sql import functions as F

# Current Batch1 registry state
batch_registry = (
    spark.table("operations.file_registry")
    .filter(F.col("batch_id") == "Batch1")
)

total_files = batch_registry.count()

successful_files = (
    batch_registry
    .filter(F.col("processing_status") == "SUCCESS")
    .count()
)

failed_files = (
    batch_registry
    .filter(F.col("processing_status") == "FAILED")
    .count()
)

current_run_files = (
    batch_registry
    .filter(
        F.col("last_successful_run_id") == run_id
    )
    .count()
)

print("Total registered files:", total_files)
print("Successful files:", successful_files)
print("Failed files:", failed_files)
print("Files successful in current run:", current_run_files)

# Finalize only when reconciliation passes
if (
    total_files == 17
    and successful_files == 17
    and failed_files == 0
    and current_run_files == 16
):

    pipeline_run = DeltaTable.forName(
        spark,
        "operations.pipeline_run"
    )

    pipeline_run.update(
        condition=F.col("run_id") == F.lit(run_id),
        set={
            "run_status": F.lit("SUCCESS"),
            "end_time": F.current_timestamp(),
            "files_processed": F.lit(current_run_files),
            "files_failed": F.lit(failed_files),
            "error_detail": F.lit(None).cast("string")
        }
    )

    print("\nPipeline run finalized successfully.")

else:
    raise ValueError(
        "Registry reconciliation failed. "
        "Pipeline run was not marked SUCCESS."
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.table("operations.pipeline_run") \
    .filter(F.col("run_id") == run_id) \
    .show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
