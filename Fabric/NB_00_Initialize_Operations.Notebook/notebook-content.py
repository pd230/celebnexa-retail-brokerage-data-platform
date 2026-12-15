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

# MARKDOWN ********************

# ## **NB_00_Initialize_Operations**
# 
# #### **Objective**
# Build a metadata-driven ingestion process to move source data
# from the RAW layer into the LANDING layer.
# 
# #### **Responsibilities**
# 1. Discover incoming batches and source files.
# 2. Identify source domains and file formats.
# 3. Validate file eligibility.
# 4. Read source files using metadata-driven configurations.
# 5. Convert eligible files into Parquet.
# 6. Maintain file-level ingestion history.
# 7. Support retries and idempotent processing.
# 
# #### **Input**
# Files/raw
# 
# #### **Output**
# Files/landing
# 
# 


# CELL ********************

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    TimestampType,
    IntegerType,
    BooleanType
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# #### **Discover Batch files**
# Add a PySpark code cell and execute it:

# CELL ********************

# ============================================================
# 1. FRAMEWORK CONFIGURATION
# ============================================================

RAW_PATH = "Files/raw"
LANDING_PATH = "Files/landing"

MANIFEST_SUFFIX = "_checksum_fast.sha256"

PROJECT_NAME = "CelebNexa"
NOTEBOOK_NAME = "NB_01_Raw_To_Landing"

print(f"Project: {PROJECT_NAME}")
print(f"Notebook: {NOTEBOOK_NAME}")
print(f"Raw source: {RAW_PATH}")
print(f"Landing destination: {LANDING_PATH}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 2. DYNAMIC BATCH DISCOVERY
# ============================================================

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType
)

raw_items = notebookutils.fs.ls(RAW_PATH)

# Discover batch folders
batch_folders = {
    item.name.rstrip("/"): item.path
    for item in raw_items
    if item.isDir
}

# Discover manifest files
manifest_files = {
    item.name[:-len(MANIFEST_SUFFIX)]: item.path
    for item in raw_items
    if (
        not item.isDir
        and item.name.endswith(MANIFEST_SUFFIX)
    )
}

# Combine folders and manifests.
# This also identifies incomplete arrivals.
all_batch_ids = sorted(
    set(batch_folders) | set(manifest_files)
)

batch_inventory = []

for batch_id in all_batch_ids:

    raw_batch_path = batch_folders.get(batch_id)
    manifest_path = manifest_files.get(batch_id)

    if raw_batch_path and manifest_path:
        discovery_status = "READY_FOR_INTEGRITY_CHECK"

    elif raw_batch_path:
        discovery_status = "WAITING_FOR_MANIFEST"

    else:
        discovery_status = "WAITING_FOR_BATCH_FOLDER"

    batch_inventory.append({
        "batch_id": batch_id,
        "raw_path": raw_batch_path,
        "manifest_path": manifest_path,
        "discovery_status": discovery_status
    })

# Explicit schema
inventory_schema = StructType([
    StructField("batch_id", StringType(), False),
    StructField("raw_path", StringType(), True),
    StructField("manifest_path", StringType(), True),
    StructField("discovery_status", StringType(), False)
])

if batch_inventory:

    batch_inventory_df = spark.createDataFrame(
        batch_inventory,
        schema=inventory_schema
    )

    display(batch_inventory_df.orderBy("batch_id"))

else:
    print("No batches discovered.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 4. CREATE BATCH CONTROL TABLE
# ============================================================

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    TimestampType
)

batch_control_schema = StructType([
    StructField("batch_id", StringType(), False),
    StructField("raw_path", StringType(), False),
    StructField("manifest_path", StringType(), True),
    StructField("discovery_status", StringType(), False),
    StructField("integrity_status", StringType(), False),
    StructField("processing_status", StringType(), False),
    StructField("first_discovered_at", TimestampType(), False),
    StructField("last_updated_at", TimestampType(), False),
    StructField("last_successful_run_id", StringType(), True),
    StructField("error_detail", StringType(), True)
])

empty_batch_control_df = spark.createDataFrame(
    [],
    schema=batch_control_schema
)

empty_batch_control_df.write \
    .format("delta") \
    .mode("errorifexists") \
    .saveAsTable("operations.batch_control")

print("operations.batch_control created successfully")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 5. CREATE PIPELINE RUN TABLE
# ============================================================

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    TimestampType,
    IntegerType
)

pipeline_run_schema = StructType([
    StructField("run_id", StringType(), False),
    StructField("pipeline_name", StringType(), False),
    StructField("notebook_name", StringType(), False),
    StructField("batch_id", StringType(), True),
    StructField("execution_mode", StringType(), False),
    StructField("run_status", StringType(), False),
    StructField("start_time", TimestampType(), False),
    StructField("end_time", TimestampType(), True),
    StructField("files_discovered", IntegerType(), False),
    StructField("files_processed", IntegerType(), False),
    StructField("files_failed", IntegerType(), False),
    StructField("error_detail", StringType(), True)
])

empty_pipeline_run_df = spark.createDataFrame(
    [],
    schema=pipeline_run_schema
)

empty_pipeline_run_df.write \
    .format("delta") \
    .mode("errorifexists") \
    .saveAsTable("operations.pipeline_run")

print("operations.pipeline_run created successfully")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 6. CREATE FILE REGISTRY TABLE
# ============================================================



file_registry_schema = StructType([
    StructField("file_id", StringType(), False),
    StructField("batch_id", StringType(), False),
    StructField("source_id", StringType(), True),
    StructField("file_name", StringType(), False),
    StructField("file_path", StringType(), False),
    StructField("file_size", LongType(), False),
    StructField("source_file_hash", StringType(), True),
    StructField("discovery_status", StringType(), False),
    StructField("integrity_status", StringType(), False),
    StructField("processing_status", StringType(), False),
    StructField("first_discovered_at", TimestampType(), False),
    StructField("last_updated_at", TimestampType(), False),
    StructField("last_successful_run_id", StringType(), True),
    StructField("attempt_count", IntegerType(), False),
    StructField("error_detail", StringType(), True)
])

empty_file_registry_df = spark.createDataFrame(
    [],
    schema=file_registry_schema
)

empty_file_registry_df.write \
    .format("delta") \
    .mode("errorifexists") \
    .saveAsTable("operations.file_registry")

print("operations.file_registry created successfully")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

source_config_schema = StructType([

    StructField("source_id", StringType(), False),
    StructField("source_name", StringType(), False),
    StructField("domain", StringType(), False),

    StructField("file_pattern", StringType(), False),
    StructField("file_format_id", StringType(), False),

    StructField("source_path_pattern", StringType(), False),
    StructField("landing_path_pattern", StringType(), False),

    StructField("schema_id", StringType(), True),

    StructField("ingestion_enabled", BooleanType(), False),
    StructField("load_strategy", StringType(), False),

    StructField("created_at", TimestampType(), False),
    StructField("updated_at", TimestampType(), False)
])

empty_source_config_df = spark.createDataFrame(
    [],
    schema=source_config_schema
)

empty_source_config_df.write \
    .format("delta") \
    .mode("errorifexists") \
    .saveAsTable("operations.source_config")

print("operations.source_config created successfully")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

file_format_config_schema = StructType([

    StructField("file_format_id", StringType(), False),
    StructField("format_name", StringType(), False),

    StructField("reader_engine", StringType(), False),
    StructField("file_extension", StringType(), False),

    StructField("delimiter", StringType(), True),
    StructField("has_header", BooleanType(), True),

    StructField("quote_char", StringType(), True),
    StructField("escape_char", StringType(), True),

    StructField("encoding", StringType(), False),
    StructField("multiline", BooleanType(), False),

    StructField("compression", StringType(), True),
    StructField("reader_options_json", StringType(), True),

    StructField("is_active", BooleanType(), False),

    StructField("created_at", TimestampType(), False),
    StructField("updated_at", TimestampType(), False)
])

empty_file_format_config_df = spark.createDataFrame(
    [],
    schema=file_format_config_schema
)

empty_file_format_config_df.write \
    .format("delta") \
    .mode("errorifexists") \
    .saveAsTable("operations.file_format_config")

print("operations.file_format_config created successfully")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 9. CREATE SCHEMA CONFIGURATION TABLE
# ============================================================

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    BooleanType,
    TimestampType
)

schema_config_schema = StructType([

    StructField("schema_id", StringType(), False),
    StructField("source_id", StringType(), False),

    StructField("schema_version", StringType(), False),
    StructField("schema_format", StringType(), False),

    StructField("schema_definition_json", StringType(), False),
    StructField("schema_hash", StringType(), True),

    StructField("schema_status", StringType(), False),
    StructField("allow_additive_columns", BooleanType(), False),

    StructField("created_at", TimestampType(), False),
    StructField("updated_at", TimestampType(), False)
])

empty_schema_config_df = spark.createDataFrame(
    [],
    schema=schema_config_schema
)

empty_schema_config_df.write \
    .format("delta") \
    .mode("errorifexists") \
    .saveAsTable("operations.schema_config")

print("operations.schema_config created successfully")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
