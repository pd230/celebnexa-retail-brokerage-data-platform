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

# 
# ### **NB_01_Raw_Integrity_Check**
# 
# #### **Project**
# CelebNexa – Retail Brokerage Data Platform
# 
# #### **Purpose**
# Validate the completeness and integrity of raw source batches
# stored in Azure Data Lake Storage Gen2 before ingestion.
# 
# #### **Input**
# - ADLS Gen2 raw container
# - Batch1, Batch2 and Batch3
# - Pre-generated expected manifest files
# 
# #### **Validation rules**
# 1. File count
# 2. Total file size in bytes
# 3. MD5 hash of sorted filename:size metadata
# 
# #### **Output**
# - Batch-level integrity validation results
# - Overall validation status
# - Audit records in operations.integrity_check
# 
# #### **Execution policy**
# Failed validation of a required batch prevents downstream ingestion.
# 
# #### **Dependencies**
# - Azure Data Lake Storage Gen2 connectivity
# - CelebNexa_Lakehouse
# - operations schema
# 


# MARKDOWN ********************

# #### **Cell 01 – Imports**

# CELL ********************

from pyspark.sql.types import StructField, StructType, StringType, IntegerType, BooleanType, TimestampType, LongType
from datetime import datetime, timezone
import hashlib
import logging

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# #### **Cell 02 - Check shortcut connection**

# CELL ********************

raw_path = "Files/raw"

items = notebookutils.fs.ls(raw_path)

for item in items:
    print(item.name," ", item.path)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# #### **Integrity check**

# CELL ********************

actual_results = {}

for item in items:

    if item.isDir:

        batch_files = notebookutils.fs.ls(item.path)

        actual_files = [
            file for file in batch_files
            if not file.isDir
        ]

        file_count = len(actual_files)

        total_size = sum(
            file.size for file in actual_files
        )

        sorted_files = sorted(
            actual_files,
            key=lambda f: f.name
        )

        metadata = "\n".join(
            f"{file.name}:{file.size}"
            for file in sorted_files
        )

        file_hash = hashlib.md5(
            metadata.encode("utf-8")
        ).hexdigest()

        actual_results[item.name] = {
            "FILE_COUNT": file_count,
            "TOTAL_SIZE": total_size,
            "FILE_HASH": file_hash
        }

print(actual_results)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# #### **Reading checksum files**

# CELL ********************

run_timestamp = datetime.now(timezone.utc)

run_id = run_timestamp.strftime("%Y%m%d_%H%M%S")

print("Run ID:", run_id)
print("Check Timestamp:", run_timestamp)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

expected_manifests = {}

for item in items:

    if not item.isDir:

        content = notebookutils.fs.head(item.path)

        manifest_data = {}

        for line in content.strip().splitlines():

            key, value = line.split("=", 1)

            manifest_data[key] = value

        batch_name = manifest_data["BATCH"]

        expected_manifests[batch_name] = {
            "FILE_COUNT": int(manifest_data["FILE_COUNT"]),
            "TOTAL_SIZE": int(manifest_data["TOTAL_SIZE"]),
            "FILE_HASH": manifest_data["FILE_HASH"]
        }

print(expected_manifests)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

validation_results = []

for batch_name in expected_manifests:

    expected = expected_manifests[batch_name]
    actual = actual_results[batch_name]

    count_match = (
        expected["FILE_COUNT"] == actual["FILE_COUNT"]
    )

    size_match = (
        expected["TOTAL_SIZE"] == actual["TOTAL_SIZE"]
    )

    hash_match = (
        expected["FILE_HASH"] == actual["FILE_HASH"]
    )

    status = (
        "PASS"
        if count_match and size_match and hash_match
        else "FAIL"
    )

    validation_results.append({
        "raw_folder" : raw_path,
        "batch": batch_name,

        "expected_file_count": expected["FILE_COUNT"],
        "actual_file_count": actual["FILE_COUNT"],
        "count_match": count_match,

        "expected_total_size": expected["TOTAL_SIZE"],
        "actual_total_size": actual["TOTAL_SIZE"],
        "size_match": size_match,

        "expected_file_hash": expected["FILE_HASH"],
        "actual_file_hash": actual["FILE_HASH"],
        "hash_match": hash_match,

        "status": status,

        "error_detail":
                None if "status" == "PASS"
                else "Batch integrity validation failed",

        "run_id": run_id,

        "check_timestamp": run_timestamp
    })

print(validation_results)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

overall_status = (
    "PASS"
    if all(
        result["status"] == "PASS"
        for result in validation_results
    )
    else "FAIL"
)

print("Total Batches:", len(validation_results))

print(
    "Passed Batches:",
    sum(1 for r in validation_results if r["status"] == "PASS")
)

print(
    "Failed Batches:",
    sum(1 for r in validation_results if r["status"] == "FAIL")
)

print("OVERALL INTEGRITY STATUS:", overall_status)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

audit_records = []

for result in validation_results:

    batch_name = result["batch"]

    batch_path = f"{raw_path}/{batch_name}"

    batch_files = notebookutils.fs.ls(batch_path)

    actual_files = [
        file for file in batch_files
        if not file.isDir
    ]

    for file in actual_files:

        audit_records.append({

            "raw_folder": batch_path,

            "batch": batch_name,

            "file_name": file.name,

            "expected_size": None,

            "actual_size": file.size,

            "expected_file_count":
                result["expected_file_count"],

            "actual_file_count":
                result["actual_file_count"],

            "hash_match":
                result["hash_match"],

            "status":
                result["status"],

            "error_detail":
                None if result["status"] == "PASS"
                else "Batch integrity validation failed",

            "run_id": run_id,

            "check_timestamp": run_timestamp
        })

print("Total audit records:", len(audit_records))

print(audit_records[:2])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# #### **Audit Persistence**

# MARKDOWN ********************

# ##### **Define Schema**

# MARKDOWN ********************

# Indivisual File Audit

# CELL ********************

file_audit_schema = StructType([
    StructField("raw_folder", StringType(), nullable=False),
    StructField("batch", StringType(), nullable=False),
    StructField("file_name", StringType(), nullable=False),

    StructField("expected_size", LongType(), nullable=True),
    StructField("actual_size", LongType(), nullable=False),

    StructField("status", StringType(), nullable=False),
    StructField("error_detail", StringType(), nullable=True),

    StructField("run_id", StringType(), nullable=False),
    StructField("check_timestamp", TimestampType(), nullable=False)
])


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

file_audit_df = spark.createDataFrame(
    audit_records,
    file_audit_schema
)

file_audit_df.write.format("delta").mode("append").saveAsTable("operations.integrity_check")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(spark.table("operations.integrity_check").count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Batch File Audit

# CELL ********************

batch_audit_schema = StructType([
    StructField("raw_folder", StringType(), nullable=False),
    StructField("batch", StringType(), nullable=False),

    StructField("expected_file_count", IntegerType(), nullable=False),
    StructField("actual_file_count", IntegerType(), nullable=False),
    StructField("count_match", BooleanType(), nullable=False),

    StructField("expected_total_size", LongType(), nullable=False),
    StructField("actual_total_size", LongType(), nullable=False),
    StructField("size_match", BooleanType(), nullable=False),

    StructField("expected_file_hash", StringType(), nullable=False),
    StructField("actual_file_hash", StringType(), nullable=False),
    StructField("hash_match", BooleanType(), nullable=False),

    StructField("status", StringType(), nullable=False),
    StructField("error_detail", StringType(), nullable=True),

    StructField("run_id", StringType(), nullable=False),
    StructField("check_timestamp", TimestampType(), nullable=False)
])


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

batch_audit_schema = spark.createDataFrame(
    validation_results,
    batch_audit_schema
)

batch_audit_schema.write.format("delta").mode("append").saveAsTable("operations.integrity_check_batch")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# check tables

# CELL ********************

spark.sql("""
SELECT
    batch,
    status,
    actual_file_count,
    actual_total_size,
    hash_match
FROM operations.integrity_check_batch
ORDER BY batch
""").show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("""
    SELECT
        batch,
        COUNT(*) AS file_count,
        SUM(CASE WHEN status = 'PASS' THEN 1 ELSE 0 END) AS passed_files,
        SUM(CASE WHEN status <> 'PASS' THEN 1 ELSE 0 END) AS failed_files
    FROM operations.integrity_check
    GROUP BY batch
    ORDER BY batch
""").show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# ============================================================
# STEP 1: DYNAMIC BATCH DISCOVERY
# Project: CelebNexa Retail Brokerage Data Platform
# ============================================================

# 1. Define raw directory
raw_path = "Files/raw"

# 2. List all entries in raw directory
items = notebookutils.fs.ls(raw_path)

# 3. Discover actual batch folders
batch_folders = {
    item.name.rstrip("/")
    for item in items
    if item.isDir
}

# 4. Discover checksum manifest files
checksum_files = {
    item.name
    for item in items
    if not item.isDir
    and item.name.endswith("_checksum_fast.sha256")
}

# 5. Extract batch names from manifest filenames
manifest_batches = {
    filename.removesuffix("_checksum_fast.sha256")
    for filename in checksum_files
}

# 6. Identify incomplete batch pairs
missing_manifests = batch_folders - manifest_batches
missing_folders = manifest_batches - batch_folders

# 7. Identify batches eligible for integrity validation
discovered_batches = sorted(batch_folders & manifest_batches)

# 8. Display discovery results
print("=" * 60)
print("CELEBNEXA - DYNAMIC BATCH DISCOVERY")
print("=" * 60)

print("Discovered batch folders :", sorted(batch_folders))
print("Discovered manifests     :", sorted(manifest_batches))
print("Eligible batches         :", discovered_batches)
print("Missing manifests        :", sorted(missing_manifests))
print("Missing folders          :", sorted(missing_folders))

print("=" * 60)

# 9. Stop if folder and manifest pairs do not match
if missing_manifests or missing_folders:
    raise ValueError(
        "Batch discovery failed. Missing folder/manifest pairs detected."
    )

print("Batch discovery completed successfully.")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# ============================================================
# STEP 2: INTEGRITY GATE
# ============================================================

from pyspark.sql import functions as F
from pyspark.sql.window import Window

# 1. Read batch-level integrity audit
batch_audit_df = spark.table("operations.integrity_check_batch")

# 2. Identify the latest validation record for each batch
latest_window = (
    Window
    .partitionBy("batch")
    .orderBy(
        F.col("check_timestamp").desc(),
        F.col("run_id").desc()
    )
)

latest_batch_audit_df = (
    batch_audit_df
    .withColumn("row_num", F.row_number().over(latest_window))
    .filter(F.col("row_num") == 1)
    .drop("row_num")
)

# 3. Identify batches that passed every validation
passed_batches_df = latest_batch_audit_df.filter(
    (F.col("status") == "PASS") &
    (F.col("count_match") == True) &
    (F.col("size_match") == True) &
    (F.col("hash_match") == True)
)

# 4. Identify rejected batches
rejected_batches_df = latest_batch_audit_df.filter(
    ~(
        (F.col("status") == "PASS") &
        (F.col("count_match") == True) &
        (F.col("size_match") == True) &
        (F.col("hash_match") == True)
    )
)

# 5. Collect eligible and rejected batch names
validated_batches = sorted(
    row["batch"]
    for row in passed_batches_df.select("batch").collect()
)

rejected_batches = sorted(
    row["batch"]
    for row in rejected_batches_df.select("batch").collect()
)

# 6. Compare discovered batches with audited batches
audited_batches = {
    row["batch"]
    for row in latest_batch_audit_df.select("batch").collect()
}

unaudited_batches = set(discovered_batches) - audited_batches

# 7. Display gate results
print("=" * 60)
print("CELEBNEXA - INTEGRITY GATE")
print("=" * 60)

print("Discovered batches :", discovered_batches)
print("Validated batches  :", validated_batches)
print("Rejected batches   :", rejected_batches)
print("Unaudited batches  :", sorted(unaudited_batches))

print("=" * 60)

# 8. Prevent ingestion if any discovered batch is not validated
if rejected_batches or unaudited_batches:
    raise ValueError(
        "INTEGRITY GATE FAILED. "
        "Some batches are rejected or have not been validated."
    )

print("INTEGRITY GATE PASSED.")
print("Eligible batches are ready for Landing ingestion.")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
