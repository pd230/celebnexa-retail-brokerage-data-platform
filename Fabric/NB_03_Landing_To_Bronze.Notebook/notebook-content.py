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
# # NB_03_Landing_To_Bronze
# 
# ## 1. Purpose
# 
# This notebook implements the metadata-driven incremental ingestion
# framework for moving data from the Landing layer into the Bronze layer.
# 
# It processes eligible Landing files dynamically using operational
# metadata and publishes them as Delta tables.
# 
# ## 2. Source and Target
# 
# - Source Layer: Landing (Parquet)
# - Target Layer: Bronze (Delta Lake)
# - Source Metadata: operations.source_config
# - File Control: operations.file_registry
# - Execution Audit: operations.pipeline_run
# 
# ## 3. Processing Responsibilities
# 
# 1. Identify eligible files from operational metadata.
# 2. Resolve the corresponding Bronze target dynamically.
# 3. Read Landing data using a reusable processing framework.
# 4. Flatten nested structures where required.
# 5. Convert source attributes to STRING.
# 6. Preserve source lineage and ingestion metadata.
# 7. Generate deterministic record identities.
# 8. Perform idempotent incremental Delta writes.
# 9. Validate the published Bronze data.
# 10. Update operational processing status.
# 11. Record pipeline execution results.
# 
# ## 4. Incremental Processing Strategy
# 
# - Process newly landed files.
# - Retry eligible failed files.
# - Skip files already successfully committed to Bronze.
# - Detect previously committed records using deterministic record IDs.
# - Avoid duplicate records during notebook retries.
# 
# ## 5. Bronze Layer Principles
# 
# - Preserve source-level data without applying business transformations.
# - Store source attributes as STRING.
# - Retain historical records.
# - Preserve file-level and batch-level lineage.
# - Support schema evolution through controlled handling.
# - Maintain auditable processing history.
# 
# ## 6. Execution Design
# 
# - Metadata-driven
# - Reusable
# - Incremental
# - Idempotent
# - Auditable
# - Fault-tolerant


# MARKDOWN ********************

# 
# ## Environment and Metadata Inspection
# 
# ### Objective
# 
# Inspect the existing Lakehouse environment and operational metadata
# before implementing Bronze ingestion.
# 
# ### Why is this necessary?
# 
# We must understand the current state before creating or modifying
# tables. In particular:
# 
# - Check whether the Bronze schema already exists.
# - Inspect source metadata and its available configuration.
# - Inspect file registry status.
# - Understand which files have successfully completed Landing ingestion.
# - Identify whether any Bronze tables already exist.
# 
# This prevents accidental recreation of objects, duplicate processing,
# and unnecessary changes to the existing metadata architecture.
# 
# ### Expected outcome
# 
# A clear picture of the existing source configuration, file processing
# state, and Bronze schema.


# CELL ********************

from pyspark.sql import functions as F
from pyspark.sql import types as T

# --------------------------------------------------
# 1. Inspect Lakehouse schemas
# --------------------------------------------------

print("========== LAKEHOUSE SCHEMAS ==========")

spark.sql("SHOW SCHEMAS").show(truncate=False)

# --------------------------------------------------
# 2. Inspect source configuration
# --------------------------------------------------

print("========== SOURCE CONFIGURATION ==========")

source_config_df = spark.table("operations.source_config")

source_config_df.printSchema()

source_config_df.orderBy("domain", "source_id").show(
    50, 
    truncate=False
)

# --------------------------------------------------
# 3. Inspect file registry
# --------------------------------------------------

print("========== FILE REGISTRY SCHEMA ==========")

file_registry_df = spark.table("operations.file_registry")
file_registry_df.printSchema()

# --------------------------------------------------
# 4. Inspect file processing status
# --------------------------------------------------

print("========== FILE PROCESSING SUMMARY ==========")

file_r = (
    file_registry_df
    .groupBy("batch_id", "processing_status")
    .count()
    .orderBy("batch_id", "processing_status")
    .show(truncate=False)
)


# --------------------------------------------------
# 5. Inspect existing Bronze tables
# --------------------------------------------------

schema_name = [
    row[0] for row in spark.sql("show schemas").collect()
    ]

if "bronze" in schema_name:
    print("========== EXISTING BRONZE TABLES ==========")

    spark.sql("show tables in bronze").show(
        truncate= False
    )
else:

    print("Bronze schema does not exist yet.")



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# 
# ## Build Landing Inventory
# 
# ### Objective
# 
# Dynamically identify all files that have successfully completed
# RAW-to-Landing ingestion and prepare them for Bronze processing.
# 
# ### Metadata used
# 
# - operations.source_config
# - operations.file_registry
# 
# ### Eligibility conditions
# 
# A file is considered a Bronze candidate when:
# 
# 1. Its Landing processing status is SUCCESS.
# 2. Its integrity status is PASS.
# 3. Its source is enabled for ingestion.
# 4. Its source configuration exists.
# 
# ### Processing logic
# 
# - Join file_registry with source_config using source_id.
# - Resolve the Landing path using the batch_id.
# - Derive a provisional Bronze table name from source_id.
# - Check whether multiple files map to the same source and batch.
# - Verify that the expected Landing Parquet data can be read.
# 
# ### Important
# 
# The Bronze target name derived here is provisional.
# We will decide whether to persist an explicit target-table mapping
# in source_config before creating any Bronze tables.
# 
# ### Expected outcome
# 
# A metadata-driven inventory of eligible Landing files, their
# target-table candidates, and their actual row counts.


# CELL ********************


# --------------------------------------------------
# 1. Load persisted metadata
# --------------------------------------------------

source_config_df = spark.table("operations.source_config")

file_registry_df = spark.table("operations.file_registry")

# --------------------------------------------------
# 2. Identify files successfully loaded into Landing
# --------------------------------------------------

landing_candidates_df = (

    file_registry_df.alias("fr")
    .join(source_config_df.alias("sc"),
     F.col("fr.source_id") == F.col("sc.source_id"),
        "inner"
    )
    .filter(
        (F.col("fr.processing_status") == "SUCCESS") &
        (F.col("fr.integrity_status") == "PASS") &
        (F.col("sc.ingestion_enabled") == True)
    )
    .select(
        F.col("fr.file_id"),
        F.col("fr.batch_id"),
        F.col("fr.source_id"),
        F.col("fr.file_name"),
        F.col("fr.source_file_hash"),
        F.col("sc.source_name"),
        F.col("sc.domain"),
        F.col("sc.load_strategy"),
        F.col("sc.landing_path_pattern")
    )
    .withColumn(
        "landing_path",
        F.regexp_replace(
            F.col("landing_path_pattern"),
            r"\{batch_id\}",
            F.col("batch_id")
        )
    )
    .withColumn(
        "proposed_bronze_table",
        F.lower(
            F.regexp_replace(
                F.col("source_id"),
                r"^SRC_",
                ""
            )
        )
    )
)

# --------------------------------------------------
# 3. Display candidate inventory
# --------------------------------------------------

print("========== BRONZE CANDIDATE INVENTORY ==========")

landing_candidates_df.orderBy(
    "domain",
    "source_id",
    "batch_id"
).show(
    50,
    truncate=False
)

# --------------------------------------------------
# 4. Check source and batch uniqueness
# --------------------------------------------------

print("========== SOURCE-BATCH DUPLICATE CHECK ==========")

source_batch_duplicates_df = (
    landing_candidates_df
    .groupBy("source_id", "batch_id")
    .count()
    .filter(F.col("count") > 1)
)

source_batch_duplicates_df.show(truncate=False)

# --------------------------------------------------
# 5. Check target table name collisions
# --------------------------------------------------

print("========== BRONZE TARGET NAME COLLISION CHECK ==========")

target_collisions_df = (
    landing_candidates_df
    .select("source_id", "proposed_bronze_table")
    .distinct()
    .groupBy("proposed_bronze_table")
    .count()
    .filter(F.col("count") > 1)
)

target_collisions_df.show(truncate=False)

# --------------------------------------------------
# 5. Check target table name collisions
# --------------------------------------------------

print("========== BRONZE TARGET NAME COLLISION CHECK ==========")

target_collisions_df = (
    landing_candidates_df
    .select("source_id", "proposed_bronze_table")
    .distinct()
    .groupBy("proposed_bronze_table")
    .count()
    .filter(F.col("count") > 1)
)

target_collisions_df.show(truncate=False)

# --------------------------------------------------
# 6. Verify actual Landing data
# --------------------------------------------------

landing_inventory = []

for file_row in landing_candidates_df.collect():

    try:

        landing_df = (
            spark.read
            .format("parquet")
            .load(file_row["landing_path"])
        )

        row_count = landing_df.count()

        landing_inventory.append({
            "file_id": file_row["file_id"],
            "batch_id": file_row["batch_id"],
            "source_id": file_row["source_id"],
            "file_name": file_row["file_name"],
            "landing_path": file_row["landing_path"],
            "proposed_bronze_table": file_row["proposed_bronze_table"],
            "landing_row_count": row_count,
            "validation_status": "PASS",
            "error_detail": None
        })

    except Exception as e:

        landing_inventory.append({
            "file_id": file_row["file_id"],
            "batch_id": file_row["batch_id"],
            "source_id": file_row["source_id"],
            "file_name": file_row["file_name"],
            "landing_path": file_row["landing_path"],
            "proposed_bronze_table": file_row["proposed_bronze_table"],
            "landing_row_count": 0,
            "validation_status": "FAILED",
            "error_detail": str(e)[:1000]
        })


# --------------------------------------------------
# 7. Display Landing verification results
# --------------------------------------------------

landing_inventory_schema = T.StructType([
    T.StructField("file_id", T.StringType(), True),
    T.StructField("batch_id", T.StringType(), True),
    T.StructField("source_id", T.StringType(), True),
    T.StructField("file_name", T.StringType(), True),
    T.StructField("landing_path", T.StringType(), True),
    T.StructField("proposed_bronze_table", T.StringType(), True),
    T.StructField("landing_row_count", T.LongType(), True),
    T.StructField("validation_status", T.StringType(), True),
    T.StructField("error_detail", T.StringType(), True)
])
#
landing_inventory_df = spark.createDataFrame(
    landing_inventory,
    schema=landing_inventory_schema
)

print("========== LANDING VALIDATION RESULTS ==========")

landing_inventory_df.orderBy(
    "source_id"
).show(
    50,
    truncate=False
)


# --------------------------------------------------
# 8. Overall validation summary
# --------------------------------------------------

print("========== INVENTORY SUMMARY ==========")

landing_inventory_df.groupBy(
    "validation_status"
).count().show()

print(
    "Total candidate files:",
    landing_inventory_df.count()
)

print(
    "Total Landing rows:",
    landing_inventory_df.agg(
        F.sum("landing_row_count")
    ).first()[0]
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# 
# ## Cell 03 — Landing Schema Profiling
# 
# ### Objective
# 
# Inspect the schema of every eligible Landing source dynamically.
# 
# ### Why is this necessary?
# 
# Bronze has a consistent storage contract:
# 
# - Source/business attributes must be STRING.
# - Nested structures must be handled consistently.
# - Source lineage must be preserved.
# - Different sources can have different column counts and names.
# 
# Before building the generic normalization function, we need to understand
# the actual schema of each source.
# 
# ### Processing logic
# 
# 1. Iterate through the verified Landing inventory.
# 2. Read each Landing Parquet dataset.
# 3. Recursively inspect its schema.
# 4. Identify primitive and complex fields.
# 5. Identify existing lineage fields.
# 6. Capture the schema in a consolidated profiling DataFrame.
# 
# ### Expected outcome
# 
# A complete schema inventory showing all source fields, their data
# types, and whether they require special handling.
# 
# ### Important
# 
# This cell is read-only. It does not modify Landing, Bronze, or
# operational metadata.


# CELL ********************


# from pyspark.sql.types import (
#     StructType,
#     ArrayType,
#     MapType
# )

# # --------------------------------------------------
# # 1. Define existing Landing lineage columns
# # --------------------------------------------------

# LANDING_LINEAGE_COLUMNS = [
#     "_source_id",
#     "_batch_id",
#     "_source_file_name",
#     "_file_id",
#     "_source_file_hash",
#     "_ingestion_timestamp"
# ]


# # --------------------------------------------------
# # 2. Recursively extract schema information
# # --------------------------------------------------

# def extract_schema_fields(data_type, parent_path=""):

#     fields = []

#     if isinstance(data_type, StructType):

#         for field in data_type.fields:

#             field_path = (
#                 f"{parent_path}.{field.name}"
#                 if parent_path
#                 else field.name
#             )

#             fields.extend(
#                 extract_schema_fields(
#                     field.dataType,
#                     field_path
#                 )
#             )

#     elif isinstance(data_type, ArrayType):

#         fields.append({
#             "column_path": parent_path,
#             "data_type": str(data_type),
#             "field_category": "ARRAY",
#             "requires_special_handling": True
#         })

#     elif isinstance(data_type, MapType):

#         fields.append({
#             "column_path": parent_path,
#             "data_type": str(data_type),
#             "field_category": "MAP",
#             "requires_special_handling": True
#         })

#     else:

#         fields.append({
#             "column_path": parent_path,
#             "data_type": str(data_type),
#             "field_category": "PRIMITIVE",
#             "requires_special_handling": False
#         })

#     return fields


# # --------------------------------------------------
# # 3. Profile every Landing source
# # --------------------------------------------------

# schema_profile = []

# for file_row in landing_candidates_df.collect():

#     landing_df = (
#         spark.read
#         .format("parquet")
#         .load(file_row["landing_path"])
#     )

#     for field in extract_schema_fields(landing_df.schema):

#         column_name = field["column_path"]

#         schema_profile.append({

#             "source_id": file_row["source_id"],

#             "file_name": file_row["file_name"],

#             "column_path": column_name,

#             "data_type": field["data_type"],

#             "field_category": field["field_category"],

#             "is_lineage_column": (
#                 column_name in LANDING_LINEAGE_COLUMNS
#             ),

#             "requires_special_handling": (
#                 field["requires_special_handling"]
#             )
#         })


# # --------------------------------------------------
# # 4. Create consolidated schema profile
# # --------------------------------------------------

# from pyspark.sql import types as T

# schema_profile_schema = T.StructType([
#     T.StructField("source_id", T.StringType(), True),
#     T.StructField("file_name", T.StringType(), True),
#     T.StructField("column_path", T.StringType(), True),
#     T.StructField("data_type", T.StringType(), True),
#     T.StructField("field_category", T.StringType(), True),
#     T.StructField("is_lineage_column", T.BooleanType(), True),
#     T.StructField("requires_special_handling", T.BooleanType(), True)
# ])

# profile_columns = [
#     "source_id",
#     "file_name",
#     "column_path",
#     "data_type",
#     "field_category",
#     "is_lineage_column",
#     "requires_special_handling"
# ]

profile_rows = [
    tuple(row.get(column) for column in profile_columns)
    for row in schema_profile
]

landing_schema_profile_df = spark.createDataFrame(
    profile_rows,
    schema=schema_profile_schema
)

print("Schema profile rows:", landing_schema_profile_df.count())

# --------------------------------------------------
# 5. Display schema inventory
# --------------------------------------------------

print("========== LANDING SCHEMA PROFILE ==========")

landing_schema_profile_df.orderBy(
    "source_id",
    "column_path"
).show(
    300,
    truncate=False
)


# --------------------------------------------------
# 6. Identify complex fields
# --------------------------------------------------

print("========== COMPLEX FIELDS ==========")

landing_schema_profile_df.filter(
    F.col("requires_special_handling") == True
).show(
    50,
    truncate=False
)


# # --------------------------------------------------
# # 7. Generate source-level schema summary
# # --------------------------------------------------

# print("========== SOURCE SCHEMA SUMMARY ==========")

# (
#     landing_schema_profile_df
#     .groupBy("source_id")
#     .agg(
#         F.count("*").alias("total_fields"),
#         F.sum(
#             F.col("is_lineage_column").cast("int")
#         ).alias("lineage_fields"),
#         F.sum(
#             F.col("requires_special_handling").cast("int")
#         ).alias("complex_fields")
#     )
#     .orderBy("source_id")
#     .show(truncate=False)
# )


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Schema profiling summary
# Markdown cell
# 
# This cell identifies:
# - Sources containing complex fields.
# - Business columns that are not strings.
# - Whether the six Landing lineage columns are present.
# - Sources requiring special normalization before Bronze.

# CELL ********************

print("========== COMPLEX FIELD CHECK ==========")

landing_schema_profile_df.filter(
    F.col("requires_special_handling") == True
).select(
    "source_id",
    "file_name",
    "column_path",
    "data_type",
    "field_category"
).show(200, truncate=False)


print("========== NON-STRING BUSINESS COLUMNS ==========")

landing_schema_profile_df.filter(
    (F.col("is_lineage_column") == False) &
    (~F.col("data_type").isin(
        "StringType()"
    ))
).select(
    "source_id",
    "file_name",
    "column_path",
    "data_type",
    "field_category"
).show(300, truncate=False)


print("========== SOURCE-LEVEL SCHEMA SUMMARY ==========")

landing_schema_profile_df.groupBy(
    "source_id",
    "file_name"
).agg(
    F.count("*").alias("total_fields"),
    F.sum(
        F.col("is_lineage_column").cast("int")
    ).alias("lineage_fields"),
    F.sum(
        (
            (F.col("is_lineage_column") == False) &
            (F.col("data_type") != "StringType()")
        ).cast("int")
    ).alias("non_string_business_fields"),
    F.sum(
        F.col("requires_special_handling").cast("int")
    ).alias("complex_fields")
).orderBy(
    "source_id"
).show(100, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Inspect XML and JSON schemas
# Markdown cell
# 
# We will inspect the actual top-level columns and nested structure of the two sources requiring special attention.
# - SRC_CUSTOMER_MGMT: determine whether XML fields need flattening.
# - SRC_PROSPECT: confirm the JSON business columns and their inferred data types.
# This is a read-only diagnostic. It does not modify Landing or Bronze.

# CELL ********************

# --------------------------------------------------
# 1. Inspect CustomerMgmt XML schema
# --------------------------------------------------

print("========== CUSTOMER MANAGEMENT XML ==========")

customer_mgmt_row = (
    landing_candidates_df
    .filter(F.col("source_id") == "SRC_CUSTOMER_MGMT")
    .first()
)

customer_mgmt_df = (
    spark.read
    .format("parquet")
    .load(customer_mgmt_row["landing_path"])
)

print("Top-level columns:")
print(customer_mgmt_df.columns)

print("\nComplete schema:")
customer_mgmt_df.printSchema()


# --------------------------------------------------
# 2. Inspect Prospect JSON schema
# --------------------------------------------------

print("========== PROSPECT JSON ==========")

prospect_row = (
    landing_candidates_df
    .filter(F.col("source_id") == "SRC_PROSPECT")
    .first()
)

prospect_df = (
    spark.read
    .format("parquet")
    .load(prospect_row["landing_path"])
)

print("Top-level columns:")
print(prospect_df.columns)

print("\nComplete schema:")
prospect_df.printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Bronze normalization dry run
# 
# Objective: Convert each Landing DataFrame into the proposed Bronze structure without persisting data.
# 
# The function will:
# 1. Recursively flatten nested structures such as CustomerMgmt XML.
# 2. Detect duplicate column names created by flattening.
# 3. Cast all business columns to STRING.
# 4. Rename Landing lineage columns to the Bronze naming convention.
# 5. Preserve _source_id, _file_id, and _source_file_hash.
# 6. Validate that no nested structures remain and all business columns are strings

# CELL ********************


from pyspark.sql import types as T
from pyspark.sql import functions as F

normalization_results_schema = T.StructType([
    T.StructField("source_id", T.StringType(), True),
    T.StructField("file_name", T.StringType(), True),
    T.StructField("row_count", T.LongType(), True),
    T.StructField("business_columns", T.IntegerType(), True),
    T.StructField("total_columns", T.IntegerType(), True),
    T.StructField("status", T.StringType(), True),
    T.StructField("error_detail", T.StringType(), True)
])

normalization_columns = [
    "source_id",
    "file_name",
    "row_count",
    "business_columns",
    "total_columns",
    "status",
    "error_detail"
]

normalization_rows = [
    tuple(row.get(column) for column in normalization_columns)
    for row in normalization_results
]

normalization_results_df = spark.createDataFrame(
    normalization_rows,
    schema=normalization_results_schema
)

print("========== NORMALIZATION RESULTS ==========")

normalization_results_df.orderBy(
    "source_id"
).show(100, truncate=False)

print("Sources tested:", normalization_results_df.count())

print(
    "Passed:",
    normalization_results_df.filter(
        F.col("status") == "PASS"
    ).count()
)

print(
    "Failed:",
    normalization_results_df.filter(
        F.col("status") == "FAIL"
    ).count()
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Inspect Bronze tracking readiness**
# We need independent processing status for the Bronze stage.
# 
# Why? A file can successfully reach Landing but fail during Bronze processing. These two stages must have independent statuses so that retrying Bronze never requires re-ingesting the RAW file.


# CELL ********************


print("========== FILE REGISTRY SCHEMA ==========")

spark.table("operations.file_registry").printSchema()

print("========== EXISTING FILE REGISTRY RECORDS ==========")

spark.table("operations.file_registry").select(
    "source_id",
    "file_name",
    "batch_id",
    "processing_status",
    "integrity_status"
).filter(
    F.col("batch_id") == "Batch1"
).orderBy(
    "source_id"
).show(50, truncate=False)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Add Bronze tracking columns

# CELL ********************


bronze_tracking_columns = {
    "bronze_status": "STRING",
    "bronze_last_successful_run_id": "STRING",
    "bronze_attempt_count": "INT",
    "bronze_rows_written": "BIGINT",
    "bronze_target_table": "STRING",
    "bronze_error_detail": "STRING",
    "bronze_last_updated_at": "TIMESTAMP"
}

existing_columns = set(
    spark.table("operations.file_registry").columns
)

for column_name, data_type in bronze_tracking_columns.items():

    if column_name not in existing_columns:

        spark.sql(f"""
            ALTER TABLE operations.file_registry
            ADD COLUMNS (
                {column_name} {data_type}
            )
        """)

        print(f"Added: {column_name}")

    else:
        print(f"Already exists: {column_name}")

print("\nUpdated file_registry schema:")

spark.table("operations.file_registry").printSchema()


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Verify the complete schema

# CELL ********************

print("Updated file_registry schema:")
spark.table("operations.file_registry").printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Initialize Bronze processing status**

# CELL ********************

from pyspark.sql import functions as F

spark.sql("""
    UPDATE operations.file_registry
    SET
        bronze_status = 'PENDING',
        bronze_attempt_count = COALESCE(bronze_attempt_count, 0),
        bronze_last_updated_at = current_timestamp()
    WHERE processing_status = 'SUCCESS'
      AND integrity_status = 'PASS'
      AND bronze_status IS NULL
""")

print("Bronze status initialization completed.")

display(
    spark.table("operations.file_registry")
    .groupBy("batch_id", "bronze_status")
    .count()
    .orderBy("batch_id", "bronze_status")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Create a Bronze pipeline run record**
# Before processing files, we should create a run-level audit record. This gives us traceability even if the notebook fails midway.
# 
# We'll use:
# - Pipeline: LANDING_TO_BRONZE
# - Notebook: NB_03_Landing_To_Bronze
# - Batch: Batch1
# - Execution mode: BATCH
# - Run status: RUNNING

# CELL ********************

from pyspark.sql import functions as F
from datetime import datetime, timezone
import uuid

bronze_run_id = str(uuid.uuid4())
bronze_run_start = datetime.now(timezone.utc)

run_schema = """
    run_id STRING,
    pipeline_name STRING,
    notebook_name STRING,
    batch_id STRING,
    execution_mode STRING,
    run_status STRING,
    start_time TIMESTAMP,
    end_time TIMESTAMP,
    files_discovered INT,
    files_processed INT,
    files_failed INT,
    error_detail STRING
"""

run_record = [(
    bronze_run_id,
    "LANDING_TO_BRONZE",
    "NB_03_Landing_To_Bronze",
    "Batch1",
    "BATCH",
    "RUNNING",
    bronze_run_start,
    None,
    17,
    0,
    0,
    None
)]

run_df = spark.createDataFrame(run_record, schema=run_schema)

run_df.write.format("delta").mode("append").saveAsTable(
    "operations.pipeline_run"
)

print("Bronze run initialized.")
print("Run ID:", bronze_run_id)

display(
    spark.table("operations.pipeline_run")
    .filter(F.col("run_id") == bronze_run_id)
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Verify the run record**

# CELL ********************

display(
    spark.table("operations.pipeline_run")
    .filter(
        F.col("run_id") ==
        "349da2cc-3e5f-4bd7-8394-f90b831a3c3a"
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Bronze Layer Transformation Contract
# 
# ### 1. Column Standardization
# 
# The Bronze layer will apply structural normalization while preserving the original source data.
# 
# | Column Group | Bronze Treatment |
# |---|---|
# | Business columns | Convert all business columns to `STRING`. |
# | XML nested fields | Flatten nested XML structures into individual columns. |
# | FINWIRE | Preserve `raw_record` as `STRING`. |
# | `_source_id` | Preserve source identifier. |
# | `_file_id` | Preserve file identifier. |
# | `_source_file_hash` | Preserve source file hash for lineage and traceability. |
# | `_batch_id` | Rename to `_batch`. |
# | `_source_file_name` | Rename to `_source_file`. |
# | `_ingestion_timestamp` | Rename to `_landing_ts`. |
# | `_ingest_ts` | Add a new timestamp representing Bronze ingestion time. |
# | `_run_id` | Add the current Bronze pipeline execution ID. |
# | `_record_id` | Generate a deterministic record identifier to support idempotent ingestion. |
# 
# ### 2. Bronze Layer Processing Principles
# 
# **Append-Oriented Storage**
# 
# - Bronze data will be retained as an append-oriented historical record of source data.
# - No business-level CDC merge, deduplication, or update operations will be performed in this layer.
# - Source records will be preserved, including legitimate duplicate records.
# 
# **Idempotent Ingestion**
# 
# - Retrying a failed file must not create duplicate Bronze records.
# - A deterministic `_record_id` will identify each source record.
# - An insert-only Delta `MERGE` will insert records that do not already exist.
# - Existing Bronze records will never be updated or deleted by this operation.
# 
# **Source-Level Delta Tables**
# 
# - Each logical source will have its own Delta table in the Bronze schema.
# - Example targets:
#   - `bronze.cash_transaction`
#   - `bronze.customer_mgmt`
#   - `bronze.finwire`
# - Bronze tables will be created only when corresponding source data is available.
# - Empty tables will not be created for sources that are absent from the current batch.
# 
# ### 3. Design Principle
# 
# The Bronze layer is responsible for preserving source data, standardizing its structure, and maintaining technical lineage.
# 
# Business transformations, data cleansing, type casting, CDC processing, and business-level deduplication will be handled in the Silver layer.
# 
# **Expected Outcome:** A queryable, source-aligned, append-oriented Bronze layer with consistent data types, complete technical lineage, and retry-safe ingestion.


# MARKDOWN ********************

# ## Inspect Landing Inventory
# 
# ### Objective
# Inspect the Landing inventory generated during the pre-ingestion validation phase.
# 
# ### Why is this required?
# The Bronze pipeline should be metadata-driven rather than dependent on hardcoded file paths, source names, or batch-specific assumptions.
# 
# Before implementing normalization, we must understand the available inventory columns and confirm that all eligible Landing files can be identified.
# 
# ### Expected Outcome
# A verified inventory containing the metadata required to locate, normalize, and route each Landing dataset to its corresponding Bronze Delta table.

# CELL ********************

print("Landing inventory columns:")
print(landing_inventory_df.columns)

print("\nLanding inventory schema:")
landing_inventory_df.printSchema()

print("\nLanding inventory sample:")
display(landing_inventory_df.limit(5))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 13 — Reconcile Landing Inventory and File Registry
# 
# ### Objective
# Reconcile the validated Landing inventory with the operational file registry to identify eligible files for Bronze processing.
# 
# ### Processing Logic
# 1. Join both datasets using `file_id`, `batch_id`, and `source_id`.
# 2. Confirm that Landing validation and RAW-to-Landing processing succeeded.
# 3. Confirm that the integrity check passed.
# 4. Select files with Bronze status `PENDING` or `FAILED`.
# 5. Exclude files already successfully processed in Bronze.
# 
# ### Expected Outcome
# A validated, metadata-driven execution inventory containing only files eligible for Bronze ingestion.
# 
# No source data is written or modified in this step.

# CELL ********************

from pyspark.sql import functions as F

# 1. Load authoritative file registry
registry_df = (
    spark.table("operations.file_registry")
    .select(
        "file_id",
        "batch_id",
        "source_id",
        "processing_status",
        "integrity_status",
        "bronze_status",
        "bronze_attempt_count"
    )
)

# 2. Check inventory uniqueness
inventory_duplicates = (
    landing_inventory_df
    .groupBy("file_id", "batch_id", "source_id")
    .count()
    .filter(F.col("count") > 1)
)

registry_duplicates = (
    registry_df
    .groupBy("file_id", "batch_id", "source_id")
    .count()
    .filter(F.col("count") > 1)
)

print("Inventory duplicate keys:", inventory_duplicates.count())
print("Registry duplicate keys:", registry_duplicates.count())

# 3. Reconcile Landing inventory with registry
reconciled_df = (
    landing_inventory_df.alias("l")
    .join(
        registry_df.alias("r"),
        on=["file_id", "batch_id", "source_id"],
        how="left"
    )
)

# 4. Identify eligible files
bronze_candidates_df = (
    reconciled_df
    .filter(
        (F.col("validation_status") == "PASS") &
        (F.col("processing_status") == "SUCCESS") &
        (F.col("integrity_status") == "PASS") &
        (F.col("bronze_status").isin("PENDING", "FAILED"))
    )
    .select(
        "file_id",
        "batch_id",
        "source_id",
        "file_name",
        "landing_path",
        "proposed_bronze_table",
        "landing_row_count",
        "bronze_status",
        "bronze_attempt_count"
    )
)

# 5. Report reconciliation results
print("Landing inventory records:", landing_inventory_df.count())
print("Bronze candidate files:", bronze_candidates_df.count())

print("\nCandidate files by target table:")
display(
    bronze_candidates_df
    .select(
        "source_id",
        "file_name",
        "proposed_bronze_table",
        "landing_row_count",
        "bronze_status"
    )
    .orderBy("proposed_bronze_table")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 14 — Reusable Bronze Normalization Framework
# 
# ### Objective
# Develop a reusable, metadata-driven normalization function for converting Landing datasets into the standardized Bronze schema.
# 
# ### Processing Logic
# 1. Read the Landing Parquet dataset using its registered path.
# 2. Recursively flatten nested structures, particularly Customer Management XML.
# 3. Convert all business attributes into STRING data types.
# 4. Preserve and standardize technical lineage columns.
# 5. Generate Bronze ingestion metadata, including execution ID and ingestion timestamp.
# 6. Generate deterministic record identifiers that preserve legitimate duplicate source records.
# 
# ### Design Considerations
# - Source-specific file paths and table names must come from the execution inventory.
# - Business attributes must remain unmodified apart from type normalization and structural flattening.
# - FINWIRE records must retain their original raw text.
# - Identical source records must not be collapsed.
# - No Delta tables are created or modified in this step.
# 
# ### Expected Outcome
# A reusable transformation function that produces a consistent Bronze DataFrame for every supported source format.


# MARKDOWN ********************

# ## Step 14A — Implement Bronze Normalization Function
# 
# ### Objective
# Create a reusable PySpark function that converts any validated Landing dataset into the standardized Bronze schema.
# 
# ### Transformation Logic
# 
# 1. Read the Landing Parquet dataset.
# 2. Recursively flatten nested STRUCT columns.
# 3. Convert all business attributes to STRING.
# 4. Standardize Landing lineage columns:
#    - `_batch_id` → `_batch`
#    - `_source_file_name` → `_source_file`
#    - `_ingestion_timestamp` → `_landing_ts`
# 5. Preserve `_source_id`, `_file_id`, and `_source_file_hash`.
# 6. Generate a deterministic `_record_id` using source-file identity, business-record content, and duplicate occurrence number.
# 7. Add `_ingest_ts` and `_run_id`.
# 
# ### Idempotency Strategy
# Identical business records within the same file are assigned distinct occurrence numbers. This preserves their original multiplicity while ensuring that rerunning the same file generates the same set of record IDs.
# 
# ### Expected Outcome
# A reusable normalization function that produces a standardized DataFrame without modifying Landing data or writing to Bronze.


# CELL ********************

from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window


# ---------------------------------------------------------
# 1. Recursively flatten nested STRUCT columns
# ---------------------------------------------------------

def flatten_struct_columns(df):

    def quote_path(path):
        return ".".join(f"`{part}`" for part in path)

    expressions = []

    def collect_leaf_fields(schema, parent_path=None):

        if parent_path is None:
            parent_path = []

        for field in schema.fields:

            current_path = parent_path + [field.name]
            data_type = field.dataType

            if isinstance(data_type, T.StructType):

                collect_leaf_fields(data_type, current_path)

            elif isinstance(data_type, (T.ArrayType, T.MapType)):

                raise ValueError(
                    f"Unsupported complex type: "
                    f"{quote_path(current_path)} "
                    f"({data_type.simpleString()})"
                )

            else:

                output_name = "__".join(current_path)

                expressions.append(
                    F.col(quote_path(current_path)).alias(output_name)
                )

    collect_leaf_fields(df.schema)

    output_names = [expr._jc.toString() for expr in []]  # No-op

    return df.select(*expressions)


# ---------------------------------------------------------
# 2. Bronze normalization function
# ---------------------------------------------------------

def normalize_landing_to_bronze(file_row):

    landing_path = file_row["landing_path"]

    # Read Landing Parquet
    df = spark.read.parquet(landing_path)

    # Flatten nested XML structures
    df = flatten_struct_columns(df)

    # Required Landing lineage columns
    required_lineage = [
        "_source_id",
        "_batch_id",
        "_source_file_name",
        "_file_id",
        "_source_file_hash",
        "_ingestion_timestamp"
    ]

    missing_columns = [
        column_name
        for column_name in required_lineage
        if column_name not in df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"Missing Landing lineage columns: {missing_columns}"
        )

    # Standardize lineage names
    df = (
        df
        .withColumnRenamed("_batch_id", "_batch")
        .withColumnRenamed("_source_file_name", "_source_file")
        .withColumnRenamed("_ingestion_timestamp", "_landing_ts")
    )

    # Validate file identity against execution inventory
    expected_metadata = {
        "_file_id": file_row["file_id"],
        "_source_id": file_row["source_id"],
        "_source_file": file_row["file_name"],
        "_batch": file_row["batch_id"]
    }

    for column_name, expected_value in expected_metadata.items():

        mismatch_count = (
            df.filter(
                F.col(column_name) != F.lit(expected_value)
            )
            .limit(1)
            .count()
        )

        if mismatch_count > 0:
            raise ValueError(
                f"Landing metadata mismatch for {column_name}: "
                f"expected {expected_value}"
            )

    # Identify business columns
    technical_columns = [
        "_source_id",
        "_batch",
        "_source_file",
        "_file_id",
        "_source_file_hash",
        "_landing_ts"
    ]

    business_columns = [
        column_name
        for column_name in df.columns
        if column_name not in technical_columns
    ]

    if not business_columns:
        raise ValueError(
            f"No business columns found for {file_row['source_id']}"
        )

    # Convert all business attributes to STRING
    for column_name in business_columns:

        df = df.withColumn(
            column_name,
            F.col(column_name).cast("string")
        )

    # Deterministic hash of business-record content
    business_struct = F.struct(
        *[
            F.col(f"`{column_name}`").alias(column_name)
            for column_name in business_columns
        ]
    )

    df = df.withColumn(
        "_row_hash",
        F.sha2(
            F.to_json(
                business_struct,
                options={"ignoreNullFields": "false"}
            ),
            256
        )
    )

    # Assign occurrence numbers to identical records
    occurrence_window = (
        Window
        .partitionBy(
            "_file_id",
            "_source_file_hash",
            "_row_hash"
        )
        .orderBy(F.lit(1))
    )

    df = df.withColumn(
        "_duplicate_occurrence",
        F.row_number().over(occurrence_window)
    )

    # Generate deterministic record ID
    record_identity = F.struct(
        F.col("_file_id"),
        F.col("_source_file_hash"),
        F.col("_row_hash"),
        F.col("_duplicate_occurrence")
    )

    df = df.withColumn(
        "_record_id",
        F.sha2(F.to_json(record_identity), 256)
    )

    # Add Bronze audit columns
    df = (
        df
        .withColumn("_ingest_ts", F.current_timestamp())
        .withColumn("_run_id", F.lit(bronze_run_id))
        .drop("_row_hash", "_duplicate_occurrence")
    )

    return df

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 14B — Validate Bronze Normalization
# 
# ### Objective
# Execute the normalization function against every eligible Landing file without writing any data to Bronze.
# 
# ### Validation Rules
# - Normalized row count must match the Landing inventory row count.
# - All business columns must have STRING data types.
# - Required lineage and audit columns must exist.
# - Every normalized DataFrame must be successfully constructed.
# 
# ### Expected Outcome
# 17 successful normalization tests, zero failures, and a total normalized record count matching the Landing inventory total.
# 
# No Bronze Delta tables are created or modified.

# CELL ********************

normalization_results = []
normalized_dfs = {}

required_bronze_columns = {
    "_source_id",
    "_batch",
    "_source_file",
    "_file_id",
    "_source_file_hash",
    "_landing_ts",
    "_ingest_ts",
    "_run_id",
    "_record_id"
}

for file_row in bronze_candidates_df.collect():

    source_id = file_row["source_id"]
    file_name = file_row["file_name"]

    try:

        normalized_df = normalize_landing_to_bronze(file_row)

        # Validate row count
        actual_rows = normalized_df.count()
        expected_rows = file_row["landing_row_count"]

        if actual_rows != expected_rows:
            raise ValueError(
                f"Row count mismatch: expected={expected_rows}, "
                f"actual={actual_rows}"
            )

        # Validate required technical columns
        missing_columns = (
            required_bronze_columns - set(normalized_df.columns)
        )

        if missing_columns:
            raise ValueError(
                f"Missing Bronze columns: {sorted(missing_columns)}"
            )

        # Validate business columns are STRING
        technical_columns = required_bronze_columns

        non_string_columns = [
            field.name
            for field in normalized_df.schema.fields
            if field.name not in technical_columns
            and not isinstance(field.dataType, T.StringType)
        ]

        if non_string_columns:
            raise ValueError(
                f"Non-string business columns: {non_string_columns}"
            )

        normalized_dfs[source_id] = normalized_df

        normalization_results.append((
            source_id,
            file_name,
            expected_rows,
            actual_rows,
            "PASS",
            None
        ))

    except Exception as e:

        normalization_results.append((
            source_id,
            file_name,
            file_row["landing_row_count"],
            None,
            "FAIL",
            str(e)[:2000]
        ))


# Create explicit result schema
results_schema = T.StructType([
    T.StructField("source_id", T.StringType(), True),
    T.StructField("file_name", T.StringType(), True),
    T.StructField("expected_rows", T.LongType(), True),
    T.StructField("actual_rows", T.LongType(), True),
    T.StructField("status", T.StringType(), True),
    T.StructField("error_detail", T.StringType(), True)
])

results_df = spark.createDataFrame(
    normalization_results,
    schema=results_schema
)

print("========== BRONZE NORMALIZATION RESULTS ==========")

display(
    results_df.orderBy("source_id")
)

print("Files tested:", results_df.count())

print(
    "Passed:",
    results_df.filter(F.col("status") == "PASS").count()
)

print(
    "Failed:",
    results_df.filter(F.col("status") == "FAIL").count()
)

print(
    "Total normalized rows:",
    results_df
    .filter(F.col("status") == "PASS")
    .agg(F.sum("actual_rows"))
    .first()[0]
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Step 15 — Validate Bronze record identity

# CELL ********************

from pyspark.sql import functions as F

identity_results = []

for source_id, df in normalized_dfs.items():

    total_rows = df.count()

    null_record_ids = (
        df.filter(
            F.col("_record_id").isNull()
        ).count()
    )

    distinct_record_ids = (
        df.select("_record_id")
          .distinct()
          .count()
    )

    duplicate_record_ids = total_rows - distinct_record_ids

    identity_results.append((
        source_id,
        total_rows,
        null_record_ids,
        distinct_record_ids,
        duplicate_record_ids,
        "PASS" if (
            null_record_ids == 0
            and duplicate_record_ids == 0
        ) else "FAIL"
    ))

identity_schema = T.StructType([
    T.StructField("source_id", T.StringType(), False),
    T.StructField("total_rows", T.LongType(), False),
    T.StructField("null_record_ids", T.LongType(), False),
    T.StructField("distinct_record_ids", T.LongType(), False),
    T.StructField("duplicate_record_ids", T.LongType(), False),
    T.StructField("status", T.StringType(), False)
])

identity_results_df = spark.createDataFrame(
    identity_results,
    schema=identity_schema
)

display(identity_results_df.orderBy("source_id"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Validate Bronze technical columns**

# CELL ********************

required_bronze_columns = {
    "_source_id",
    "_batch",
    "_source_file",
    "_file_id",
    "_source_file_hash",
    "_landing_ts",
    "_record_id",
    "_ingest_ts",
    "_run_id"
}

technical_timestamp_columns = {
    "_landing_ts",
    "_ingest_ts"
}

contract_results = []

for source_id, df in normalized_dfs.items():

    actual_columns = set(df.columns)

    missing_columns = sorted(
        required_bronze_columns - actual_columns
    )

    invalid_business_types = [
        field.name
        for field in df.schema.fields
        if field.name not in required_bronze_columns
        and not isinstance(field.dataType, T.StringType)
    ]

    invalid_timestamp_types = [
        field.name
        for field in df.schema.fields
        if field.name in technical_timestamp_columns
        and not isinstance(field.dataType, T.TimestampType)
    ]

    status = (
        "PASS"
        if not missing_columns
        and not invalid_business_types
        and not invalid_timestamp_types
        else "FAIL"
    )

    contract_results.append((
        source_id,
        len(df.columns),
        len(missing_columns),
        len(invalid_business_types),
        len(invalid_timestamp_types),
        status
    ))

contract_schema = T.StructType([
    T.StructField("source_id", T.StringType(), False),
    T.StructField("total_columns", T.IntegerType(), False),
    T.StructField("missing_columns", T.IntegerType(), False),
    T.StructField("invalid_business_types", T.IntegerType(), False),
    T.StructField("invalid_timestamp_types", T.IntegerType(), False),
    T.StructField("status", T.StringType(), False)
])

contract_results_df = spark.createDataFrame(
    contract_results,
    schema=contract_schema
)

display(contract_results_df.orderBy("source_id"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Prepare Bronze target-table mapping**
# Before writing, we need to establish exactly where each source will be stored.
# 
# Architecture decision
# - One Delta table per logical source.
# - All tables stored under the existing bronze schema.
# - Partition by _batch.
# - Preserve all business fields as STRING.
# - Use _record_id as the idempotency key.
# - Use insert-only MERGE for safe retries. No updates or deletes to existing Bronze records.

# CELL ********************

from pyspark.sql import functions as F

bronze_target_mapping_df = (
    bronze_candidates_df
    .select(
        "source_id",
        "file_name",
        "batch_id",
        "proposed_bronze_table",
        "landing_row_count"
    )
    .withColumn(
        "target_table",
        F.concat(
            F.lit("bronze."),
            F.col("proposed_bronze_table")
        )
    )
)

# Validate target table uniqueness
duplicate_targets = (
    bronze_target_mapping_df
    .groupBy("target_table")
    .count()
    .filter(F.col("count") > 1)
)

# Validate source mapping uniqueness
duplicate_sources = (
    bronze_target_mapping_df
    .groupBy("source_id", "batch_id")
    .count()
    .filter(F.col("count") > 1)
)

print(
    "Duplicate targets:",
    duplicate_targets.count()
)

print(
    "Duplicate source mappings:",
    duplicate_sources.count()
)

print(
    "Total target mappings:",
    bronze_target_mapping_df.count()
)

display(
    bronze_target_mapping_df.orderBy("source_id")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Finalize Bronze write strategy**
# 
# We will use insert-only Delta MERGE instead of ordinary append.
# 
# Consider this failure scenario:
# 1. Notebook writes 200 records into bronze.cash_transaction.
# 2. Notebook crashes before updating file_registry.
# 3. The next execution sees the file as pending or failed.
# 4. An ordinary append would write those 200 records again.
# 5. An insert-only MERGE checks _record_id and inserts only records that do not already exist.

# MARKDOWN ********************

# ### **Inspect existing Bronze tables**

# CELL ********************

existing_bronze_tables = {
    row["tableName"]
    for row in spark.sql("SHOW TABLES IN bronze").collect()
}

print("Existing Bronze tables:")
for table_name in sorted(existing_bronze_tables):
    print(table_name)

print("Existing table count:", len(existing_bronze_tables))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Step 18B — Create Bronze Delta tables**
# Architecture decision
# 
# Each table will:
# - Be created from its corresponding normalized DataFrame.
# - Preserve business columns as STRING.
# - Preserve technical columns and their data types.
# - Use Delta format.
# - Be partitioned by _batch.
# - Initially contain zero records.


# CELL ********************

created_tables = []

for row in bronze_target_mapping_df.collect():

    source_id = row["source_id"]
    target_table = row["target_table"]

    normalized_df = normalized_dfs[source_id]

    if target_table.split(".")[1] in existing_bronze_tables:
        print(f"SKIPPED | {target_table} | Already exists")
        continue

    (
        normalized_df.limit(0)
        .write
        .format("delta")
        .mode("errorifexists")
        .partitionBy("_batch")
        .saveAsTable(target_table)
    )

    created_tables.append(target_table)

    print(f"CREATED | {target_table}")

print("Tables created:", len(created_tables))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Verify table creation**

# CELL ********************

bronze_tables_after_creation = {
    row["tableName"]
    for row in spark.sql("SHOW TABLES IN bronze").collect()
}

print("Bronze tables:", len(bronze_tables_after_creation))

for row in bronze_target_mapping_df.collect():

    table_name = row["proposed_bronze_table"]
    full_table_name = f"bronze.{table_name}"

    if table_name not in bronze_tables_after_creation:
        print(f"FAIL | {full_table_name} | Table missing")
        continue

    row_count = spark.table(full_table_name).count()

    print(
        f"{'PASS' if row_count == 0 else 'FAIL'}"
        f" | {full_table_name}"
        f" | Rows: {row_count}"
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Step 19 — Verify Bronze table schemas and partitioning**
# 
# Validate:
# 1. All normalized columns exist in the corresponding Bronze table.
# 2. Column data types match.
# 3. _batch is the partition column.
# 4. _record_id exists as the record identity key.

# CELL ********************

from pyspark.sql import functions as F

schema_validation_results = []

for row in bronze_target_mapping_df.collect():

    source_id = row["source_id"]
    table_name = row["target_table"]

    expected_df = normalized_dfs[source_id]
    actual_df = spark.table(table_name)

    expected_schema = {
        field.name: field.dataType.simpleString()
        for field in expected_df.schema.fields
    }

    actual_schema = {
        field.name: field.dataType.simpleString()
        for field in actual_df.schema.fields
    }

    missing_columns = sorted(
        set(expected_schema) - set(actual_schema)
    )

    extra_columns = sorted(
        set(actual_schema) - set(expected_schema)
    )

    type_mismatches = [
        column
        for column in expected_schema
        if column in actual_schema
        and expected_schema[column] != actual_schema[column]
    ]

    detail = spark.sql(
        f"DESCRIBE DETAIL {table_name}"
    ).first()

    partition_columns = detail["partitionColumns"]

    partition_valid = partition_columns == ["_batch"]

    identity_valid = "_record_id" in actual_schema

    status = (
        "PASS"
        if not missing_columns
        and not extra_columns
        and not type_mismatches
        and partition_valid
        and identity_valid
        else "FAIL"
    )

    schema_validation_results.append((
        source_id,
        table_name,
        len(missing_columns),
        len(extra_columns),
        len(type_mismatches),
        partition_valid,
        identity_valid,
        status
    ))

schema_validation_schema = T.StructType([
    T.StructField("source_id", T.StringType(), False),
    T.StructField("target_table", T.StringType(), False),
    T.StructField("missing_columns", T.IntegerType(), False),
    T.StructField("extra_columns", T.IntegerType(), False),
    T.StructField("type_mismatches", T.IntegerType(), False),
    T.StructField("partition_valid", T.BooleanType(), False),
    T.StructField("record_id_valid", T.BooleanType(), False),
    T.StructField("status", T.StringType(), False)
])

schema_validation_df = spark.createDataFrame(
    schema_validation_results,
    schema=schema_validation_schema
)

display(schema_validation_df.orderBy("source_id"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Prepare controlled Bronze ingestion**
# 
# Ingestion design
# 1. Read eligible files
# 
# Only files with:
# - processing_status = SUCCESS
# - integrity_status = PASS
# - bronze_status = PENDING or FAILED
# 
# 2. Insert records
# 
# Use _record_id as the matching key.
# - Existing record ID → skip.
# - New record ID → insert.
# - Never update or delete existing Bronze records.
# 
# 3. Update file registry
# 
# After a successful Delta write:
# - bronze_status = SUCCESS
# - Store rows written.
# - Store target table and run ID.
# - Update attempt count and timestamp.
# 
# 4. Update pipeline run
# 
# Record total successful files, failed files, and completion status.
# 
# 
# Important distinction: rows written vs rows processed
# For accurate auditing, we should track:
# - rows_processed: records read from Landing.
# - rows_inserted: genuinely new records inserted into Bronze.
# - rows_skipped: records already present due to a previous attempt.


# MARKDOWN ********************

# ### **Step 20A — Confirm the current execution state**
# Before we implement writes, run this read-only verification.
# 
# Markdown cell — Objective
# 
# Confirm the existing pipeline run is still available and identify the current registry state. We will reuse the existing run ID rather than create another run.
# 


# CELL ********************

print("Current Bronze run ID:", bronze_run_id)

display(
    spark.table("operations.pipeline_run")
    .filter(F.col("run_id") == bronze_run_id)
)

display(
    spark.table("operations.file_registry")
    .filter(F.col("batch_id") == "Batch1")
    .groupBy("bronze_status")
    .count()
    .orderBy("bronze_status")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Verify the write configuration**

# CELL ********************

from pyspark.sql import functions as F

write_precheck_results = []

for row in bronze_target_mapping_df.collect():

    source_id = row["source_id"]
    target_table = row["target_table"]

    df = normalized_dfs[source_id]

    table_exists = spark.catalog.tableExists(target_table)

    required_columns = {
        "_record_id",
        "_source_id",
        "_file_id",
        "_source_file_hash",
        "_batch",
        "_source_file",
        "_landing_ts",
        "_ingest_ts",
        "_run_id"
    }

    missing_columns = required_columns - set(df.columns)

    run_ids = [
        r["_run_id"]
        for r in df.select("_run_id").distinct().collect()
    ]

    status = (
        "PASS"
        if table_exists
        and not missing_columns
        and run_ids == [bronze_run_id]
        else "FAIL"
    )

    write_precheck_results.append((
        source_id,
        target_table,
        df.count(),
        table_exists,
        ",".join(sorted(missing_columns)),
        ",".join(run_ids),
        status
    ))

for result in write_precheck_results:
    print(result)

failed_prechecks = [
    result for result in write_precheck_results
    if result[-1] != "PASS"
]

print("\nTotal targets:", len(write_precheck_results))
print("Passed:", len(write_precheck_results) - len(failed_prechecks))
print("Failed:", len(failed_prechecks))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Execute the Bronze write**
# 
# Write normalized Landing data into the corresponding Bronze Delta tables.

# CELL ********************

from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql import types as T

# Safely escape SQL string literals
def sql_literal(value):
    return "'" + str(value).replace("'", "''") + "'"


# Build source-to-target mapping
target_mapping = {
    row["source_id"]: row["target_table"]
    for row in bronze_target_mapping_df.collect()
}

# Collect eligible files
files_to_process = eligible_files_df.collect()

# Store execution results
bronze_execution_results = []

for file_row in files_to_process:

    source_id = file_row["source_id"]
    file_name = file_row["file_name"]
    batch_id = file_row["batch_id"]
    file_id = file_row["file_id"]

    target_table = target_mapping.get(source_id)

    try:

        if target_table is None:
            raise ValueError(
                f"No Bronze target found for {source_id}"
            )

        source_df = normalized_dfs[source_id]

        # Recheck registry status to avoid overwriting completed files
        registry_row = (
            spark.table("operations.file_registry")
            .filter(
                (F.col("file_id") == file_id) &
                (F.col("batch_id") == batch_id)
            )
            .select("bronze_status")
            .first()
        )

        if registry_row is None:
            raise ValueError(
                f"File registry record not found: {file_id}"
            )

        if registry_row["bronze_status"] == "SUCCESS":

            print(f"SKIPPED | {file_name} | Already successful")
            continue

        # Mark file RUNNING and increment attempt count
        spark.sql(f"""
            UPDATE operations.file_registry
            SET
                bronze_status = 'RUNNING',
                bronze_attempt_count =
                    COALESCE(bronze_attempt_count, 0) + 1,
                bronze_target_table = {sql_literal(target_table)},
                bronze_error_detail = NULL,
                bronze_last_updated_at = current_timestamp()
            WHERE file_id = {sql_literal(file_id)}
              AND batch_id = {sql_literal(batch_id)}
        """)

        # Validate source record identity
        source_count = source_df.count()

        distinct_record_count = (
            source_df.select("_record_id")
            .distinct()
            .count()
        )

        if source_count != distinct_record_count:
            raise ValueError(
                f"Duplicate _record_id detected in {source_id}"
            )

        if source_df.filter(
            F.col("_record_id").isNull()
        ).limit(1).count() > 0:
            raise ValueError(
                f"Null _record_id detected in {source_id}"
            )

        # Count target before MERGE
        target_delta = DeltaTable.forName(
            spark, target_table
        )

        rows_before = spark.table(target_table).count()

        # Insert-only MERGE: no UPDATE or DELETE operations
        (
            target_delta.alias("target")
            .merge(
                source_df.alias("source"),
                "target._record_id = source._record_id"
            )
            .whenNotMatchedInsertAll()
            .execute()
        )

        # Verify committed target row count
        rows_after = spark.table(target_table).count()

        inserted_rows = rows_after - rows_before

        if inserted_rows < 0 or inserted_rows > source_count:
            raise ValueError(
                f"Unexpected target row-count change for {source_id}"
            )

        # Mark file SUCCESS
        spark.sql(f"""
            UPDATE operations.file_registry
            SET
                bronze_status = 'SUCCESS',
                bronze_rows_written = {inserted_rows},
                bronze_target_table = {sql_literal(target_table)},
                bronze_last_successful_run_id =
                    {sql_literal(bronze_run_id)},
                bronze_error_detail = NULL,
                bronze_last_updated_at = current_timestamp()
            WHERE file_id = {sql_literal(file_id)}
              AND batch_id = {sql_literal(batch_id)}
        """)

        bronze_execution_results.append((
            source_id,
            file_name,
            target_table,
            source_count,
            inserted_rows,
            "SUCCESS",
            None
        ))

        print(
            f"SUCCESS | {file_name} | "
            f"Source: {source_count} | Inserted: {inserted_rows}"
        )

    except Exception as e:

        error_message = str(e)[:4000]

        # Record failure for this file
        try:
            spark.sql(f"""
                UPDATE operations.file_registry
                SET
                    bronze_status = 'FAILED',
                    bronze_target_table =
                        {sql_literal(target_table or '')},
                    bronze_error_detail =
                        {sql_literal(error_message)},
                    bronze_last_updated_at = current_timestamp()
                WHERE file_id = {sql_literal(file_id)}
                  AND batch_id = {sql_literal(batch_id)}
            """)
        except Exception as registry_error:
            print(
                f"REGISTRY UPDATE FAILED | {file_name} | "
                f"{str(registry_error)[:1000]}"
            )

        bronze_execution_results.append((
            source_id,
            file_name,
            target_table or "",
            0,
            0,
            "FAILED",
            error_message
        ))

        print(f"FAILED | {file_name} | {error_message}")


# Create an explicitly typed execution summary
result_schema = T.StructType([
    T.StructField("source_id", T.StringType(), False),
    T.StructField("file_name", T.StringType(), False),
    T.StructField("target_table", T.StringType(), False),
    T.StructField("source_rows", T.LongType(), False),
    T.StructField("inserted_rows", T.LongType(), False),
    T.StructField("status", T.StringType(), False),
    T.StructField("error_detail", T.StringType(), True)
])

bronze_results_df = spark.createDataFrame(
    bronze_execution_results,
    schema=result_schema
)

display(bronze_results_df)

print("Files processed:", len(bronze_execution_results))
print(
    "Successful:",
    sum(1 for r in bronze_execution_results if r[5] == "SUCCESS")
)
print(
    "Failed:",
    sum(1 for r in bronze_execution_results if r[5] == "FAILED")
)
print(
    "Total newly inserted rows:",
    sum(r[4] for r in bronze_execution_results)
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Verify committed Bronze data**

# CELL ********************

from pyspark.sql import functions as F
from pyspark.sql import types as T

verification_results = []

for row in bronze_target_mapping_df.collect():

    source_id = row["source_id"]
    target_table = row["target_table"]

    expected_rows = int(row["landing_row_count"])

    bronze_df = spark.table(target_table)

    actual_rows = bronze_df.count()

    distinct_ids = (
        bronze_df.select("_record_id")
        .distinct()
        .count()
    )

    null_ids = (
        bronze_df
        .filter(F.col("_record_id").isNull())
        .count()
    )

    matching_run_rows = (
        bronze_df
        .filter(F.col("_run_id") == bronze_run_id)
        .count()
    )

    status = (
        "PASS"
        if actual_rows == expected_rows
        and distinct_ids == actual_rows
        and null_ids == 0
        and matching_run_rows == expected_rows
        else "FAIL"
    )

    verification_results.append((
        source_id,
        target_table,
        expected_rows,
        actual_rows,
        distinct_ids,
        null_ids,
        matching_run_rows,
        status
    ))


verification_schema = T.StructType([
    T.StructField("source_id", T.StringType(), False),
    T.StructField("target_table", T.StringType(), False),
    T.StructField("landing_rows", T.LongType(), False),
    T.StructField("bronze_rows", T.LongType(), False),
    T.StructField("distinct_record_ids", T.LongType(), False),
    T.StructField("null_record_ids", T.LongType(), False),
    T.StructField("current_run_rows", T.LongType(), False),
    T.StructField("verification_status", T.StringType(), False)
])

bronze_verification_df = spark.createDataFrame(
    verification_results,
    schema=verification_schema
)

display(
    bronze_verification_df.orderBy("source_id")
)

# Verify file registry
registry_verification_df = (
    spark.table("operations.file_registry")
    .filter(F.col("batch_id") == "Batch1")
    .filter(F.col("processing_status") == "SUCCESS")
    .filter(F.col("integrity_status") == "PASS")
    .select(
        "source_id",
        "file_name",
        "bronze_status",
        "bronze_rows_written",
        "bronze_target_table",
        "bronze_last_successful_run_id"
    )
)

display(registry_verification_df.orderBy("source_id"))

# Overall verification metrics
print("========== BRONZE VERIFICATION ==========")

print("Tables checked:", len(verification_results))

print(
    "Tables passed:",
    sum(1 for r in verification_results if r[-1] == "PASS")
)

print(
    "Tables failed:",
    sum(1 for r in verification_results if r[-1] == "FAIL")
)

print(
    "Total Bronze rows:",
    sum(r[3] for r in verification_results)
)

print(
    "Total distinct record IDs:",
    sum(r[4] for r in verification_results)
)

print(
    "Total null record IDs:",
    sum(r[5] for r in verification_results)
)

print(
    "Total current-run rows:",
    sum(r[6] for r in verification_results)
)

print(
    "Registry successful files:",
    registry_verification_df
    .filter(F.col("bronze_status") == "SUCCESS")
    .count()
)

print(
    "Registry failed files:",
    registry_verification_df
    .filter(F.col("bronze_status") == "FAILED")
    .count()
)

print(
    "Registry inserted rows:",
    registry_verification_df
    .agg(F.sum("bronze_rows_written").alias("total"))
    .first()["total"]
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### **Finalize the Bronze pipeline execution**
# 
# Now that all 17 files have passed independent verification, we can finalize the authoritative pipeline execution record.
# 
# This updates the run-level audit table, operations.pipeline_run.

# CELL ********************

spark.sql(f"""
UPDATE operations.pipeline_run
SET
    run_status = 'SUCCESS',
    end_time = current_timestamp(),
    files_discovered = 17,
    files_processed = 17,
    files_failed = 0,
    error_detail = NULL
WHERE run_id = '{bronze_run_id}'
  AND run_status = 'RUNNING'
""")

display(
    spark.table("operations.pipeline_run")
    .filter(F.col("run_id") == bronze_run_id)
    .select(
        "run_id",
        "pipeline_name",
        "notebook_name",
        "batch_id",
        "execution_mode",
        "run_status",
        "start_time",
        "end_time",
        "files_discovered",
        "files_processed",
        "files_failed",
        "error_detail"
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
