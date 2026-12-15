# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# Responsibilities of NB_03
# 1. Read eligible files from the Landing layer.
# 2. Identify source metadata and target Bronze tables dynamically.
# 3. Convert all source/business columns to STRING.
# 4. Preserve source lineage.
# 5. Add the required Bronze audit columns.
# 6. Write data into Delta tables.
# 7. Handle retries without creating duplicate records.
# 8. Update operations.file_registry only after successful ingestion.
# 9. Record execution details in operations.pipeline_run.
