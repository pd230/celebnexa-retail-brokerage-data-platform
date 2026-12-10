# Platform architecture

## 1. Purpose

This document describes the logical architecture for the CelebNexa Retail Brokerage Data Platform.

The platform is designed to move source data from ADLS Gen2 into curated analytical tables while preserving traceability, data quality, and the ability to recover and reprocess data.

## 2. Source domains

The challenge groups its 19 source files into seven domains:

1. Control
2. Cross-Domain Reference
3. Market
4. HR/Broker
5. Customer
6. Account
7. Trade

The challenge organizes source delivery into three batches. Batch 1 represents the initial/historical delivery, while Batches 2 and 3 contain incremental or refreshed data patterns depending on the source.

## 3. Logical layers

| Layer | Technology / format | Responsibility |
|---|---|---|
| RAW | ADLS Gen2 files | Preserve source files as received. |
| LANDING | Parquet | Capture readable source data with ingestion metadata. |
| BRONZE | Delta | Preserve source-oriented history; challenge contract specifies all-string columns and append behavior. |
| SILVER | Delta | Apply data types, standardization, deduplication, and source-specific CDC handling. |
| STAGING | Delta | Hold intermediate processing results for specialized patterns. |
| GOLD | Delta | Publish analytics-ready dimensions and facts. |

### Supporting schemas

- `operations`: run history, audit records, integrity results, and operational metadata.
- `checkpoint`: stage-level progress and recovery information.
- `quarantine`: rejected records and diagnostic reasons.
- `published`: consumer-facing views or controlled publication layer.
- `semantics`: precomputed analytical structures where required.

## 4. Logical data flow

```text
ADLS Gen2 RAW
    |
    v
Integrity validation
    |
    v
LANDING (Parquet)
    |
    v
BRONZE (Delta)
    |
    +--------------------------+
    |                          |
    v                          v
SILVER (Delta)             STAGING (Delta)
    |                          |
    +-------------+------------+
                  |
                  v
             GOLD (Delta)
                  |
                  v
        Semantic model / Power BI
```

Not every source follows an identical path. Source-specific parsing and CDC patterns determine whether staging is required and whether Gold consumes Silver or a designated staging result.

## 5. Integrity gate

The challenge requires the pipeline to validate the raw batches before ingestion. For each batch, the runtime process reads the pre-generated manifest and compares:

- File count.
- Total file size in bytes.
- MD5 of the alphabetically sorted `filename:size` metadata lines.

The results are recorded in `operations.integrity_check` with the run identifier and check timestamp.

The challenge document has conflicting statements about whether a failed check is warning-only or blocks the pipeline. The implementation should make one explicit policy decision. The recommended project policy is **fail closed**: record the result, then stop ingestion if a required batch fails.

This metadata-based check does not prove byte-for-byte content integrity. A separate content hash would be needed for that stronger guarantee.

## 6. Data modelling target

The challenge target is:

- 16 Gold dimension and fact tables.
- Five Silver reference lookups.

The detailed table definitions, source-to-target mappings, transformation rules, and expected row counts should be maintained against the challenge specification and implementation validation results. Do not invent expected counts where the challenge does not provide them.

## 7. Operational design principles

The project aims to apply these engineering principles as implementation progresses:

- Keep raw source data unchanged.
- Make ingestion traceable to batch, source file, and pipeline run.
- Separate source preservation from business transformation.
- Make retries safe and avoid duplicate writes.
- Advance incremental watermarks only after successful target commits.
- Record rejected data with actionable reasons.
- Validate row counts, keys, and business rules between layers.
- Keep secrets outside Git.
- Separate development, testing, and production configurations.

These are project engineering principles; they should not be confused with requirements explicitly stated in every section of the challenge.
