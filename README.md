# CelebNexa – Retail Brokerage Data Platform

An end-to-end data engineering project built with Microsoft Fabric, Azure Data Lake Storage Gen2, Delta Lake, and GitHub.

## Project overview

CelebNexa implements a layered data platform for a fictional retail brokerage scenario. The project is based on the PWG 3.0 Data Pipeline Challenge, Problem Statement version 2, and uses a development-scale synthetic dataset for implementation and demonstration.

The challenge describes 19 raw source files across seven domains:

- Control
- Cross-Domain Reference
- Market
- HR/Broker
- Customer
- Account
- Trade

The challenge target is an analytics-ready Gold layer containing 16 dimension and fact tables, together with five Silver reference lookups.

> **Dataset note:** The data used in this implementation is synthetic and development-scale. It is not the original full-volume challenge dataset and must not be represented as production or customer data.

## Objectives

- Establish a traceable raw-data ingestion process.
- Validate incoming batch completeness before ingestion.
- Implement a medallion-style data architecture.
- Preserve source history in Bronze and apply cleansing and business rules in Silver.
- Build analytics-ready dimensions and facts in Gold.
- Support incremental processing, data quality checks, auditability, and recovery.
- Maintain source code and Fabric workspace definitions through Git.

## High-level architecture

```text
Synthetic source files
        |
        v
Azure Data Lake Storage Gen2 (RAW)
        |
        v
Raw-zone integrity validation
        |
        v
LANDING (Parquet capture)
        |
        v
BRONZE (Delta, source-oriented, append-only)
        |
        +--------------------+
        |                    |
        v                    v
SILVER (typed, cleansed)  STAGING (intermediate processing)
        |                    |
        +----------+---------+
                   |
                   v
             GOLD (Delta)
          Dimensions and Facts
                   |
                   v
       Semantic model / Power BI
```

The `operations`, `checkpoint`, `quarantine`, `published`, and `semantics` schemas support operational control, recovery, rejected records, consumer access, and analytical serving.

The diagram is a logical overview. The implementation may evolve as individual source patterns are developed.

## Technology stack

| Area | Technology |
|---|---|
| Cloud storage | Azure Data Lake Storage Gen2 |
| Data engineering | Microsoft Fabric |
| Processing | Fabric notebooks / Apache Spark |
| Storage format | Parquet and Delta Lake |
| Orchestration | Microsoft Fabric Data Factory |
| Source control | GitHub |
| Analytics | Power BI |

## Repository layout

```text
fabric/                 Fabric-managed workspace items
data/manifests/         Expected batch integrity manifests
data/samples/           Documentation for optional small samples
scripts/                Supporting Python utilities
docs/                   Architecture and development documentation
```

Raw source data is stored in ADLS Gen2 and is intentionally excluded from Git.

## Raw-zone integrity validation

Before ingestion, the pipeline reads the expected manifest for each batch and compares it with the files present in ADLS.

The challenge specifies these checks:

- `FILE_COUNT`: number of files in the batch.
- `TOTAL_SIZE`: total file size in bytes.
- `FILE_HASH`: MD5 digest of the sorted `filename:size` metadata list.

**Important:** Despite the `.sha256` filename suffix, this challenge's `FILE_HASH` is an MD5 metadata fingerprint. It is not a SHA-256 digest and does not verify every file's content bytes.

The pipeline must read the expected manifests during validation. The manifest-generation utility is a dataset-preparation utility; it must not be used by the runtime integrity-check process to replace expected values.

The challenge document contains both warning/non-blocking wording and a hard-gate/halts wording for integrity failures. The implementation's operational policy should be explicitly documented and consistently enforced. The recommended project policy is to persist the check result and stop ingestion when a required batch fails validation.

## Getting started

1. Clone the repository and check out the `dev` branch.
2. Review `docs/architecture.md`, `docs/data-management.md`, and `docs/development-guide.md`.
3. Configure access to the project's ADLS Gen2 account using an approved identity and least-privilege permissions. Do not commit credentials.
4. Confirm the expected manifests are present at the root of the ADLS `raw` container.
5. Confirm the batch folders and files are present in ADLS.
6. Develop and run the raw-zone integrity check in the DEV Fabric workspace before building ingestion.

Storage account names, secrets, tenant identifiers, and environment-specific endpoints should be supplied through secure configuration, not hard-coded into source control.

## Environments

The project follows a development-first workflow:

- **DEV** – development and debugging.
- **TEST** – validation and regression testing when the project reaches that stage.
- **PROD** – controlled release when the solution is ready.

A Fabric trial workspace is suitable for learning and development, but a trial capacity should not be described as a production deployment.

## Project status

This repository is under active development. Not every layer, table, pipeline, or quality rule is necessarily implemented yet. Documentation should be updated as implementation decisions are finalized.

## Reference

The functional challenge requirements are based on **PWG 3.0 Data Pipeline Challenge – Problem Statement version 2**. Where the implementation extends the challenge (for example, metadata-driven onboarding, stronger operational controls, or recovery patterns), those extensions should be identified as project design decisions rather than requirements stated by the challenge.

