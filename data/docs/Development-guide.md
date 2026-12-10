# Development guide

## 1. Branching workflow

The project uses a development-first Git workflow:

- `main`: stable, reviewed project state.
- `dev`: active development and integration branch.
- Feature branches may be created from `dev` for larger isolated changes.

For small early-stage changes, committing directly to `dev` is acceptable. As the project matures, use pull requests for review and merge completed work from `dev` to `main`.

## 2. Repository conventions

- Keep Fabric-managed workspace items under `fabric/`.
- Keep manifests under `data/manifests/`.
- Keep optional small synthetic examples under `data/samples/`.
- Keep reusable utilities under `scripts/`.
- Keep project documentation under `docs/`.
- Do not commit full raw data batches or credentials.

## 3. Fabric development

Develop and validate in the DEV Fabric workspace first. Keep workspace item names and definitions consistent with the repository and project documentation.

Before building downstream ingestion and transformation stages:

1. Confirm the ADLS Gen2 `raw` container is accessible from Fabric.
2. Confirm all three batch folders and expected manifests are present.
3. Implement the raw-zone integrity check.
4. Persist integrity results to the operations layer.
5. Verify the configured failure policy before allowing ingestion to proceed.

## 4. Configuration and secrets

Environment-specific values such as storage account names, filesystem/container names, workspace identifiers, and runtime settings should be supplied through configuration.

Secrets must be stored in an approved secret-management mechanism or secure connection. Do not place secrets in notebooks, Python files, JSON files, Markdown files, or Git history.

## 5. Suggested implementation sequence

1. Repository and environment setup.
2. ADLS Gen2 connectivity from Fabric.
3. Raw-zone integrity validation.
4. Landing capture and file-level audit metadata.
5. Bronze ingestion.
6. Silver transformations and source-specific CDC handling.
7. Staging patterns where required.
8. Gold dimensions and facts.
9. Data quality and reconciliation.
10. Semantic model and Power BI reporting.
11. Monitoring, recovery, documentation, and release validation.

## 6. Change discipline

For each meaningful implementation change:

- Make the change in DEV.
- Validate the result with repeatable checks.
- Update documentation when behavior or architecture changes.
- Commit the relevant source and documentation together.
- Record known limitations rather than hiding them.
- Promote only reviewed and tested changes.

## 7. Current project status

This is a living guide. Update the implementation sequence and status as the project progresses. Do not mark a layer complete until its code, execution, and validation evidence exist.
