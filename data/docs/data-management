# Data management and batch conventions

## 1. Source data location

The project's synthetic source files are stored in the Azure Data Lake Storage Gen2 account, inside the `raw` container.

Expected logical layout:

```text
raw/
├── Batch1/
├── Batch2/
├── Batch3/
├── Batch1_checksum_fast.sha256
├── Batch2_checksum_fast.sha256
└── Batch3_checksum_fast.sha256
```

The actual storage account name and endpoint are environment-specific. Do not copy the original challenge account name into CelebNexa configuration.

## 2. Batch meaning

The challenge describes three delivery batches:

- `Batch1`: initial / historical data for applicable sources.
- `Batch2`: subsequent incremental or refreshed delivery.
- `Batch3`: subsequent incremental or refreshed delivery.

The exact behavior differs by source file. Always follow the source-specific processing rules rather than assuming every file is a simple append.

## 3. Manifest files

The three expected manifest files are maintained in two places:

- GitHub: `data/manifests/` for version control and review.
- ADLS Gen2: root of the `raw` container, where the runtime integrity process reads them.

A manifest contains the batch name, expected file count, expected total byte size, and expected file hash.

## 4. FILE_HASH algorithm

The challenge defines `FILE_HASH` as the MD5 digest of a deterministic metadata string:

1. Enumerate data files in the batch folder.
2. Sort files alphabetically by filename.
3. Build one `filename:size_in_bytes` line per file.
4. Join the lines with newline characters.
5. Compute the MD5 digest of the UTF-8 encoded string.

This is a metadata fingerprint. It detects changes to filenames and file sizes, but it does not inspect file contents. Two different files with the same name and size can produce the same metadata input.

The `.sha256` filename suffix is part of the challenge naming convention; it does not mean the `FILE_HASH` field is SHA-256.

## 5. Important runtime rule

The integrity-check pipeline must **read and compare** the expected manifests. It must not regenerate the expected manifest from the current ADLS files during validation. Doing so would make the check self-fulfilling and could hide an incomplete or incorrect upload.

The Python manifest-generation script is a preparation utility for creating a baseline from a known local dataset. It is not the runtime integrity validator.

## 6. Data handling and Git policy

- Store full raw batches in ADLS, not GitHub.
- Store expected manifests in GitHub and ADLS.
- Store scripts and documentation in GitHub.
- Store only small, synthetic, non-sensitive examples under `data/samples/` when useful.
- Never commit access keys, SAS tokens, passwords, client secrets, private keys, or personal data.
- Use `.env.example` for documenting variable names only; keep real `.env` files untracked.

## 7. Synthetic data disclaimer

The project's current dataset is synthetic and intended for development, testing, and demonstration. Its scale and contents may differ from the original challenge's preloaded dataset. Do not claim that synthetic row counts are the original challenge's expected production-scale counts.
