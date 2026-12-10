
from pathlib import Path
import hashlib

# Resolve project paths relative to this script
PROJECT_ROOT = Path(__file__).resolve().parent.parent
RAW_PATH = PROJECT_ROOT / "raw"

def generate_manifest(batch_name: str) -> None:
    batch_path = RAW_PATH / batch_name

    if not batch_path.is_dir():
        raise FileNotFoundError(
            f"Batch directory not found: {batch_path}"
        )

    files = sorted(
        (f for f in batch_path.iterdir() if f.is_file()),
        key=lambda f: f.name
    )

    file_count = len(files)
    total_size = sum(f.stat().st_size for f in files)

    metadata = "\n".join(
        f"{f.name}:{f.stat().st_size}" for f in files
    )

    file_hash = hashlib.md5(
        metadata.encode("utf-8")
    ).hexdigest()

    manifest_content = (
        f"BATCH={batch_name}\n"
        f"FILE_COUNT={file_count}\n"
        f"TOTAL_SIZE={total_size}\n"
        f"FILE_HASH={file_hash}\n"
    )

    manifest_path = (
        PROJECT_ROOT
        / "data"
        / "manifests"
        / f"{batch_name}_checksum_fast.sha256"
    )

    manifest_path.parent.mkdir(
        parents=True, exist_ok=True
    )

    manifest_path.write_text(
        manifest_content, encoding="utf-8"
    )

    print(f"Created: {manifest_path}")
    print(manifest_content)


def main():
    for batch_number in range(1, 4):
        generate_manifest(f"Batch{batch_number}")


if __name__ == "__main__":
    main()
