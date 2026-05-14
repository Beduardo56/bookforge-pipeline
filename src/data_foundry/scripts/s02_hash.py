import hashlib
import os

from data_foundry.storage import get_storage_client


def compute_sha256(data: bytes) -> str:
    sha = hashlib.sha256()
    sha.update(data)
    return sha.hexdigest()


def main():
    bronze = get_storage_client("bronze")
    silver = get_storage_client("silver")

    # When triggered by ingest, only process the specific code(s)
    document_codes = os.getenv("DOCUMENT_CODES", "").strip()
    if document_codes:
        target_codes = {c.strip() for c in document_codes.split(",") if c.strip()}
        pdf_keys = [f"pdfs/{code}.pdf" for code in target_codes if bronze.exists(f"pdfs/{code}.pdf")]
        print(f"Incremental hash for {len(pdf_keys)} code(s): {sorted(target_codes)}")
    else:
        pdf_keys = bronze.list_keys("pdfs/")
        print(f"Full hash for {len(pdf_keys)} PDFs...")

    if not pdf_keys:
        raise RuntimeError("No PDFs found in Bronze for the requested codes.")

    # Load existing hashes to merge (incremental ingest doesn't re-hash everything)
    existing: dict = {}
    if silver.exists("hashes.json"):
        existing = silver.read_json("hashes.json").get("files", {})

    hashes = dict(existing)
    hash_to_codes: dict[str, list[str]] = {}

    for key in sorted(pdf_keys):
        code = key.removeprefix("pdfs/").removesuffix(".pdf")
        data = bronze.read_bytes(key)
        h = compute_sha256(data)
        hashes[code] = {"sha256": h, "size_bytes": len(data)}
        print(f"  {code}: {h[:16]}...")

    for code, info in hashes.items():
        hash_to_codes.setdefault(info["sha256"], []).append(code)

    duplicates = {h: codes for h, codes in hash_to_codes.items() if len(codes) > 1}

    result = {
        "total_files": len(hashes),
        "unique_hashes": len(hash_to_codes),
        "duplicates": duplicates,
        "files": hashes,
    }
    silver.write_json("hashes.json", result)

    print(f"\nDone. {len(pdf_keys)} file(s) hashed ({len(hashes)} total in registry).")
    if duplicates:
        print(f"Found {len(duplicates)} duplicate group(s).")


if __name__ == "__main__":
    main()
