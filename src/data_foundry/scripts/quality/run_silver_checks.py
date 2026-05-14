import json

from pydantic import ValidationError

from data_foundry.models.silver import SilverDocument
from data_foundry.storage import get_storage_client


def _load_catalog(bronze, code: str) -> dict:
    per_doc_key = f"catalog/{code}.json"
    if bronze.exists(per_doc_key):
        return bronze.read_json(per_doc_key)
    if bronze.exists("catalog_raw.json"):
        catalog = bronze.read_json("catalog_raw.json")
        for entry in catalog:
            if entry.get("code") == code:
                return entry
    return {"code": code, "title": code}


def build_silver_documents(
    results: dict[str, str],
    expected_codes: list[str],
) -> tuple[list[SilverDocument], list[dict]]:
    """Build and validate SilverDocument records from per-doc worker results.

    Called by the silver_reduce DAG task after all silver workers have reported.
    """
    bronze = get_storage_client("bronze")
    silver = get_storage_client("silver")
    valid: list[SilverDocument] = []
    failed: list[dict] = []

    for code in expected_codes:
        result = results.get(code, "fail:timeout")
        if not result.startswith("pass"):
            reason = result
            silver.write_json(f"quarantine/{code}.json", {"code": code, "reason": reason})
            failed.append({"code": code, "reason": reason})
            continue
        try:
            if bronze.exists(f"{code}/hash.json"):
                hash_info = bronze.read_json(f"{code}/hash.json")
            else:
                # Sequential mode: s02_hash writes a single silver/hashes.json
                all_hashes = silver.read_json("hashes.json")
                files = all_hashes.get("files", {}) if isinstance(all_hashes, dict) else {}
                if code not in files:
                    raise FileNotFoundError(f"No hash found for {code}")
                hash_info = files[code]
            catalog = _load_catalog(bronze, code)

            desc_key = f"{code}/description.json"
            description_pt = None
            if silver.exists(desc_key):
                description_pt = silver.read_json(desc_key).get("description")

            download_url = (
                catalog.get("download_url")
                or f"https://dominiopublico.mec.gov.br/download/arquivo/pdf/{code}"
            )

            doc = SilverDocument(
                id=code,
                document_hash=hash_info["sha256"],
                size_bytes=hash_info["size_bytes"],
                title_pt=catalog.get("title", code),
                author=catalog.get("author"),
                year=catalog.get("year"),
                download_url=download_url,
                description_pt=description_pt,
            )
            valid.append(doc)
        except ValidationError as exc:
            silver.write_json(f"quarantine/{code}.json", {"code": code, "errors": exc.errors()})
            failed.append({"code": code, "reason": "pydantic_validation"})
        except Exception as exc:
            silver.write_json(f"quarantine/{code}.json", {"code": code, "reason": str(exc)})
            failed.append({"code": code, "reason": str(exc)})

    return valid, failed


def main() -> None:
    """Batch mode: build silver documents from all codes in catalog_raw.json."""
    bronze = get_storage_client("bronze")
    silver = get_storage_client("silver")

    if not bronze.exists("catalog_raw.json"):
        print("catalog_raw.json not found. Run s01_download first.")
        return

    catalog = bronze.read_json("catalog_raw.json")

    # Exclude codes quarantined by bronze checks (e.g. SHA-256 duplicates)
    quarantined = set()
    for entry in catalog:
        code = entry["code"]
        if silver.exists(f"quarantine/{code}.json"):
            quarantined.add(code)

    codes = [entry["code"] for entry in catalog if entry["code"] not in quarantined]
    if quarantined:
        print(f"Skipping {len(quarantined)} quarantined code(s): {sorted(quarantined)}")

    # In local batch mode, treat all codes as passing if they have hash files
    # or fall back to metadata_raw for hash simulation
    hashes_old: dict = {}
    if silver.exists("hashes.json"):
        raw = silver.read_json("hashes.json")
        hashes_old = raw.get("files", {}) if isinstance(raw, dict) else {}

    results: dict[str, str] = {}
    for entry in catalog:
        code = entry["code"]
        if bronze.exists(f"{code}/hash.json"):
            hash_info = bronze.read_json(f"{code}/hash.json")
            results[code] = f"pass:{hash_info['sha256']}"
        elif code in hashes_old:
            results[code] = f"pass:{hashes_old[code].get('sha256', 'a' * 64)}"
        else:
            results[code] = "fail:no_hash"

    valid_docs, failed = build_silver_documents(results, codes)

    # Merge with existing documents — accumulate across runs
    existing: dict[str, dict] = {}
    if silver.exists("documents.jsonl"):
        for line in silver.read_bytes("documents.jsonl").decode().splitlines():
            if line.strip():
                rec = json.loads(line)
                existing[rec["id"]] = rec

    for doc in valid_docs:
        existing[doc.id] = doc.model_dump(mode="json")

    lines = "\n".join(json.dumps(rec, ensure_ascii=False) for rec in existing.values())
    silver.write_bytes("documents.jsonl", lines.encode())

    print(f"Silver quality check: {len(valid_docs)}/{len(codes)} passed, {len(failed)} failed — {len(existing)} total in documents.jsonl")


if __name__ == "__main__":
    main()
