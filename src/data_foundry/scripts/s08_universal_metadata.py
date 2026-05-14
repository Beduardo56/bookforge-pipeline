import io
import json

import pandas as pd

from data_foundry.models.gold import GoldUniversalMetadata
from data_foundry.storage import get_storage_client


def _read_jsonl(data: bytes) -> list[dict]:
    return [json.loads(line) for line in data.decode().splitlines() if line.strip()]


def _parse_accesses(raw: str | None) -> int | None:
    if raw is None:
        return None
    try:
        return int(str(raw).replace(",", "").replace(".", "").strip())
    except ValueError:
        return None


def _get_cover_path(silver, code: str) -> str | None:
    """Per-doc cover path first, fall back to shared covers.json."""
    per_doc_key = f"{code}/cover.png"
    if silver.exists(per_doc_key):
        return per_doc_key
    if silver.exists("covers.json"):
        covers = silver.read_json("covers.json")
        entry = covers.get(code)
        if entry and isinstance(entry, dict):
            return entry.get("path")
    return None


def _get_catalog_entry(bronze, code: str) -> dict:
    """Per-doc catalog first, fall back to metadata_raw.json."""
    per_doc_key = f"catalog/{code}.json"
    if bronze.exists(per_doc_key):
        return bronze.read_json(per_doc_key)
    if bronze.exists("metadata_raw.json"):
        return bronze.read_json("metadata_raw.json").get(code, {})
    return {}


def main() -> None:
    bronze = get_storage_client("bronze")
    silver = get_storage_client("silver")
    gold = get_storage_client("gold")

    if not silver.exists("documents.jsonl"):
        raise RuntimeError("documents.jsonl not found in Silver. Run quality/run_silver_checks first.")

    documents = _read_jsonl(silver.read_bytes("documents.jsonl"))
    records = []

    for doc in documents:
        code = doc["id"]
        meta = _get_catalog_entry(bronze, code)
        cover_path = _get_cover_path(silver, code)

        record = GoldUniversalMetadata(
            id=code,
            document_hash=doc["document_hash"],
            cover_path=cover_path,
            accesses=_parse_accesses(meta.get("accesses")),
            size_bytes=doc.get("size_bytes"),
            category=meta.get("category"),
            language=meta.get("language"),
            year=doc.get("year"),
        )
        records.append(record.model_dump(mode="json"))

    gold.write_json("universal_metadata.json", records)

    df = pd.json_normalize(records)
    buf = io.BytesIO()
    df.to_parquet(buf, index=False, engine="pyarrow")
    gold.write_bytes("universal_metadata.parquet", buf.getvalue())

    with_cover = sum(1 for r in records if r["cover_path"])
    print(f"Done. {len(records)} entries assembled ({with_cover} with cover). Parquet written.")


if __name__ == "__main__":
    main()
