import io
import json

import pandas as pd

from data_foundry.models.gold import GoldLocalizedCatalog
from data_foundry.storage import get_storage_client


def _read_jsonl(data: bytes) -> list[dict]:
    return [json.loads(line) for line in data.decode().splitlines() if line.strip()]


def _get_translations(silver, code: str) -> dict:
    """Per-doc first, fall back to shared translations.json."""
    per_doc_key = f"{code}/translation.json"
    if silver.exists(per_doc_key):
        return silver.read_json(per_doc_key)
    if silver.exists("translations.json"):
        return silver.read_json("translations.json").get(code, {})
    return {}


def _get_desc_translations(silver, code: str) -> dict:
    """Per-doc first, fall back to shared desc_translations.json."""
    per_doc_key = f"{code}/desc_translation.json"
    if silver.exists(per_doc_key):
        return silver.read_json(per_doc_key)
    if silver.exists("desc_translations.json"):
        return silver.read_json("desc_translations.json").get(code, {})
    return {}


def main() -> None:
    silver = get_storage_client("silver")
    gold = get_storage_client("gold")

    if not silver.exists("documents.jsonl"):
        raise RuntimeError("documents.jsonl not found in Silver. Run quality/run_silver_checks first.")

    documents = _read_jsonl(silver.read_bytes("documents.jsonl"))
    localized = []

    for doc in documents:
        code = doc["id"]
        trans = _get_translations(silver, code)
        desc_trans = _get_desc_translations(silver, code)

        record = GoldLocalizedCatalog(
            id=code,
            title={
                "pt": doc.get("title_pt"),
                "en": trans.get("en"),
                "es": trans.get("es"),
                "fr": trans.get("fr"),
            },
            description={
                "pt": doc.get("description_pt"),
                "en": desc_trans.get("en"),
                "es": desc_trans.get("es"),
                "fr": desc_trans.get("fr"),
            },
            author=doc.get("author"),
        )
        localized.append(record.model_dump(mode="json"))

    gold.write_json("localized_catalog.json", localized)

    df = pd.json_normalize(localized)
    buf = io.BytesIO()
    df.to_parquet(buf, index=False, engine="pyarrow")
    gold.write_bytes("localized_catalog.parquet", buf.getvalue())

    complete = sum(1 for r in localized if r["title"].get("en") and r["description"].get("pt"))
    print(f"Done. {len(localized)} entries assembled ({complete} fully localized). Parquet written.")


if __name__ == "__main__":
    main()
