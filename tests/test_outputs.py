import json
from pathlib import Path

import pytest

DATA_DIR = Path(__file__).resolve().parent.parent / "data"
BRONZE_DIR = DATA_DIR / "bronze"
SILVER_DIR = DATA_DIR / "silver"
GOLD_DIR = DATA_DIR / "gold"

MIN_ENTRIES = 10


def _load_json(path: Path) -> dict | list:
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def _load_jsonl(path: Path) -> list[dict]:
    with open(path, encoding="utf-8") as f:
        return [json.loads(line) for line in f if line.strip()]


@pytest.mark.parametrize("path", [
    BRONZE_DIR / "catalog_raw.json",
    BRONZE_DIR / "metadata_raw.json",
    SILVER_DIR / "hashes.json",
    SILVER_DIR / "descriptions.json",
    SILVER_DIR / "translations.json",
    SILVER_DIR / "desc_translations.json",
    SILVER_DIR / "covers.json",
    SILVER_DIR / "documents.jsonl",
    GOLD_DIR / "localized_catalog.json",
    GOLD_DIR / "localized_catalog.parquet",
    GOLD_DIR / "universal_metadata.json",
    GOLD_DIR / "universal_metadata.parquet",
    GOLD_DIR / "quality_report.json",
])
def test_output_file_exists(path):
    assert path.exists() and path.stat().st_size > 0, f"{path.name} missing or empty"


def test_minimum_pdfs():
    pdfs = list((BRONZE_DIR / "pdfs").glob("*.pdf"))
    assert len(pdfs) >= MIN_ENTRIES, f"Expected >= {MIN_ENTRIES} PDFs, found {len(pdfs)}"


def test_localized_catalog_schema():
    data = _load_json(GOLD_DIR / "localized_catalog.json")
    assert len(data) >= MIN_ENTRIES

    for entry in data:
        assert entry.get("id"), "Missing id"
        assert isinstance(entry.get("title"), dict), "title must be a dict"
        assert entry["title"].get("pt"), "title.pt is required"
        assert isinstance(entry.get("description"), dict), "description must be a dict"


def test_universal_metadata_schema():
    data = _load_json(GOLD_DIR / "universal_metadata.json")
    assert len(data) >= MIN_ENTRIES

    for entry in data:
        assert entry.get("id"), "Missing id"
        assert entry.get("document_hash"), "Missing document_hash"
        assert len(entry["document_hash"]) == 64, "document_hash must be 64 chars"


def test_outputs_id_consistency():
    loc = _load_json(GOLD_DIR / "localized_catalog.json")
    uni = _load_json(GOLD_DIR / "universal_metadata.json")
    cat = _load_json(BRONZE_DIR / "catalog_raw.json")

    loc_ids = {e["id"] for e in loc}
    uni_ids = {e["id"] for e in uni}
    cat_ids = {e["code"] for e in cat}

    assert loc_ids == uni_ids, f"Localized vs universal ID mismatch: {loc_ids.symmetric_difference(uni_ids)}"
    assert loc_ids.issubset(cat_ids), "Gold IDs must be a subset of Bronze catalog IDs"


def test_silver_documents_valid():
    docs = _load_jsonl(SILVER_DIR / "documents.jsonl")
    assert len(docs) >= MIN_ENTRIES

    for doc in docs:
        assert doc.get("id"), "Missing id in documents.jsonl"
        assert doc.get("document_hash"), "Missing document_hash in documents.jsonl"
        assert doc.get("title_pt"), "Missing title_pt in documents.jsonl"


def test_parquet_readable():
    try:
        import pandas as pd

        loc_df = pd.read_parquet(GOLD_DIR / "localized_catalog.parquet")
        uni_df = pd.read_parquet(GOLD_DIR / "universal_metadata.parquet")

        assert len(loc_df) >= MIN_ENTRIES, "localized_catalog.parquet has too few rows"
        assert len(uni_df) >= MIN_ENTRIES, "universal_metadata.parquet has too few rows"
        assert "id" in loc_df.columns, "localized parquet missing id column"
        assert "id" in uni_df.columns, "universal parquet missing id column"
    except ImportError:
        pytest.skip("pandas not installed")


def test_quality_report_format():
    report = _load_json(GOLD_DIR / "quality_report.json")
    assert "localized_count" in report or "total" in report
    assert report.get("id_match") is True, "Gold quality check: IDs must match"
