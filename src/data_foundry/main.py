"""
Sequential pipeline runner — local mode without Airflow.
Runs all steps end-to-end against the local filesystem (STORAGE_BACKEND=local).
"""
import os
import sys
import uuid
from datetime import UTC, datetime

STEPS = [
    ("scripts.s01_download", "Scrape catalog and download PDFs → Bronze"),
    ("scripts.s02_hash", "Calculate SHA-256 hashes → Silver/hashes.json"),
    ("scripts.quality.run_bronze_checks", "Bronze quality gate"),
    ("scripts.s03_describe", "Generate descriptions via LLM → Silver"),
    ("scripts.s06_covers", "Extract cover pages → Silver"),
    ("scripts.s04_translate", "Translate titles → Silver"),
    ("scripts.s05_translate_descriptions", "Translate descriptions → Silver"),
    ("scripts.quality.run_silver_checks", "Silver quality gate → documents.jsonl"),
    ("scripts.s07_localized_catalog", "Assemble localized catalog → Gold"),
    ("scripts.s08_universal_metadata", "Assemble universal metadata → Gold"),
    ("scripts.quality.run_gold_checks", "Gold quality gate → quality_report.json"),
    ("scripts.registry.snapshot_run", "Snapshot gold outputs → gold/runs/{run_id}/"),
]


def _make_run_id() -> str:
    date = datetime.now(UTC).strftime("%Y%m%d")
    suffix = uuid.uuid4().hex[:8]
    return f"{date}_{suffix}"


def run_step(module: str, description: str) -> bool:
    print(f"\n{'=' * 60}")
    print(f"  {description}")
    print(f"{'=' * 60}\n")
    import importlib
    try:
        mod = importlib.import_module(f"data_foundry.{module}")
        mod.main()
        return True
    except Exception as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return False


def main() -> None:
    run_id = os.getenv("RUN_ID") or _make_run_id()
    os.environ["RUN_ID"] = run_id

    print("BookForge Pipeline — Sequential Mode")
    print(f"run_id: {run_id}")
    print("=" * 60)

    results: dict[str, str] = {}
    for module, description in STEPS:
        ok = run_step(module, description)
        results[module] = "ok" if ok else "FAILED"
        if not ok:
            print(f"\nStep failed: {module}. Stopping.", file=sys.stderr)
            break

    print(f"\n{'=' * 60}")
    print("Summary")
    print("=" * 60)
    for module, status in results.items():
        icon = "+" if status == "ok" else "X"
        print(f"  [{icon}] {module}: {status}")

    if any(s == "FAILED" for s in results.values()):
        sys.exit(1)


if __name__ == "__main__":
    main()
