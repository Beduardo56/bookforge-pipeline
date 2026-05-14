import json
import os
from datetime import UTC, datetime

from data_foundry.storage import get_storage_client

GOLD_KEYS = [
    "localized_catalog.json",
    "localized_catalog.parquet",
    "universal_metadata.json",
    "universal_metadata.parquet",
    "books.parquet",
    "quality_report.json",
]


def snapshot(run_id: str) -> None:
    gold = get_storage_client("gold")

    for key in GOLD_KEYS:
        if gold.exists(key):
            gold.write_bytes(f"runs/{run_id}/{key}", gold.read_bytes(key))

    # Update the runs index
    index: list[dict] = []
    if gold.exists("runs/_index.json"):
        index = gold.read_json("runs/_index.json")

    # Replace entry for this run_id if it already exists (idempotent)
    index = [e for e in index if e.get("run_id") != run_id]
    localized_count = 0
    if gold.exists("localized_catalog.json"):
        localized_count = len(gold.read_json("localized_catalog.json"))

    index.append({
        "run_id": run_id,
        "timestamp": datetime.now(UTC).isoformat(),
        "gold_entries": localized_count,
    })
    gold.write_json("runs/_index.json", index)

    print(f"Snapshot saved: gold/runs/{run_id}/ ({localized_count} entries)")
    print(f"Total runs indexed: {len(index)}")


def main() -> None:
    run_id = os.getenv("RUN_ID")
    if not run_id:
        raise RuntimeError("RUN_ID env var not set. Call from main.py or set manually.")
    snapshot(run_id)


if __name__ == "__main__":
    main()
