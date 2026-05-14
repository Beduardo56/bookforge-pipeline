import os
from datetime import UTC, datetime

from data_foundry.storage import get_storage_client


def main() -> None:
    bronze = get_storage_client("bronze")
    gold = get_storage_client("gold")

    pdf_count = len([k for k in bronze.list_keys("pdfs/") if k.endswith(".pdf")])

    localized_count = 0
    if gold.exists("localized_catalog.json"):
        localized_count = len(gold.read_json("localized_catalog.json"))

    run_meta = {
        "run_id": os.getenv("RUN_ID", "local"),
        "timestamp": datetime.now(UTC).isoformat(),
        "pdfs_processed": pdf_count,
        "gold_entries": localized_count,
        "status": "completed",
    }

    gold.write_json("_run_meta.json", run_meta)
    print(f"Run registered: {run_meta['run_id']} — {localized_count} gold entries.")


if __name__ == "__main__":
    main()
