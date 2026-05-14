import json

from data_foundry.storage import get_storage_client


def main() -> None:
    bronze = get_storage_client("bronze")
    gold = get_storage_client("gold")

    if not gold.exists("localized_catalog.json"):
        raise RuntimeError("localized_catalog.json not found. Run s07 first.")
    if not gold.exists("universal_metadata.json"):
        raise RuntimeError("universal_metadata.json not found. Run s08 first.")

    loc = gold.read_json("localized_catalog.json")
    uni = gold.read_json("universal_metadata.json")

    loc_ids = {r["id"] for r in loc}
    uni_ids = {r["id"] for r in uni}
    id_match = loc_ids == uni_ids

    cat_ids: set[str] = set()
    if bronze.exists("catalog_raw.json"):
        catalog = bronze.read_json("catalog_raw.json")
        cat_ids = {e["code"] for e in catalog}

    report = {
        "localized_count": len(loc),
        "universal_count": len(uni),
        "id_match": id_match,
        "ids_in_bronze": len(loc_ids & cat_ids),
        "ids_only_in_localized": sorted(loc_ids - uni_ids),
        "ids_only_in_universal": sorted(uni_ids - loc_ids),
    }

    gold.write_json("quality_report.json", report)

    if not id_match:
        mismatch = loc_ids.symmetric_difference(uni_ids)
        raise ValueError(f"Gold ID mismatch — {len(mismatch)} diverging IDs: {sorted(mismatch)[:10]}")

    print(f"Gold checks passed: {len(loc)} entries, IDs consistent.")
    print(f"  quality_report.json written.")


if __name__ == "__main__":
    main()
