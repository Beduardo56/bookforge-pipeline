from data_foundry.config import BOOK_LIMIT
from data_foundry.storage import get_storage_client


def main() -> None:
    bronze = get_storage_client("bronze")
    silver = get_storage_client("silver")

    if not bronze.exists("catalog_raw.json"):
        raise RuntimeError("catalog_raw.json not found. Run s01_download first.")

    catalog = bronze.read_json("catalog_raw.json")
    pdf_keys = bronze.list_keys("pdfs/")
    pdfs = [k for k in pdf_keys if k.endswith(".pdf")]

    missing_pdfs = [
        entry["code"]
        for entry in catalog
        if entry.get("downloaded") and not bronze.exists(f"pdfs/{entry['code']}.pdf")
    ]

    print(f"Bronze check: {len(catalog)} catalog entries, {len(pdfs)} PDFs")
    if missing_pdfs:
        print(f"  Missing PDFs ({len(missing_pdfs)}): {missing_pdfs[:5]}{'...' if len(missing_pdfs) > 5 else ''}")

    if len(pdfs) < BOOK_LIMIT:
        raise RuntimeError(
            f"Bronze has {len(pdfs)} PDFs — need at least {BOOK_LIMIT}. "
            f"Run make run again to download more."
        )

    # Quarantine duplicates detected by s02_hash — keep only the first code seen per hash
    if silver.exists("hashes.json"):
        hashes_data = silver.read_json("hashes.json")
        duplicates: dict[str, list[str]] = hashes_data.get("duplicates", {})
        quarantined = 0
        for sha, codes in duplicates.items():
            # First code is canonical — quarantine the rest
            for dup_code in codes[1:]:
                reason = f"duplicate_of:{codes[0]}"
                silver.write_json(f"quarantine/{dup_code}.json", {"code": dup_code, "reason": reason})
                print(f"  Quarantined {dup_code}: {reason}")
                quarantined += 1
        if quarantined:
            print(f"Bronze dedup: {quarantined} duplicate(s) quarantined.")

    print(f"Bronze checks passed: {len(pdfs)} PDFs available.")


if __name__ == "__main__":
    main()
