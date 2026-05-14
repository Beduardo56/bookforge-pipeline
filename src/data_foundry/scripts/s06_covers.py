import hashlib
import os

import fitz

from data_foundry.storage import get_storage_client


def extract_cover_from_bytes(pdf_bytes: bytes) -> tuple[bytes | None, str | None]:
    try:
        doc = fitz.open(stream=pdf_bytes, filetype="pdf")
        page = doc[0]
        pix = page.get_pixmap(dpi=150)
        png_bytes = pix.tobytes("png")
        doc.close()
        img_hash = hashlib.sha256(png_bytes).hexdigest()
        return png_bytes, img_hash
    except Exception as e:
        print(f"  Error: {e}")
        return None, None


def _get_codes_to_process(bronze) -> list[str]:
    env_codes = os.getenv("DOCUMENT_CODES", "").strip()
    if env_codes:
        return [c.strip() for c in env_codes.split(",") if c.strip()]
    catalog = bronze.read_json("catalog_raw.json")
    return [entry["code"] for entry in catalog]


def main() -> None:
    bronze = get_storage_client("bronze")
    silver = get_storage_client("silver")

    codes = _get_codes_to_process(bronze)
    per_doc_mode = len(codes) == 1
    print(f"Extracting covers from {len(codes)} document(s)... | per_doc={per_doc_mode}")

    # Batch mode: load shared covers for skip-checking
    covers: dict = {}
    if not per_doc_mode and silver.exists("covers.json"):
        covers = silver.read_json("covers.json")

    for i, code in enumerate(codes):
        if not per_doc_mode and code in covers:
            print(f"[{i + 1}/{len(codes)}] {code} — already extracted, skipping")
            continue

        print(f"[{i + 1}/{len(codes)}] {code}...")

        pdf_key = f"pdfs/{code}.pdf"
        if not bronze.exists(pdf_key):
            print(f"  PDF not found: {pdf_key}")
            if not per_doc_mode:
                covers[code] = None
                silver.write_json("covers.json", covers)
            continue

        pdf_bytes = bronze.read_bytes(pdf_key)
        png_bytes, img_hash = extract_cover_from_bytes(pdf_bytes)

        if png_bytes and img_hash:
            if per_doc_mode:
                # Per-doc mode: write directly to silver/{code}/cover.png
                silver.write_bytes(f"{code}/cover.png", png_bytes)
                print(f"  → {code}/cover.png")
            else:
                # Batch mode: deduplicate by hash
                cover_key = f"covers/{img_hash}.png"
                if not silver.exists(cover_key):
                    silver.write_bytes(cover_key, png_bytes)
                covers[code] = {"path": cover_key, "hash": img_hash}
                silver.write_json("covers.json", covers)
                print(f"  → {img_hash[:16]}.png")
        else:
            print("  → Failed")
            if not per_doc_mode:
                covers[code] = None
                silver.write_json("covers.json", covers)

    if not per_doc_mode:
        extracted = sum(1 for v in covers.values() if v)
        print(f"\nDone. {extracted}/{len(covers)} covers extracted.")


if __name__ == "__main__":
    main()
