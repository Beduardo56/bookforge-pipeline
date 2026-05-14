import argparse
import re
import time
from datetime import UTC, datetime

from bs4 import BeautifulSoup
from curl_cffi import requests as cffi_requests
from playwright.sync_api import sync_playwright



from data_foundry.config import BASE_URL, BOOK_LIMIT, make_list_url
from data_foundry.storage import get_storage_client

SESSION = cffi_requests.Session(impersonate="chrome")


def fetch_page(url: str) -> str | None:
    try:
        resp = SESSION.get(url, timeout=30)
        if resp.status_code == 200 and "challenge" not in resp.text[:500].lower():
            return resp.text
    except Exception as e:
        print(f"  curl-cffi failed: {e}")
    return _fetch_page_playwright(url)


def _fetch_page_playwright(url: str) -> str | None:
    try:
        with sync_playwright() as p:
            browser = p.chromium.launch(headless=True)
            page = browser.new_page()
            page.goto(url, wait_until="networkidle", timeout=60000)
            time.sleep(3)
            html = page.content()
            browser.close()
            return html
    except Exception as e:
        print(f"  Playwright fallback failed: {e}")
    return None


def parse_listing(html: str) -> list[dict]:
    soup = BeautifulSoup(html, "html.parser")
    table = soup.find("table", id="res")
    if not table:
        print("ERROR: Could not find results table (#res)")
        return []

    tbody = table.find("tbody")
    if not tbody:
        print("ERROR: No tbody in results table")
        return []

    entries = []
    for row in tbody.find_all("tr"):
        cells = row.find_all("td")
        if len(cells) < 6:
            continue

        link = cells[2].find("a")
        if not link:
            continue
        href = link.get("href", "")
        code = None
        if "co_obra=" in href:
            code = href.split("co_obra=")[-1].strip("'\" ")

        title = link.get_text(strip=True)
        author = cells[3].get_text(strip=True)
        source = cells[4].get_text(strip=True)
        fmt = cells[5].get_text(strip=True)
        size = cells[6].get_text(strip=True) if len(cells) > 6 else ""
        accesses = cells[7].get_text(strip=True) if len(cells) > 7 else ""

        if code and title:
            entries.append({
                "code": code,
                "title": title,
                "author": author,
                "source": source,
                "format": fmt,
                "size": size,
                "accesses": accesses,
            })

    return entries


def parse_detail_page(html: str) -> dict:
    metadata: dict = {}
    field_map = {
        "Título:": "title",
        "Autor:": "author",
        "Categoria:": "category",
        "Idioma:": "language",
        "Instituição:/Parceiro": "institution",
        "Ano da Tese": "year",
        "Acessos:": "accesses",
    }

    matches = re.findall(r'class="detalhe\d"[^>]*>(.*?)</td>', html, re.DOTALL)
    clean = []
    for m in matches:
        text = BeautifulSoup(m, "html.parser").get_text(strip=True)
        clean.append(text)

    current_field = None
    for text in clean:
        matched_label = None
        for label, key in field_map.items():
            if label in text:
                matched_label = key
                break
        if matched_label:
            current_field = matched_label
        elif current_field and text and text != "\xa0":
            if current_field not in metadata:
                metadata[current_field] = text
            current_field = None

    return metadata


def get_download_url_and_metadata(code: str) -> tuple[str | None, dict]:
    detail_url = f"{BASE_URL}/DetalheObraForm.do?select_action=&co_obra={code}"
    html = fetch_page(detail_url)
    if not html:
        return None, {}

    metadata = parse_detail_page(html)
    soup = BeautifulSoup(html, "html.parser")

    for a in soup.find_all("a", href=True):
        href = a["href"]
        if "download" in href.lower():
            if href.startswith("../"):
                return href.replace("../", "https://dominiopublico.mec.gov.br/"), metadata
            elif href.startswith("/"):
                return f"https://dominiopublico.mec.gov.br{href}", metadata
            elif not href.startswith("http"):
                return f"https://dominiopublico.mec.gov.br/pesquisa/{href}", metadata
            return href, metadata

    return None, metadata


def download_pdf(url: str) -> bytes | None:
    try:
        resp = SESSION.get(url, timeout=120)
        if resp.status_code == 200 and len(resp.content) > 1000:
            return resp.content
    except Exception as e:
        print(f"  Download error: {e}")
    return None


def main() -> None:
    parser = argparse.ArgumentParser(description="Download books from Domínio Público")
    parser.add_argument(
        "--mode",
        choices=["incremental", "sequential"],
        default="incremental",
        help="incremental: skip already-downloaded codes; sequential: process from start",
    )
    parser.add_argument("--limit", type=int, default=None, help="Override BOOK_LIMIT env var")
    args = parser.parse_args()

    limit = args.limit or BOOK_LIMIT
    bronze = get_storage_client("bronze")

    existing_codes: set[str] = set()
    if args.mode == "incremental":
        existing_codes = {
            k.removeprefix("pdfs/").removesuffix(".pdf")
            for k in bronze.list_keys("pdfs/")
        }
        print(f"Incremental mode: {len(existing_codes)} existing PDFs in bronze")

    # Fetch a larger pool so download failures don't prevent reaching the target
    fetch_size = limit * 3
    list_url = make_list_url(fetch_size)
    print(f"Fetching listing page (pool={fetch_size}, target={limit})...")
    html = fetch_page(list_url)
    if not html:
        print("Failed to fetch listing page.")
        return

    all_entries = parse_listing(html)
    candidates = [e for e in all_entries if e["code"] not in existing_codes]
    print(f"Found {len(all_entries)} total entries; {len(candidates)} new candidates")

    if not candidates:
        print("Nothing to download.")
        return

    catalog: list[dict] = []
    all_metadata: dict = {}
    downloaded_count = 0

    for i, entry in enumerate(candidates):
        if downloaded_count >= limit:
            break

        code = entry["code"]
        print(f"[{downloaded_count + 1}/{limit}] {entry['title'][:60]}...")

        download_url, detail_meta = get_download_url_and_metadata(code)
        entry["download_url"] = download_url

        merged = {
            **entry,
            **detail_meta,
            "code": code,
            "download_url": download_url,
        }
        all_metadata[code] = merged

        if download_url:
            pdf_key = f"pdfs/{code}.pdf"
            if bronze.exists(pdf_key):
                print(f"  Already downloaded: {code}.pdf")
                entry["downloaded"] = True
                downloaded_count += 1
            else:
                pdf_bytes = download_pdf(download_url)
                if pdf_bytes:
                    bronze.write_bytes(pdf_key, pdf_bytes)
                    entry["downloaded"] = True
                    downloaded_count += 1
                    print(f"  Downloaded: {code}.pdf ({len(pdf_bytes)} bytes)")
                else:
                    entry["downloaded"] = False
                    print("  FAILED to download — trying next candidate")
                time.sleep(1)
        else:
            print("  No download URL found — trying next candidate")
            entry["downloaded"] = False

        # Per-code catalog file for V2 per-doc pipeline
        bronze.write_json(f"catalog/{code}.json", merged)
        catalog.append(entry)

    # Accumulate catalog across runs — merge by code so re-runs update entries
    existing_catalog: dict[str, dict] = {}
    if bronze.exists("catalog_raw.json"):
        for e in bronze.read_json("catalog_raw.json"):
            existing_catalog[e["code"]] = e
    for e in catalog:
        existing_catalog[e["code"]] = e
    bronze.write_json("catalog_raw.json", list(existing_catalog.values()))

    existing_meta: dict = {}
    if bronze.exists("metadata_raw.json"):
        existing_meta = bronze.read_json("metadata_raw.json")
    existing_meta.update(all_metadata)
    bronze.write_json("metadata_raw.json", existing_meta)

    downloaded = sum(1 for e in catalog if e.get("downloaded"))
    meta = {
        "timestamp": datetime.now(UTC).isoformat(),
        "source_url": list_url,
        "count": len(catalog),
        "downloaded": downloaded,
        "mode": args.mode,
    }
    bronze.write_json("_meta.json", meta)

    print(f"\nDone. {downloaded}/{len(catalog)} PDFs downloaded.")


if __name__ == "__main__":
    main()
