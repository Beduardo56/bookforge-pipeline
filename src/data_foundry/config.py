import os
from pathlib import Path

from dotenv import load_dotenv

load_dotenv()

BASE_URL = "https://dominiopublico.mec.gov.br/pesquisa"
LIST_URL = (
    f"{BASE_URL}/ResultadoPesquisaObraForm.do?"
    "first=10&skip=0&ds_titulo=&co_autor=&no_autor="
    "&co_categoria=41&pagina=1&select_action=Submit"
    "&co_midia=2&co_obra=&co_idioma="
    "&colunaOrdenar=NU_PAGE_HITS&ordem=desc"
)

DATA_DIR = Path(__file__).resolve().parent.parent.parent / "data"

STORAGE_BACKEND = os.getenv("STORAGE_BACKEND", "local")
S3_BUCKET_BRONZE = os.getenv("S3_BUCKET_BRONZE", "bookforge-bronze")
S3_BUCKET_SILVER = os.getenv("S3_BUCKET_SILVER", "bookforge-silver")
S3_BUCKET_GOLD = os.getenv("S3_BUCKET_GOLD", "bookforge-gold")

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/1")

LLM_BASE_URL = os.getenv("LLM_BASE_URL", "http://localhost:11434/v1")
LLM_API_KEY = os.getenv("LLM_API_KEY", "ollama")
LLM_MODEL = os.getenv("LLM_MODEL", "llama3.2:3b")
LLM_RATE_LIMIT_RPM = int(os.getenv("LLM_RATE_LIMIT_RPM", "10"))

BOOK_LIMIT = int(os.getenv("BOOK_LIMIT", "10"))
DOCUMENT_CODES = os.getenv("DOCUMENT_CODES", "")

AIRFLOW_ALERT_EMAIL = os.getenv("AIRFLOW_ALERT_EMAIL", "ops@bookforge.local")

# LIST_URL is built lazily so BOOK_LIMIT is resolved at call time, not import time
def make_list_url(limit: int = BOOK_LIMIT) -> str:
    page_size = max(limit, 10)
    return (
        f"{BASE_URL}/ResultadoPesquisaObraForm.do?"
        f"first={page_size}&skip=0&ds_titulo=&co_autor=&no_autor="
        "&co_categoria=41&pagina=1&select_action=Submit"
        "&co_midia=2&co_obra=&co_idioma="
        "&colunaOrdenar=NU_PAGE_HITS&ordem=desc"
    )
