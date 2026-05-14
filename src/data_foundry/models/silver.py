import re

from pydantic import BaseModel, Field, HttpUrl, field_validator


class SilverDocument(BaseModel):
    id: str = Field(pattern=r"^\d+$")
    document_hash: str = Field(pattern=r"^[a-f0-9]{64}$")
    size_bytes: int = Field(gt=1000)
    title_pt: str = Field(min_length=1)
    author: str | None = None
    category: str | None = None
    language: str | None = None
    year: str | None = None
    download_url: HttpUrl
    description_pt: str | None = None

    @field_validator("title_pt", mode="before")
    @classmethod
    def strip_title(cls, v: str) -> str:
        return v.strip()

    @field_validator("year", mode="before")
    @classmethod
    def normalize_year(cls, v: str | None) -> str | None:
        if v is None:
            return None
        cleaned = re.sub(r"[^\d]", "", str(v))[:4]
        return cleaned if len(cleaned) == 4 else None


class SilverQualityReport(BaseModel):
    run_id: str
    layer: str = "silver"
    total: int
    passed: int
    failed: int
    quarantined: int
    errors: list[dict] = Field(default_factory=list)
