"""Normalization of extracted articles."""

import logging
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime

from financial_news.storage.document_loader import generate_document_id

logger = logging.getLogger(__name__)

PROCESSING_STATUS_NORMALIZED = "normalized"


def normalize_article(news: dict) -> dict:
    """Strip surrounding whitespace from title and link; keep pub_date as-is."""
    return {
        "title": news["title"].strip(),
        "link": news["link"].strip(),
        "pub_date": news["pub_date"],
    }


def normalize_articles(news_list: list[dict]) -> list[dict]:
    """Normalize a list of extracted articles."""
    normalized = [normalize_article(news) for news in news_list]
    logger.info("Normalized %d articles", len(normalized))
    return normalized


def utc_now_iso() -> str:
    """Current time as ISO 8601 UTC, e.g. '2026-11-29T10:15:00Z'."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_rss_date(value: str | None) -> str | None:
    """Convert an RSS (RFC 822) date to ISO 8601 UTC.

    'Fri, 13 Nov 2026 12:22:30 GMT' -> '2026-11-13T12:22:30Z'.
    Returns None (and logs a warning) if the value is missing or invalid.
    """
    if not value:
        return None
    try:
        parsed = parsedate_to_datetime(value.strip())
    except (TypeError, ValueError):
        logger.warning("Could not parse publication date: %r", value)
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def to_processed_document(
    item: dict,
    source: dict,
    ingested_at: str | None,
    processed_at: str | None = None,
) -> dict:
    """Build a document in the processed schema (financial_news_v1).

    `item` has the extractor's fields: title, link, pub_date.
    `source` has name and category of the source feed.
    Fields filled by later stages (description, language, category,
    entities, keywords) are left empty.
    """
    url = item["link"].strip()
    return {
        "article_id": generate_document_id(url),
        "title": item["title"].strip(),
        "description": None,
        "content": None,
        "url": url,
        "source": {
            "name": source["name"],
            "category": source.get("category"),
        },
        "published_at": parse_rss_date(item.get("pub_date")),
        "ingested_at": ingested_at,
        "processed_at": processed_at or utc_now_iso(),
        "language": None,
        "category": None,
        "processing_status": PROCESSING_STATUS_NORMALIZED,
    }