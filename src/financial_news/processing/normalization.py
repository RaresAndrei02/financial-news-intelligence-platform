"""Normalization of extracted articles."""

import logging

logger = logging.getLogger(__name__)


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
