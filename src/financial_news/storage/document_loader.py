"""Loading of articles into Elasticsearch."""

import hashlib
import logging

logger = logging.getLogger(__name__)

DEFAULT_INDEX = "financial_news"


def generate_document_id(url: str) -> str:
    """Deterministic document ID: SHA-256 of the article URL.

    Re-ingesting the same article overwrites the existing document
    instead of creating a duplicate.
    """
    return hashlib.sha256(url.encode("utf-8")).hexdigest()


def load_articles(es, news_list: list[dict], index: str = DEFAULT_INDEX) -> int:
    """Index articles into Elasticsearch and return how many were saved.

    `es` is an already-open Elasticsearch client; the caller owns
    its lifecycle (opening and closing the connection).
    """
    for news in news_list:
        es.index(
            index=index,
            id=generate_document_id(news["link"]),
            document=news,
        )
        logger.info("Saved article: %s", news["title"])

    logger.info("Saved %d articles in Elasticsearch index '%s'", len(news_list), index)
    return len(news_list)
