"""Loading of articles into Elasticsearch."""

import hashlib
import logging

from elasticsearch import helpers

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


def to_raw_document(payload: dict, url: str, source: dict, ingested_at: str) -> dict:
    """Wrap an unmodified source payload with ingestion metadata (raw schema)."""
    return {
        "article_id": generate_document_id(url.strip()),
        "source": {
            "name": source["name"],
            "feed_url": source.get("feed_url"),
        },
        "ingested_at": ingested_at,
        "payload": payload,
    }


def load_raw_documents(es, documents: list[dict], index: str) -> dict:
    """Write raw documents only if their ID does not exist yet (first version wins).

    Documents that already exist are counted, not treated as errors.
    Any other rejection raises RuntimeError.
    """
    actions = (
        {"_op_type": "create", "_index": index, "_id": d["article_id"], "_source": d}
        for d in documents
    )
    created, errors = helpers.bulk(es, actions, raise_on_error=False)

    already_existing = [e for e in errors if e.get("create", {}).get("status") == 409]
    failed = [e for e in errors if e not in already_existing]
    if failed:
        raise RuntimeError(f"{len(failed)} raw documents rejected: {failed}")

    result = {"created": created, "already_existing": len(already_existing)}
    logger.info("Raw index '%s': %s", index, result)
    return result


def load_processed_documents(es, documents: list[dict], index: str) -> int:
    """Write processed documents, overwriting existing ones (latest version wins)."""
    actions = (
        {"_op_type": "index", "_index": index, "_id": d["article_id"], "_source": d}
        for d in documents
    )
    written, errors = helpers.bulk(es, actions, raise_on_error=False)
    if errors:
        raise RuntimeError(f"{len(errors)} processed documents rejected: {errors}")

    logger.info("Processed index '%s': %d documents written", index, written)
    return written
