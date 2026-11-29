from datetime import datetime

from airflow.providers.elasticsearch.hooks.elasticsearch import ElasticsearchPythonHook
from airflow.sdk import dag, task

from financial_news.ingestion.rss_extractor import (
    BBC_BUSINESS_RSS_URL,
    extract_rss_items,
    rss_payload_to_item,
)
from financial_news.processing.normalization import to_processed_document, utc_now_iso
from financial_news.storage.document_loader import (
    load_processed_documents,
    load_raw_documents,
    to_raw_document,
)
from financial_news.storage.index_manager import (
    PROCESSED_ALIAS,
    PROCESSED_INDEX,
    RAW_ALIAS,
    RAW_INDEX,
    create_index_if_missing,
    point_alias,
)

ELASTICSEARCH_HOSTS = ["http://elasticsearch:9200"]
ARTICLE_LIMIT = 5
SOURCE = {
    "name": "BBC Business",
    "category": "business",
    "feed_url": BBC_BUSINESS_RSS_URL,
}


def get_elasticsearch_client():
    return ElasticsearchPythonHook(hosts=ELASTICSEARCH_HOSTS).get_conn


@dag(
    dag_id="financial_news_pipeline",
    schedule=None,
    start_date=datetime(2026, 11, 13),
    catchup=False,
    tags=["financial-news", "pipeline"],
)
def financial_news_pipeline():

    @task
    def ensure_indexes():
        """Create the versioned indexes and their aliases if they are missing."""
        es = get_elasticsearch_client()
        try:
            for index, alias in ((RAW_INDEX, RAW_ALIAS), (PROCESSED_INDEX, PROCESSED_ALIAS)):
                create_index_if_missing(es, index)
                point_alias(es, alias, index)
        finally:
            es.close()

    @task
    def extract_news() -> dict:
        return {
            "ingested_at": utc_now_iso(),
            "payloads": extract_rss_items(url=SOURCE["feed_url"], limit=ARTICLE_LIMIT),
        }

    @task
    def load_raw(batch: dict) -> dict:
        documents = [
            to_raw_document(
                payload,
                url=rss_payload_to_item(payload)["link"],
                source=SOURCE,
                ingested_at=batch["ingested_at"],
            )
            for payload in batch["payloads"]
        ]
        es = get_elasticsearch_client()
        try:
            return load_raw_documents(es, documents, index=RAW_ALIAS)
        finally:
            es.close()

    @task
    def transform_news(batch: dict) -> list[dict]:
        return [
            to_processed_document(
                rss_payload_to_item(payload),
                source=SOURCE,
                ingested_at=batch["ingested_at"],
            )
            for payload in batch["payloads"]
        ]

    @task
    def load_processed(documents: list[dict]) -> int:
        es = get_elasticsearch_client()
        try:
            return load_processed_documents(es, documents, index=PROCESSED_ALIAS)
        finally:
            es.close()

    indexes_ready = ensure_indexes()
    batch = extract_news()
    raw_result = load_raw(batch)
    processed_documents = transform_news(batch)

    indexes_ready >> batch
    raw_result >> processed_documents
    load_processed(processed_documents)


financial_news_pipeline()
