from datetime import datetime, timedelta

from airflow.providers.elasticsearch.hooks.elasticsearch import ElasticsearchPythonHook
from airflow.sdk import dag, task, task_group

from financial_news.ingestion.rss_extractor import extract_rss_items, rss_payload_to_item
from financial_news.ingestion.source_manager import load_sources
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


def get_elasticsearch_client():
    return ElasticsearchPythonHook(hosts=ELASTICSEARCH_HOSTS).get_conn


@dag(
    dag_id="financial_news_pipeline",
    schedule="@hourly",
    start_date=datetime(2026, 11, 13),
    catchup=False,
    max_active_runs=1,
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
    def get_sources() -> list[dict]:
        """Enabled sources from config/sources.yaml (validated)."""
        return load_sources()

    @task_group(group_id="process_source")
    def process_source(source: dict):
        """Extract -> raw -> transform -> processed, run once per source.

        Airflow expands this group once per source; a failure in one
        source does not stop the others.
        """

        @task(retries=2, retry_delay=timedelta(minutes=1))
        def extract_news(source: dict) -> dict:
            return {
                "source": source,
                "ingested_at": utc_now_iso(),
                "payloads": extract_rss_items(
                    url=source["url"],
                    limit=source["max_items"],
                    timeout=source["timeout_seconds"],
                ),
            }

        @task
        def load_raw(batch: dict) -> dict:
            source = batch["source"]
            raw_source = {"name": source["name"], "feed_url": source["url"]}
            documents = [
                to_raw_document(
                    payload,
                    url=rss_payload_to_item(payload)["link"],
                    source=raw_source,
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
                    source=batch["source"],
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

        batch = extract_news(source)
        raw_result = load_raw(batch)
        processed_documents = transform_news(batch)
        raw_result >> processed_documents
        load_processed(processed_documents)

    sources = get_sources()
    ensure_indexes() >> sources
    process_source.expand(source=sources)


financial_news_pipeline()
