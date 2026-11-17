from datetime import datetime

from airflow.providers.elasticsearch.hooks.elasticsearch import ElasticsearchPythonHook
from airflow.sdk import dag, task

from financial_news.ingestion.rss_extractor import BBC_BUSINESS_RSS_URL, extract_rss_items
from financial_news.processing.normalization import normalize_articles
from financial_news.storage.document_loader import load_articles

ELASTICSEARCH_HOSTS = ["http://elasticsearch:9200"]
INDEX_NAME = "financial_news"


@dag(
    dag_id="financial_news_pipeline",
    schedule=None,
    start_date=datetime(2026, 11, 13),
    catchup=False,
    tags=["financial-news", "pipeline"],
)
def financial_news_pipeline():

    @task
    def extract_news():
        return extract_rss_items(url=BBC_BUSINESS_RSS_URL, limit=5)

    @task
    def transform_news(news_list: list):
        return normalize_articles(news_list)

    @task
    def load_news(news_list: list):
        hook = ElasticsearchPythonHook(hosts=ELASTICSEARCH_HOSTS)
        es = hook.get_conn
        try:
            load_articles(es, news_list, index=INDEX_NAME)
        finally:
            es.close()

    load_news(transform_news(extract_news()))


financial_news_pipeline()