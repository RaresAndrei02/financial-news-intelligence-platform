
from datetime import datetime
import urllib.request
import xml.etree.ElementTree as ET
import hashlib
from airflow.providers.elasticsearch.hooks.elasticsearch import ElasticsearchPythonHook
from airflow.sdk import dag, task


@dag(
    dag_id="financial_news_pipeline_demo",
    schedule=None,
    start_date=datetime(2026, 11, 13),
    catchup=False,
    tags=["financial-news", "demo"],
)
def financial_news_pipeline_demo():

    @task
    def extract_news():
        url = "https://feeds.bbci.co.uk/news/business/rss.xml"

        response = urllib.request.urlopen(url, timeout=20)
        xml_data = response.read()

        root = ET.fromstring(xml_data)

        news_list = []

        for item in root.findall(".//item")[:5]:
            news = {
                "title": item.findtext("title"),
                "link": item.findtext("link"),
                "pub_date": item.findtext("pubDate"),
            }

            news_list.append(news)

        print(f"Extracted {len(news_list)} news articles")

        return news_list

    @task
    def transform_news(news_list: list):
        transformed_news = []

        for news in news_list:
            transformed_article = {
                "title": news["title"].strip(),
                "link": news["link"].strip(),
                "pub_date": news["pub_date"],
            }

            transformed_news.append(transformed_article)

        print("Transformed news:", transformed_news)

        return transformed_news

    @task
    def load_news(news_list: list):
        hook = ElasticsearchPythonHook(
            hosts=["http://elasticsearch:9200"]
        )

        es = hook.get_conn

        for news in news_list:
            document_id = hashlib.sha256(
                news["link"].encode("utf-8")
            ).hexdigest()

            es.index(
                index="financial_news",
                id=document_id,
                document=news
            )

            print(f"Saved article: {news['title']}")

        print(f"Saved {len(news_list)} articles in Elasticsearch")

        es.close()

    extracted_news = extract_news()
    transformed_news = transform_news(extracted_news)
    load_news(transformed_news)

financial_news_pipeline_demo()
