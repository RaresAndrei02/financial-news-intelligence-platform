"""Extraction of news items from RSS feeds."""

import logging
import urllib.request
import xml.etree.ElementTree as ET

logger = logging.getLogger(__name__)

BBC_BUSINESS_RSS_URL = "https://feeds.bbci.co.uk/news/business/rss.xml"


def extract_rss_items(
    url: str = BBC_BUSINESS_RSS_URL,
    limit: int = 5,
    timeout: int = 20,
) -> list[dict]:
    """Download an RSS feed and return the first `limit` items.

    Each item is a dict with the raw `title`, `link` and `pub_date` values,
    exactly as they appear in the feed (no cleaning is applied here).
    """
    with urllib.request.urlopen(url, timeout=timeout) as response:
        xml_data = response.read()

    root = ET.fromstring(xml_data)

    news_list = []
    for item in root.findall(".//item")[:limit]:
        news_list.append(
            {
                "title": item.findtext("title"),
                "link": item.findtext("link"),
                "pub_date": item.findtext("pubDate"),
            }
        )

    logger.info("Extracted %d news articles from %s", len(news_list), url)
    return news_list
