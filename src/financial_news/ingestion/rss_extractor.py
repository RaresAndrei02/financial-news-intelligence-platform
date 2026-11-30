"""Extraction of news items from RSS feeds."""

import io
import logging
import urllib.request
import xml.etree.ElementTree as ET

logger = logging.getLogger(__name__)

BBC_BUSINESS_RSS_URL = "https://feeds.bbci.co.uk/news/business/rss.xml"

# Some feeds reject Python's default "Python-urllib/x.y" user agent.
USER_AGENT = "FinancialNewsPipeline/1.0 (RSS reader)"


def _namespace_prefixes(xml_data: bytes) -> dict[str, str]:
    """Map namespace URIs declared in the feed to their prefixes (e.g. 'media')."""
    prefixes = {}
    for _event, (prefix, uri) in ET.iterparse(io.BytesIO(xml_data), events=("start-ns",)):
        prefixes[uri] = prefix
    return prefixes


def _tag_name(tag: str, prefixes: dict[str, str]) -> str:
    """'{http://search.yahoo.com/mrss/}thumbnail' -> 'media:thumbnail'."""
    if not tag.startswith("{"):
        return tag
    uri, local_name = tag[1:].split("}", 1)
    prefix = prefixes.get(uri)
    return f"{prefix}:{local_name}" if prefix else local_name


def _element_value(element: ET.Element):
    """Element text as-is; attributes for empty elements such as images."""
    if element.attrib and not (element.text or "").strip():
        return dict(element.attrib)
    return element.text


def _item_to_payload(item: ET.Element, prefixes: dict[str, str]) -> dict:
    """All child elements of an RSS <item>, unmodified. Repeated tags become lists."""
    payload = {}
    for child in item:
        key = _tag_name(child.tag, prefixes)
        value = _element_value(child)
        if key not in payload:
            payload[key] = value
        elif isinstance(payload[key], list):
            payload[key].append(value)
        else:
            payload[key] = [payload[key], value]
    return payload


def extract_rss_items(
    url: str = BBC_BUSINESS_RSS_URL,
    limit: int = 5,
    timeout: int = 20,
) -> list[dict]:
    """Download an RSS feed and return the first `limit` items as raw payloads.

    Each payload holds every field of the <item> exactly as published
    (title, link, description, guid, pubDate, media:thumbnail, ...).
    No cleaning is applied here.
    """
    request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(request, timeout=timeout) as response:
        xml_data = response.read()

    prefixes = _namespace_prefixes(xml_data)
    root = ET.fromstring(xml_data)
    payloads = [_item_to_payload(item, prefixes) for item in root.findall(".//item")[:limit]]

    logger.info("Extracted %d news articles from %s", len(payloads), url)
    return payloads


def rss_payload_to_item(payload: dict) -> dict:
    """Pick the fields used by processing (title, link, pub_date) from a payload."""
    return {
        "title": payload.get("title"),
        "link": payload.get("link"),
        "pub_date": payload.get("pubDate"),
    }
