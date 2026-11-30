"""Check every enabled source in config/sources.yaml without writing anything.

For each source: download the feed, extract the items and report how many
have the fields the pipeline needs (link, title, a parseable pubDate).
Useful after adding or changing a source.

Run inside an Airflow container:

    docker compose exec -T airflow-worker python - < scripts/checks/check_sources.py
"""

from collections import Counter

from financial_news.ingestion.rss_extractor import extract_rss_items, rss_payload_to_item
from financial_news.ingestion.source_manager import load_sources
from financial_news.processing.normalization import parse_rss_date


def check_source(source: dict) -> bool:
    print(f"\n== {source['id']} ({source['name']})")
    try:
        payloads = extract_rss_items(
            url=source["url"],
            limit=source["max_items"],
            timeout=source["timeout_seconds"],
        )
    except Exception as error:  # report every failure, keep checking the others
        print(f"   FAILED: {type(error).__name__}: {error}")
        return False

    items = [rss_payload_to_item(p) for p in payloads]
    with_link = sum(1 for i in items if i["link"])
    with_title = sum(1 for i in items if i["title"])
    with_date = sum(1 for i in items if parse_rss_date(i["pub_date"]))
    fields = Counter(key for p in payloads for key in p)

    print(f"   items extracted: {len(payloads)} (max_items={source['max_items']})")
    print(f"   with link: {with_link}, with title: {with_title}, with parseable date: {with_date}")
    print(f"   payload fields: {dict(fields)}")
    if items:
        print(f"   first: {items[0]['pub_date']} | {(items[0]['title'] or '').strip()[:80]}")

    ok = len(payloads) > 0 and with_link == len(payloads) and with_title == len(payloads)
    print("   OK" if ok else "   PROBLEM: some items lack a link or a title")
    return ok


results = {source["id"]: check_source(source) for source in load_sources()}
print(f"\nSUMMARY: {sum(results.values())}/{len(results)} sources OK -> {results}")
