"""Migration 001: copy legacy `financial_news` documents into `financial_news_v1`.

The legacy index was created by dynamic mapping and holds documents with
the fields title, link and pub_date. This migration converts each one to
the processed schema with `to_processed_document` (the same function the
pipeline uses) and writes it to `financial_news_v1` under the same ID.
The legacy index is only read, never modified.

Migrated documents keep `ingested_at = null`, because the original
ingestion time was not recorded.

Run inside an Airflow container (the package is on PYTHONPATH there):

    # dry run: read, convert and report, write nothing
    docker compose exec -T airflow-worker python - < scripts/migrations/001_financial_news_to_v1.py

    # apply: write the converted documents
    docker compose exec -T airflow-worker python - --apply < scripts/migrations/001_financial_news_to_v1.py
"""

import argparse
import json
import sys

from elasticsearch import Elasticsearch, helpers

from financial_news.processing.normalization import to_processed_document, utc_now_iso
from financial_news.storage.index_manager import PROCESSED_INDEX

ELASTICSEARCH_URL = "http://elasticsearch:9200"
LEGACY_INDEX = "financial_news"
LEGACY_SOURCE = {"name": "BBC Business", "category": "business"}


def fail(message: str) -> None:
    print(f"ABORTED: {message}")
    sys.exit(1)


def read_legacy_documents(es) -> list[dict]:
    """Return all legacy documents as {'_id': ..., '_source': ...}."""
    return list(helpers.scan(es, index=LEGACY_INDEX, query={"query": {"match_all": {}}}))


def convert(hits: list[dict], processed_at: str) -> list[dict]:
    """Convert legacy hits to processed documents, checking each one."""
    documents = []
    for hit in hits:
        source = hit["_source"]
        missing = [field for field in ("title", "link") if not source.get(field)]
        if missing:
            fail(f"document {hit['_id']} is missing {missing}")

        document = to_processed_document(
            source,
            source=LEGACY_SOURCE,
            ingested_at=None,
            processed_at=processed_at,
        )
        if document["article_id"] != hit["_id"]:
            fail(
                f"ID mismatch for {source['link']}: "
                f"legacy {hit['_id']} != computed {document['article_id']}"
            )
        documents.append(document)
    return documents


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--apply", action="store_true", help="write the converted documents")
    args = parser.parse_args()

    es = Elasticsearch(ELASTICSEARCH_URL)
    try:
        if es.indices.exists_alias(name=LEGACY_INDEX):
            fail(f"'{LEGACY_INDEX}' is already an alias; the migration was already completed")
        if not es.indices.exists(index=LEGACY_INDEX):
            fail(f"legacy index '{LEGACY_INDEX}' does not exist")
        if not es.indices.exists(index=PROCESSED_INDEX):
            fail(f"target index '{PROCESSED_INDEX}' does not exist; create it first")

        hits = read_legacy_documents(es)
        documents = convert(hits, processed_at=utc_now_iso())
        without_date = [d["article_id"] for d in documents if d["published_at"] is None]

        print(f"legacy documents read:      {len(hits)}")
        print(f"converted documents:        {len(documents)}")
        print(f"without published_at:       {len(without_date)} {without_date}")
        print(f"unique article_id values:   {len({d['article_id'] for d in documents})}")
        if documents:
            print("example converted document:")
            print(json.dumps(documents[0], indent=2))

        if not args.apply:
            print("DRY RUN: nothing was written. Re-run with --apply to write.")
            return

        actions = (
            {"_index": PROCESSED_INDEX, "_id": d["article_id"], "_source": d}
            for d in documents
        )
        written, errors = helpers.bulk(es, actions, raise_on_error=False)
        if errors:
            print(json.dumps(errors, indent=2))
            fail(f"{len(errors)} documents were rejected by Elasticsearch")

        es.indices.refresh(index=PROCESSED_INDEX)
        legacy_count = es.count(index=LEGACY_INDEX)["count"]
        target_count = es.count(index=PROCESSED_INDEX)["count"]
        print(f"written:                    {written}")
        print(f"count {LEGACY_INDEX}:{' ' * (21 - len(LEGACY_INDEX))}{legacy_count}")
        print(f"count {PROCESSED_INDEX}:{' ' * (21 - len(PROCESSED_INDEX))}{target_count}")
        if legacy_count != target_count:
            fail("document counts differ")
        print("MIGRATION APPLIED: counts match.")
    finally:
        es.close()


if __name__ == "__main__":
    main()
