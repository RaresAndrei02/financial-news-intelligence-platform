# Financial News Intelligence Platform

An automated Big Data platform for collecting, processing, analyzing and visualizing financial and business news from online sources.

The project is a **Data Engineering / Big Data** system. NLP (entity extraction from article text) is one of the processing steps, not the focus of the project.

## Status

The project is under active development and is built incrementally, one validated stage at a time.

| Stage | Description | Status |
|---|---|---|
| 0 | Local infrastructure (Airflow, Elasticsearch, Docker Compose) and first end-to-end pipeline | ✅ Done |
| 1 | Pipeline refactored into a reusable Python package (`src/financial_news`) | ✅ Done |
| 2 | Separate Elasticsearch indexes for raw and processed data, explicit mappings | ✅ Done |
| 3 | Multiple sources configured in `config/sources.yaml`, hourly schedule | ✅ Done |
| 4 | Validation, normalization and NLP enrichment (Pandas, spaCy) | ⏳ Next |
| 5 | REST API (FastAPI) | Planned |
| 6 | Web interface (React + TypeScript): dashboard, news explorer, companies, map | Planned |
| 7 | Pipeline monitoring page and end-to-end integration | Planned |

**Currently working:** an Airflow DAG runs every hour and collects the newest articles from four public RSS feeds (BBC Business, NYT Business, CNBC Finance, European Central Bank). Each source is processed independently, so a failing feed does not stop the others. Articles are stored exactly as published in a raw index, then converted to normalized documents (clean title, URL and description, ISO 8601 UTC publication date) in a processed index. Each document ID is the SHA-256 hash of the article URL, so repeated runs never create duplicates.

## Tech stack

| Technology | Role |
|---|---|
| Python | Data collection and processing |
| Apache Airflow 3.3.1 | Pipeline orchestration and scheduling (CeleryExecutor) |
| Elasticsearch 8.17.0 | Storage, indexing and full-text search |
| PostgreSQL 16 | Airflow metadata database |
| Redis 7.2 | Celery message broker |
| Docker Compose | Local environment |
| Pandas, spaCy | Tabular transformations and NLP *(planned)* |
| FastAPI | REST API *(planned)* |
| React + TypeScript | Web interface *(planned)* |

## Architecture

Target data flow:

```text
RSS feeds / News APIs
        │
        ▼
Apache Airflow ── Extraction → Validation → Normalization → Deduplication → Enrichment + NLP
        │                                                                         │
        ▼                                                                         ▼
Elasticsearch (raw)                                                 Elasticsearch (processed)
                                                                                  │
                                                                                  ▼
                                                                               FastAPI
                                                                                  │
                                                                                  ▼
                                                          React + TypeScript (dashboard, explorer,
                                                          companies, map, pipeline monitoring)
```

### Current pipeline

The `financial_news_pipeline` DAG runs every hour (`@hourly`, no catch-up, at most one active run).

```text
ensure_indexes → get_sources → process_source (one instance per enabled source)
                                 extract_news → load_raw → transform_news → load_processed
```

| Task | What it does |
|---|---|
| `ensure_indexes` | Creates the versioned indexes and their aliases if they are missing |
| `get_sources` | Reads and validates [`config/sources.yaml`](config/sources.yaml), returns the enabled sources |
| `process_source` | Task group expanded once per source with Airflow dynamic task mapping |
| ↳ `extract_news` | Downloads the feed and keeps every field of each item unmodified; retried twice on failure |
| ↳ `load_raw` | Writes to the raw index with `op_type=create`: the **first** version of an article is kept, articles already stored are skipped |
| ↳ `transform_news` | Builds processed documents: trimmed title, URL and description, publication date in ISO 8601 UTC |
| ↳ `load_processed` | Writes to the processed index, overwriting with the **latest** version of the article |

Raw data is saved before processing, so it can be reprocessed if a later step fails. A source that fails (for example an unreachable feed) marks the run as failed but does not stop the other sources.

### Sources

Sources are configured in [`config/sources.yaml`](config/sources.yaml), not in code:

| Source | Category |
|---|---|
| BBC Business | business |
| NYT Business | business |
| CNBC Finance | finance |
| European Central Bank (press releases) | central_bank |

Each source has an `id`, `name`, `type` (currently `rss`), `url` and `category`; `enabled`, `max_items` (default 20 newest items per run) and `timeout_seconds` can be set globally under `defaults` or per source. To add a source, add an entry, check it with the script below and let the next run pick it up:

```bash
docker compose exec -T airflow-worker python - < scripts/checks/check_sources.py
```

The script downloads every enabled source without writing anything and reports how many items have a link, a title and a parseable date.

### Elasticsearch indexes

The pipeline never writes to an index directly. It writes to an **alias** that points to a versioned index. A future mapping change only needs a new `_v2` index and an atomic alias switch; the code does not change.

| Alias | Index | Content |
|---|---|---|
| `financial_news_raw` | `financial_news_raw_v1` | Original payload as received (stored, not indexed), plus `article_id`, `source` and `ingested_at` |
| `financial_news` | `financial_news_v1` | Normalized documents with an explicit `strict` mapping: `date` fields for time queries, `keyword` fields for exact filters and aggregations |

The mappings are in [`src/financial_news/storage/mappings/`](src/financial_news/storage/mappings/). Documents indexed before the raw/processed split were moved to `financial_news_v1` with [`scripts/migrations/001_financial_news_to_v1.py`](scripts/migrations/001_financial_news_to_v1.py); their `ingested_at` is `null` because the original ingestion time was not recorded.

## Repository structure

```text
.
├── config/
│   └── sources.yaml                   # News sources (mounted at /opt/airflow/config)
├── dags/
│   └── financial_news_pipeline.py     # Main pipeline DAG
├── src/
│   └── financial_news/                # Reusable pipeline package, mounted into Airflow containers
│       ├── ingestion/
│       │   ├── rss_extractor.py       # RSS download and parsing
│       │   └── source_manager.py      # Loading and validation of sources.yaml
│       ├── processing/normalization.py
│       └── storage/
│           ├── document_loader.py     # Raw and processed bulk writers
│           ├── index_manager.py       # Index creation and alias switching
│           └── mappings/              # Explicit Elasticsearch mappings (JSON)
├── scripts/
│   ├── checks/                        # Read-only diagnostics (source check)
│   └── migrations/                    # One-off data migrations
├── Dockerfile                         # Airflow image with the Elasticsearch client
├── docker-compose.yaml                # Airflow, PostgreSQL, Redis, Elasticsearch
└── .env.example                       # Environment variable template
```

The `src/` directory is mounted at `/opt/airflow/src` in every Airflow container and added to `PYTHONPATH`, so DAGs can import it with `from financial_news... import ...`.

## Getting started

### Prerequisites

- Docker with Docker Compose (on Windows: Docker Desktop with WSL2 integration)
- At least 4 GB of RAM available to Docker

### 1. Configure the environment

```bash
cp .env.example .env
```

Generate a Fernet key (Airflow uses it to encrypt stored connection credentials) and set it as `FERNET_KEY` in `.env`:

```bash
docker run --rm apache/airflow:3.3.1 python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

On Linux/WSL, set `AIRFLOW_UID` in `.env` to your user ID (`id -u`) so that files created by the containers belong to you.

Do not commit `.env`. It is excluded by `.gitignore`.

### 2. Start the services

```bash
docker compose build
docker compose up airflow-init
docker compose up -d
docker compose ps
```

Wait until the Airflow services show as `healthy`.

| Service | URL |
|---|---|
| Airflow UI | http://localhost:8080 (default login `airflow` / `airflow`; local development only) |
| Elasticsearch | http://localhost:9200 |

### 3. Run the pipeline

```bash
docker compose exec airflow-scheduler airflow dags unpause financial_news_pipeline
docker compose exec airflow-scheduler airflow dags trigger financial_news_pipeline
docker compose exec airflow-scheduler airflow dags list-runs financial_news_pipeline
```

Once unpaused, the DAG also runs automatically every hour. It can be triggered manually from the Airflow UI with the **Trigger** button (choose **Single Run**). The first run creates the indexes and aliases.

### 4. Check the indexed articles

```bash
# indexes, aliases and document counts
curl -s "http://localhost:9200/_cat/indices/financial_news*?v&h=index,docs.count"
curl -s "http://localhost:9200/_cat/aliases/financial_news*?v&h=alias,index"

# latest processed articles, newest first
curl -s "http://localhost:9200/financial_news/_search?size=5&pretty" \
  -H 'Content-Type: application/json' -d '{"sort":[{"published_at":"desc"}]}'

# one raw document with its original payload
curl -s "http://localhost:9200/financial_news_raw/_search?size=1&pretty"

# processed documents per source
curl -s "http://localhost:9200/financial_news/_search?size=0&pretty" \
  -H 'Content-Type: application/json' -d '{"aggs":{"per_source":{"terms":{"field":"source.name"}}}}'
```

## Notes

- This configuration is for **local development only**. Elasticsearch security is turned off and the default Airflow credentials are used.
- The Elasticsearch cluster reports `yellow` health. This is expected for a single-node cluster, because replica shards cannot be assigned.
- Articles are collected only from public RSS feeds, in line with each source's terms of use. Only the feed fields (title, description, link, date) are stored; full articles are never downloaded.
- News APIs (GDELT, Finnhub) were evaluated as additional sources. They are not used yet; the `type` field in `sources.yaml` allows adding them later without changing the rest of the pipeline.
