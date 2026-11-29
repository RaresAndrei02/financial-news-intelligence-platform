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
| 3 | Multiple sources configured in `config/sources.yaml` | ⏳ Next |
| 4 | Validation, normalization and NLP enrichment (Pandas, spaCy) | Planned |
| 5 | REST API (FastAPI) | Planned |
| 6 | Web interface (React + TypeScript): dashboard, news explorer, companies, map | Planned |
| 7 | Pipeline monitoring page and end-to-end integration | Planned |

**Currently working:** an Airflow DAG pulls the latest 5 articles from the BBC Business RSS feed. It stores each article exactly as published in a raw index, then converts it to a normalized document (clean title and URL, ISO 8601 UTC publication date) in a processed index. Each document ID is the SHA-256 hash of the article URL, so running the DAG again never creates duplicates.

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

```text
ensure_indexes → extract_news → load_raw → transform_news → load_processed
```

| Task | What it does |
|---|---|
| `ensure_indexes` | Creates the versioned indexes and their aliases if they are missing |
| `extract_news` | Downloads the RSS feed and keeps every field of each item unmodified |
| `load_raw` | Writes to the raw index with `op_type=create`: the **first** version of an article is kept, articles already stored are skipped |
| `transform_news` | Builds processed documents: trimmed title and URL, publication date in ISO 8601 UTC |
| `load_processed` | Writes to the processed index, overwriting with the **latest** version of the article |

The raw data is saved before processing, so it can be reprocessed if a later step fails.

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
├── dags/
│   └── financial_news_pipeline.py     # Main pipeline DAG
├── src/
│   └── financial_news/                # Reusable pipeline package, mounted into Airflow containers
│       ├── ingestion/rss_extractor.py
│       ├── processing/normalization.py
│       └── storage/
│           ├── document_loader.py     # Raw and processed bulk writers
│           ├── index_manager.py       # Index creation and alias switching
│           └── mappings/              # Explicit Elasticsearch mappings (JSON)
├── scripts/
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

The DAG can also be triggered from the Airflow UI with the **Trigger** button. The first run creates the indexes and aliases.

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
```

## Notes

- This configuration is for **local development only**. Elasticsearch security is turned off and the default Airflow credentials are used.
- The Elasticsearch cluster reports `yellow` health. This is expected for a single-node cluster, because replica shards cannot be assigned.
- Articles are collected only from public RSS feeds, in line with each source's terms of use.
