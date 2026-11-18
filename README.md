# Financial News Intelligence Platform

An automated Big Data platform for collecting, processing, analyzing and visualizing financial and business news from online sources.

The project is a **Data Engineering / Big Data** system. NLP (entity extraction from article text) is one of the processing steps, not the focus of the project.

## Status

The project is under active development and is built incrementally, one validated stage at a time.

| Stage | Description | Status |
|---|---|---|
| 0 | Local infrastructure (Airflow, Elasticsearch, Docker Compose) and first end-to-end pipeline | ✅ Done |
| 1 | Pipeline refactored into a reusable Python package (`src/financial_news`) | ✅ Done |
| 2 | Separate Elasticsearch indexes for raw and processed data, explicit mappings | ⏳ Next |
| 3 | Multiple sources configured in `config/sources.yaml` | Planned |
| 4 | Validation, normalization and NLP enrichment (Pandas, spaCy) | Planned |
| 5 | REST API (FastAPI) | Planned |
| 6 | Web interface (React + TypeScript): dashboard, news explorer, companies, map | Planned |
| 7 | Pipeline monitoring page and end-to-end integration | Planned |

**Currently working:** an Airflow DAG pulls the latest 5 articles from the BBC Business RSS feed, cleans the title and link, and indexes the articles in Elasticsearch. Each document ID is the SHA-256 hash of the article URL, so running the DAG again updates existing articles instead of duplicating them.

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

Original source data and processed documents will be stored in separate indexes (Stage 2).

## Repository structure

```text
.
├── dags/
│   ├── financial_news_pipeline.py     # Main pipeline DAG
│   └── hello_world.py                 # Original demo DAG (kept temporarily for reference)
├── src/
│   └── financial_news/                # Reusable pipeline package, mounted into Airflow containers
│       ├── ingestion/rss_extractor.py
│       ├── processing/normalization.py
│       └── storage/document_loader.py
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

### 4. Check the indexed articles

```bash
curl -s "http://localhost:9200/financial_news/_count?pretty"
curl -s "http://localhost:9200/financial_news/_search?size=5&pretty"
```

## Notes

- This configuration is for **local development only**. Elasticsearch security is turned off and the default Airflow credentials are used.
- The Elasticsearch cluster reports `yellow` health. This is expected for a single-node cluster, because replica shards cannot be assigned.
- Articles are collected only from public RSS feeds, in line with each source's terms of use.
