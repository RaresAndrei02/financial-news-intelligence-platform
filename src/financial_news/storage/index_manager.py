"""Creation of versioned Elasticsearch indexes and their aliases."""

import json
import logging
from pathlib import Path

logger = logging.getLogger(__name__)

MAPPINGS_DIR = Path(__file__).parent / "mappings"

RAW_ALIAS = "financial_news_raw"
RAW_INDEX = "financial_news_raw_v1"
PROCESSED_ALIAS = "financial_news"
PROCESSED_INDEX = "financial_news_v1"


def load_mapping(index_name: str) -> dict:
    """Read the index definition stored in mappings/<index_name>.json."""
    path = MAPPINGS_DIR / f"{index_name}.json"
    with path.open(encoding="utf-8") as f:
        return json.load(f)


def create_index_if_missing(es, index_name: str) -> bool:
    """Create the index with its explicit mapping if it does not exist.

    Returns True if the index was created, False if it already existed.
    """
    if es.indices.exists(index=index_name):
        logger.info("Index '%s' already exists", index_name)
        return False

    definition = load_mapping(index_name)
    es.indices.create(
        index=index_name,
        mappings=definition["mappings"],
        settings=definition.get("settings"),
    )
    logger.info("Created index '%s'", index_name)
    return True


def point_alias(es, alias: str, index_name: str) -> None:
    """Make `alias` point only to `index_name`, switching atomically."""
    alias_exists = es.indices.exists_alias(name=alias)

    if es.indices.exists(index=alias) and not alias_exists:
        raise RuntimeError(
            f"'{alias}' is a concrete index, not an alias; migrate it before creating the alias"
        )

    actions = []
    if alias_exists:
        for current_index in es.indices.get_alias(name=alias):
            if current_index != index_name:
                actions.append({"remove": {"index": current_index, "alias": alias}})
    actions.append({"add": {"index": index_name, "alias": alias}})

    es.indices.update_aliases(actions=actions)
    logger.info("Alias '%s' now points to '%s'", alias, index_name)
