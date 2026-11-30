"""Loading and validation of the news source configuration (config/sources.yaml)."""

import logging
import os
import re
from pathlib import Path

import yaml

logger = logging.getLogger(__name__)

SOURCES_FILE_ENV = "FINANCIAL_NEWS_SOURCES_FILE"
DEFAULT_SOURCES_FILE = "/opt/airflow/config/sources.yaml"

REQUIRED_FIELDS = ("id", "name", "type", "url", "category")
SUPPORTED_TYPES = {"rss"}
ID_PATTERN = re.compile(r"^[a-z0-9_]+$")
BUILT_IN_DEFAULTS = {"enabled": True, "max_items": 20, "timeout_seconds": 20}


class SourceConfigError(ValueError):
    """Raised when sources.yaml is missing or invalid."""


def sources_file_path() -> Path:
    """Path of sources.yaml; can be overridden with FINANCIAL_NEWS_SOURCES_FILE."""
    return Path(os.environ.get(SOURCES_FILE_ENV, DEFAULT_SOURCES_FILE))


def _validate_source(source: dict, position: int) -> None:
    label = f"source #{position} ({source.get('id', 'no id')})"

    missing = [field for field in REQUIRED_FIELDS if not source.get(field)]
    if missing:
        raise SourceConfigError(f"{label}: missing required fields {missing}")
    if not ID_PATTERN.match(str(source["id"])):
        raise SourceConfigError(f"{label}: id must contain only a-z, 0-9 and _")
    if source["type"] not in SUPPORTED_TYPES:
        raise SourceConfigError(
            f"{label}: type '{source['type']}' not supported (supported: {sorted(SUPPORTED_TYPES)})"
        )
    if not str(source["url"]).startswith(("http://", "https://")):
        raise SourceConfigError(f"{label}: url must start with http:// or https://")
    if not isinstance(source["enabled"], bool):
        raise SourceConfigError(f"{label}: enabled must be true or false")
    for field in ("max_items", "timeout_seconds"):
        value = source[field]
        if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
            raise SourceConfigError(f"{label}: {field} must be a positive integer")


def load_sources(path: Path | str | None = None, include_disabled: bool = False) -> list[dict]:
    """Read, complete with defaults and validate the source configuration.

    Returns the enabled sources (or all of them with include_disabled=True).
    Raises SourceConfigError with a clear message on any problem.
    """
    path = Path(path) if path else sources_file_path()
    if not path.is_file():
        raise SourceConfigError(f"sources file not found: {path}")

    with path.open(encoding="utf-8") as f:
        config = yaml.safe_load(f) or {}

    defaults = {**BUILT_IN_DEFAULTS, **(config.get("defaults") or {})}
    raw_sources = config.get("sources") or []
    if not isinstance(raw_sources, list) or not raw_sources:
        raise SourceConfigError(f"{path}: 'sources' must be a non-empty list")

    sources = []
    seen_ids = set()
    for position, raw_source in enumerate(raw_sources, start=1):
        if not isinstance(raw_source, dict):
            raise SourceConfigError(f"source #{position}: must be a mapping of fields")
        source = {**defaults, **raw_source}
        _validate_source(source, position)
        if source["id"] in seen_ids:
            raise SourceConfigError(f"source #{position}: duplicate id '{source['id']}'")
        seen_ids.add(source["id"])
        sources.append(source)

    selected = sources if include_disabled else [s for s in sources if s["enabled"]]
    logger.info(
        "Loaded %d sources from %s (%d enabled)",
        len(sources), path, sum(s["enabled"] for s in sources),
    )
    return selected
