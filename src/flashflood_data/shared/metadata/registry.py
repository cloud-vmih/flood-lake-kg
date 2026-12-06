"""Versioned source and dataset registry rows for the static landing pipeline."""

from collections.abc import Mapping
from datetime import datetime, timezone
from pathlib import Path

import yaml

_UTC = timezone.utc  # noqa: UP017 - shared code also runs in the Python 3.10 Spark image

from flashflood_data.catalog.models import SourceSpec


def load_dataset_registry(
    path: Path,
    *,
    catalog_name: str,
) -> list[dict[str, object]]:
    """Load dataset contracts independently of the static source inventory."""
    document = yaml.safe_load(path.read_text(encoding="utf-8"))
    valid_from = datetime.fromisoformat(str(document["valid_from"])).astimezone(_UTC)
    access_ref = "config/shared/metadata.yaml#policies.access.bootstrap-root-only"
    retention_ref = "config/shared/metadata.yaml#policies.retention.manual-review"
    if (
        not document["policies"]["access"]["bootstrap-root-only"]
        or not document["policies"]["retention"]["manual-review"]
    ):
        raise ValueError("Meta registry policies must be declared")

    datasets: list[dict[str, object]] = []
    for name, configured in sorted(document["datasets"].items()):
        contract_version = document["contract_version"]
        if isinstance(configured, str):
            description = configured
            quality_policy_id = (
                "landing-verified-object-v1"
                if name.startswith("meta.")
                else "bronze-source-parse-v1"
            )
        elif isinstance(configured, dict):
            description = str(configured.get("description", "")).strip()
            quality_policy_id = str(configured.get("quality_policy_id", "")).strip()
            contract_version = configured.get("contract_version", contract_version)
            if not description or not quality_policy_id:
                raise ValueError(f"dataset contract is incomplete: {name}")
        else:
            raise TypeError(f"dataset contract must be text or mapping: {name}")
        if not isinstance(contract_version, str) or not contract_version.strip():
            raise ValueError(f"dataset contract version must be nonempty text: {name}")
        datasets.append(
            {
                "dataset_id": f"{catalog_name}.{name}",
                "contract_version": contract_version.strip(),
                "layer": name.split(".", 1)[0],
                "description": description,
                "owner": document["owner"],
                "source_id": None,
                "schema_ref": f"docs/schema_contract/data.md#{name}",
                "data_classification": "internal",
                "license_id": None,
                "retention_policy_ref": retention_ref,
                "freshness_sla_minutes": None,
                "quality_policy_id": quality_policy_id,
                "access_policy_ref": access_ref,
                "valid_from": valid_from,
                "valid_to": None,
            }
        )
    return datasets


def load_static_registry(
    path: Path,
    specifications: Mapping[str, SourceSpec],
    *,
    catalog_name: str,
) -> tuple[list[dict[str, object]], list[dict[str, object]]]:
    """Join curated providers to actual source versions and declared dataset contracts."""
    document = yaml.safe_load(path.read_text(encoding="utf-8"))
    source_config = document["sources"]
    if set(source_config) != set(specifications):
        raise ValueError("Meta registry source IDs do not match source specifications")
    valid_from = datetime.fromisoformat(str(document["valid_from"])).astimezone(_UTC)
    sources = [
        {
            "source_id": source_id,
            "source_version": str(spec.version),
            "provider": source_config[source_id]["provider"],
            "dataset": source_config[source_id]["dataset"],
            "license_uri": source_config[source_id].get("license_uri"),
            "coverage_ref": source_config[source_id].get("coverage_ref"),
            "refresh_sla_minutes": source_config[source_id].get("refresh_sla_minutes"),
            "valid_from": valid_from,
            "valid_to": None,
        }
        for source_id, spec in sorted(specifications.items())
    ]
    datasets = load_dataset_registry(path, catalog_name=catalog_name)
    return sources, datasets
