"""Airflow DAG entrypoint for Gold basin SCS-CN reference percentiles."""

from flashflood_data.pipelines.gold_scs_cn_reference.airflow import gold_basin_scs_cn_reference

__all__ = ["gold_basin_scs_cn_reference"]
