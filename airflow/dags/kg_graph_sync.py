"""Airflow DAG entrypoint for the versioned Silver to Neo4j projection."""

from flashflood_data.pipelines.knowledge_graph.airflow import kg_graph_sync

__all__ = ["kg_graph_sync"]
