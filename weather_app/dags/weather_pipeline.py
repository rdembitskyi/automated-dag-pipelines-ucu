"""Registers per-city ingestion + processing DAG pairs from the cities config.
Adding/removing a city is a YAML edit; the factory regenerates the DAGs.
"""

from weather_app.dags.dag_factories import make_ingestion_dag, make_processing_dag
from weather_app.src.config_loader import load_config


def _register(dag) -> None:
    """Expose the DAG to Airflow's discovery via this module's globals."""
    globals()[dag.dag_id] = dag


for cfg in load_config()["cities"]:
    _register(make_ingestion_dag(**cfg))
    _register(make_processing_dag(**cfg))
