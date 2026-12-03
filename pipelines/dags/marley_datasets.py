"""Airflow Datasets chaining the MARLEY DAGs (data-aware scheduling):

bronze_ingestion --BRONZE--> silver_gold --GOLD--> eta_retraining
"""

from __future__ import annotations

from airflow.datasets import Dataset

BRONZE = Dataset("s3a://lakehouse/bronze")
GOLD = Dataset("postgres://marley/serving/port_arrivals")
