from datetime import datetime
import os, sys
from airflow import DAG
from airflow.operators.python import PythonOperator

# Ajout du path pour Docker
sys.path.append("/opt/airflow")

# Imports de tes modules
from ingestion.fetch_clinical_trials import run_local_ingestion
from ingestion.clean_trials import clean_clinical_trials
from ingestion.curate_trials import curate_clinical_trials
# Import du module de chargement
from ingestion.load_curated_to_staging import load_curated_to_snowflake

def with_ct_date(callable_):
    """Passe la date d'exécution du DAG via variable d'environnement"""
    def _inner(ds: str, **kwargs):
        print(f"Exécution pour la date : {ds}")
        os.environ["CT_DATE"] = ds
        return callable_()
    return _inner

with DAG(
    dag_id="ct_ingest_local_dag",  # J'ai remis le nom original
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["clinical-trials", "snowflake", "etl"],
    default_args={
        "owner": "airflow",
        "retries": 0
    }
) as dag:

    # 1. Extraction API -> JSONL
    ingest = PythonOperator(
        task_id="ingest_raw",
        python_callable=with_ct_date(run_local_ingestion),
        op_kwargs={"ds": "{{ ds }}"},
    )

    # 2. Nettoyage JSONL -> CSV
    clean = PythonOperator(
        task_id="clean_to_csv",
        python_callable=with_ct_date(clean_clinical_trials),
        op_kwargs={"ds": "{{ ds }}"},
    )

    # 3. Transformation CSV -> Parquet
    curate = PythonOperator(
        task_id="curate_to_parquet",
        python_callable=with_ct_date(curate_clinical_trials),
        op_kwargs={"ds": "{{ ds }}"},
    )

    # 4. Chargement Parquet -> Snowflake
    load_snow = PythonOperator(
        task_id="load_to_snowflake",
        python_callable=with_ct_date(load_curated_to_snowflake),
        op_kwargs={"ds": "{{ ds }}"},
    )

    # Définition de l'ordre
    ingest >> clean >> curate >> load_snow