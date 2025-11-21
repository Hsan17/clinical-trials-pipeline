from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
import os, json

def write_sample_data():
    # Chemin vers ton dossier data/raw
    base = "/opt/airflow/data/raw"
    os.makedirs(base, exist_ok=True)
    path = os.path.join(base, "sample.jsonl")

    records = [
        {"id": 1, "study": "Cancer Trial", "phase": "Phase II"},
        {"id": 2, "study": "Diabetes Trial", "phase": "Phase III"}
    ]

    with open(path, "w", encoding="utf-8") as f:
        for r in records:
            f.write(json.dumps(r) + "\n")

    print(f"[OK] fichier créé: {path}")

# Définition du DAG (la "recette")
with DAG(
    dag_id="first_dag",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,  # tu le lances à la main
    catchup=False,
) as dag:

    task = PythonOperator(
        task_id="write_sample_data",
        python_callable=write_sample_data,
    )
