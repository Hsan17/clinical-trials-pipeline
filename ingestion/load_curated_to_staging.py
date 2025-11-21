# ingestion/load_curated_to_staging.py
import os, glob, sys
import pandas as pd
from pathlib import Path
from dotenv import load_dotenv, find_dotenv
from snowflake.connector import connect
from snowflake.connector.pandas_tools import write_pandas

# -----------------------------
# -----------------------------
# Chargement .env (Optionnel en local, inutile dans Docker)
# -----------------------------
# On essaie de charger .env seulement si les variables ne sont pas déjà là
if not os.environ.get("SNOWFLAKE_ACCOUNT"):
    print("⚠️ Variables d'env non trouvées, tentative de chargement depuis .env local...")
    try:
        ROOT = Path(__file__).resolve().parents[1]
        env_path = find_dotenv(filename=".env", usecwd=True) or str(ROOT / ".env")
        load_dotenv(env_path, override=True)
    except Exception as e:
        print(f"Erreur chargement .env: {e}")

# DEBUG : Affichons ce que le script voit (sans le mot de passe)
print(f"🔍 DEBUG: Account={os.environ.get('SNOWFLAKE_ACCOUNT')}")
print(f"🔍 DEBUG: Warehouse={os.environ.get('SNOWFLAKE_WAREHOUSE')}")
print(f"🔍 DEBUG: Database={os.environ.get('SNOWFLAKE_DATABASE')}")
def get_conn():
    return connect(
        user=os.environ["SNOWFLAKE_USER"],
        password=os.environ["SNOWFLAKE_PASSWORD"],
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        warehouse=os.environ["SNOWFLAKE_WAREHOUSE"],
        database=os.environ["SNOWFLAKE_DATABASE"],
        schema=os.environ.get("SNOWFLAKE_SCHEMA_STAGING", "STAGING"),
        role=os.environ["SNOWFLAKE_ROLE"],
    )

def to_str_safe(x):
    return None if pd.isna(x) else str(x).strip()

# Nouvelle fonction pour sécuriser les dates en string YYYY-MM-DD
def format_date_safe(series):
    # Convertit en datetime, gère les erreurs, puis formatte en string ISO
    return pd.to_datetime(series, errors='coerce').dt.strftime('%Y-%m-%d').replace('NaT', None)

# -----------------------------
# Fonction principale
# -----------------------------
def load_curated_to_snowflake():
    # 1. Récupération de la date et du fichier
    base_path = os.getenv("LOCAL_DATA_PATH", "/opt/airflow/data")
    target_date = os.getenv("CT_DATE")
    
    if not target_date:
        from datetime import date
        target_date = date.today().strftime("%Y-%m-%d")
        print(f"[WARN] Pas de CT_DATE, utilisation de {target_date}")

    file_path = os.path.join(base_path, "curated", f"dt={target_date}", "clinical_trials_curated.parquet")
    
    if not os.path.exists(file_path):
        raise FileNotFoundError(f"Fichier introuvable : {file_path}")
    
    print(f"Lecture du fichier : {file_path}")
    df = pd.read_parquet(file_path)

    # 2. Préparation du DataFrame pour Snowflake
    # On passe tout en majuscules pour matcher les colonnes Snowflake
    out = pd.DataFrame()
    out["STUDY_ID"]    = df["study_id"]
    out["TITLE"]       = df["title"].str.slice(0, 255)
    out["STATUS_STD"]  = df["status_std"]
    
    # Gestion des champs optionnels
    out["PHASE_RAW"]   = df["phase"].map(to_str_safe) if "phase" in df.columns else None
    out["PHASE_NUM"]   = df["phase_num"].map(to_str_safe) if "phase_num" in df.columns else None
    
    # --- CORRECTION CRITIQUE ICI : Dates en String ---
    out["START_DATE"]  = format_date_safe(df["start_date"])
    out["END_DATE"]    = format_date_safe(df["end_date"])
    # -------------------------------------------------

    out["YEAR_START"]  = pd.to_numeric(df["year_start"], errors="coerce").astype("Int64")
    out["COUNTRY_RAW"] = df["country"].map(to_str_safe) if "country" in df.columns else None
    out["SPONSOR"]     = df["sponsor"]

    # 3. Connexion et écriture
    conn = get_conn()
    try:
        db = os.environ['SNOWFLAKE_DATABASE']
        schema = os.environ.get('SNOWFLAKE_SCHEMA_STAGING', 'STAGING')
        table = "CURATED_TRIALS"
        
        print(f"Ecriture vers {db}.{schema}.{table} ...")
        
        success, _, nrows, _ = write_pandas(
            conn,
            out,
            database=db,
            schema=schema,
            table_name=table,
            auto_create_table=False,
            quote_identifiers=False
        )
        
        if success:
            print(f"✅ SUCCÈS : {nrows} lignes insérées dans Snowflake.")
        else:
            raise RuntimeError("❌ Erreur inconnue lors de write_pandas (pas d'exception levée).")
            
    except Exception as e:
        print("❌ ERREUR CRITIQUE LORS DU CHARGEMENT SNOWFLAKE")
        print(e)
        raise e # On relève l'erreur pour qu'Airflow la voie
    finally:
        conn.close()

if __name__ == "__main__":
    load_curated_to_snowflake()