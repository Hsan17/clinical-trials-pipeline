import os, json, pathlib, datetime
import pandas as pd

BASE = os.getenv("LOCAL_DATA_PATH", "/opt/airflow/data")

def _today_dir(stage="raw"):
    """
    Renvoie le chemin du dossier du jour (raw/clean/curated)
    """
    d = datetime.date.today().strftime("%Y-%m-%d")
    path = os.path.join(BASE, stage, f"dt={d}")
    pathlib.Path(path).mkdir(parents=True, exist_ok=True)
    return path

def clean_clinical_trials():
    # dossier "raw" du jour
    raw_dir = _today_dir("raw")
    raw_path = os.path.join(raw_dir, "clinical_trials.jsonl")

    # dossier "clean" du jour
    clean_dir = _today_dir("clean")
    clean_path = os.path.join(clean_dir, "clinical_trials_clean.csv")

    # Lire le JSONL
    rows = []
    with open(raw_path, "r", encoding="utf-8") as f:
        for line in f:
            rows.append(json.loads(line))

    df = pd.DataFrame(rows)

    # Garder seulement les colonnes utiles
    keep_cols = ["study_id","title","status","phase","start_date","end_date","country","sponsor"]
    df = df[keep_cols]

    # Nettoyage texte
    for col in ["study_id","title","status","phase","country","sponsor"]:
        df[col] = df[col].astype(str).str.strip().replace({"None": "", "nan": ""})

    # Uniformiser "status"
    df["status"] = df["status"].str.title()  # Completed, Recruiting...

    # Dates -> datetime puis string YYYY-MM-DD
    for col in ["start_date","end_date"]:
        df[col] = pd.to_datetime(df[col], errors="coerce").dt.date

    # Supprimer doublons sur study_id
    df = df.drop_duplicates(subset=["study_id"], keep="first")

    # Supprimer lignes sans ID ni titre
    df = df[~((df["study_id"] == "") & (df["title"] == ""))]

    # Sauvegarder en CSV
    df.to_csv(clean_path, index=False, encoding="utf-8")

    print(f"[CLEAN OK] {len(df)} lignes nettoyées → {clean_path}")


if __name__ == "__main__":
    clean_clinical_trials()
