# ingestion/curate_trials.py
import os
import pathlib
import datetime as dt
import pandas as pd

BASE = os.getenv("LOCAL_DATA_PATH", "/opt/airflow/data")

def _today_str():
    return os.getenv("CT_DATE", dt.date.today().strftime("%Y-%m-%d"))

def _dt_dir(stage, day):
    p = os.path.join(BASE, stage, f"dt={day}")
    pathlib.Path(p).mkdir(parents=True, exist_ok=True)
    return p

def curate_clinical_trials():
    day = _today_str()

    clean_dir = _dt_dir("clean", day)
    clean_csv = os.path.join(clean_dir, "clinical_trials_clean.csv")

    curated_dir = _dt_dir("curated", day)
    curated_parquet = os.path.join(curated_dir, "clinical_trials_curated.parquet")

    if not os.path.exists(clean_csv):
        print(f"[CURATED] ⚠️ Fichier clean introuvable : {clean_csv}")
        return

    df = pd.read_csv(clean_csv)

    # ---- Règles métier légères ----
    # 1) status standardisé (petit vocabulaire)
    status_map = {
        "Completed": "completed",
        "Recruiting": "recruiting",
        "Not yet recruiting": "not_yet_recruiting",
        "Active (not recruiting)": "active_not_recruiting",
        "Terminated": "terminated",
        "Withdrawn": "withdrawn",
        "Unknown": "unknown",
    }
    df["status_std"] = (
        df["status"]
        .fillna("")
        .str.strip()
        .map(lambda s: status_map.get(s, s.lower().replace(" ", "_")))
    )

    # 2) phase -> phase_num (entier ou NA)
    def phase_to_num(p):
        if not isinstance(p, str):
            return pd.NA
        p = p.strip().lower()
        # gère "phase i", "phase ii", "phase 2", etc.
        if "phase i/ii" in p: return 1.5
        if "phase ii/iii" in p: return 2.5
        if "phase i"   in p:   return 1
        if "phase ii"  in p:   return 2
        if "phase iii" in p:   return 3
        if "phase iv"  in p:   return 4
        if p in ("early phase 1", "phase 0"): return 0
        return pd.NA

    df["phase_num"] = df["phase"].apply(phase_to_num)

    # 3) année de début
    df["start_date"] = pd.to_datetime(df["start_date"], errors="coerce")
    df["year_start"] = df["start_date"].dt.year

    # colonnes finales (tu peux en garder plus si tu veux)
    final_cols = [
        "study_id","title","status_std","phase","phase_num",
        "start_date","end_date","year_start","country","sponsor"
    ]
    df_final = df[final_cols]

    # écrire en parquet
    df_final.to_parquet(curated_parquet, index=False)
    print(f"[CURATED OK] {len(df_final)} lignes → {curated_parquet}")

if __name__ == "__main__":
    curate_clinical_trials()
