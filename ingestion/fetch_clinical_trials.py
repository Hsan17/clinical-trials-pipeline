# ingestion/fetch_clinical_trials.py
import os, json, datetime, pathlib, time, traceback

BASE = os.getenv("LOCAL_DATA_PATH", "/opt/airflow/data")

def _today_dir() -> str:
    d = datetime.date.today().strftime("%Y-%m-%d")
    path = os.path.join(BASE, "raw", f"dt={d}")
    pathlib.Path(path).mkdir(parents=True, exist_ok=True)
    return path

def _norm(it: dict) -> dict:
    """Normalise les champs (quelle que soit la source)."""
    return {
        "study_id": it.get("study_id"),
        "title": it.get("title"),
        "status": it.get("status"),
        "phase": it.get("phase"),
        "start_date": it.get("start_date"),
        "end_date": it.get("end_date"),
        "country": it.get("country"),
        "sponsor": it.get("sponsor"),
    }

def _fetch_v2(n=50, topic="heart"):
    """API moderne v2."""
    import requests
    # Documentation v2: /api/v2/studies
    fields = ",".join([
        "NCTId","BriefTitle","OverallStatus","Phase",
        "StartDate","CompletionDate","LocationCountry","LeadSponsorName"
    ])
    url = (
        "https://clinicaltrials.gov/api/v2/studies"
        f"?query.term={topic}"
        f"&pageSize={n}"
        f"&fields={fields}"
    )
    headers = {"User-Agent": "ct-demo/1.0"}
    r = requests.get(url, timeout=30, headers=headers)
    r.raise_for_status()
    obj = r.json()
    items = obj.get("studies", [])
    out = []
    for s in items:
        # v2: champs imbriqués ; on accède en défensif
        def get(d, *keys):
            for k in keys:
                d = d.get(k) if isinstance(d, dict) else None
                if d is None:
                    return None
            return d
        out.append(_norm({
            "study_id"  : get(s, "protocolSection", "identificationModule", "nctId"),
            "title"     : get(s, "protocolSection", "identificationModule", "briefTitle"),
            "status"    : get(s, "protocolSection", "statusModule", "overallStatus"),
            "phase"     : get(s, "protocolSection", "designModule", "phases", 0),
            "start_date": get(s, "protocolSection", "statusModule", "startDateStruct", "date"),
            "end_date"  : get(s, "protocolSection", "statusModule", "completionDateStruct", "date"),
            "country"   : get(s, "protocolSection", "contactsLocationsModule", "locations", 0, "country"),
            "sponsor"   : get(s, "protocolSection", "sponsorCollaboratorsModule", "leadSponsor", "name"),
        }))
    return out

def _fetch_classic(n=50, topic="heart"):
    """API 'classic' (ancienne)."""
    import requests
    fields = [
        "NCTId","BriefTitle","OverallStatus","Phase",
        "StartDate","CompletionDate","LocationCountry","LeadSponsorName"
    ]
    base = "https://classic.clinicaltrials.gov/api/query/study_fields"
    url = (
        f"{base}?expr={topic}"
        f"&min_rnk=1&max_rnk={n}"
        f"&fmt=json&fields={','.join(fields)}"
    )
    headers = {"User-Agent": "ct-demo/1.0"}
    r = requests.get(url, timeout=30, headers=headers)
    r.raise_for_status()
    data = r.json()["StudyFieldsResponse"]["StudyFields"]

    def first(it, k):
        v = it.get(k)
        return v[0] if isinstance(v, list) and v else None

    out = []
    for it in data:
        out.append(_norm({
            "study_id"  : first(it, "NCTId"),
            "title"     : first(it, "BriefTitle"),
            "status"    : first(it, "OverallStatus"),
            "phase"     : first(it, "Phase"),
            "start_date": first(it, "StartDate"),
            "end_date"  : first(it, "CompletionDate"),
            "country"   : first(it, "LocationCountry"),
            "sponsor"   : first(it, "LeadSponsorName"),
        }))
    return out

def fetch(n=50, topic="heart"):
    """
    Stratégie robuste :
    1) tente API v2
    2) si erreur → tente classic
    3) sinon → fallback local
    """
    try:
        import requests  # lazy import
        for name, fn in (("v2", _fetch_v2), ("classic", _fetch_classic)):
            try:
                rows = fn(n=n, topic=topic)
                print(f"[fetch] OK from {name}: {len(rows)} rows")
                return rows
            except Exception as e:
                print(f"[fetch] {name} failed: {e}")
                time.sleep(1)
        raise RuntimeError("All remote sources failed")
    except Exception:
        print("[fetch] Fallback local (trace) :")
        traceback.print_exc()
        return [_norm({
            "study_id":"CT-0001","title":"Breast Cancer Phase II","status":"Recruiting",
            "phase":"Phase II","start_date":"2021-05-01","end_date":None,
            "country":"US","sponsor":"ACME"
        })]

def run_local_ingestion():
    out_dir = _today_dir()
    out_path = os.path.join(out_dir, "clinical_trials.jsonl")
    n = int(os.getenv("CT_LIMIT", "50"))
    topic = os.getenv("CT_TOPIC", "heart")
    rows = fetch(n=n, topic=topic)
    with open(out_path, "w", encoding="utf-8") as f:
        for r in rows:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    print(f"[INGESTION OK] {len(rows)} lignes → {out_path}")

if __name__ == "__main__":
    run_local_ingestion()


