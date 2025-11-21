import glob
import pandas as pd
import pyarrow.parquet as pq

# 1) trouver le dernier fichier curated
files = sorted(glob.glob("data/curated/**/clinical_trials_curated.parquet", recursive=True))
if not files:
    raise SystemExit("Aucun fichier Parquet trouvé dans data/curated/**/")
path = files[-1]
print(f"\nDernier fichier trouvé:\n  {path}\n")

# 2) lire le schéma Parquet (rapide)
table = pq.read_table(path)
print("=== Schéma Parquet ===")
print(table.schema)

# 3) jeter un œil aux 5 premières lignes + dtypes pandas
df = pd.read_parquet(path)
print("\n=== Aperçu (5 lignes) ===")
print(df.head())
print("\n=== dtypes pandas ===")
print(df.dtypes)
