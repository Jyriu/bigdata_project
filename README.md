# Big Data project — Heures de forte chaleur dans 5 villes françaises (2024-2025)

## Auteurs
- NOM1 Prénom1
- NOM2 Prénom2

## Prérequis
- Compte Onyxia, service **Jupyter-pyspark** lancé (Spark et identifiants S3 préconfigurés).
- `pip install -r src/requirements.txt`
- Accès internet sortant vers `archive-api.open-meteo.com`.

## Dataset
- **Nom** : Open-Meteo Historical Weather API (réanalyse ERA5), horaire : `temperature_2m`, `precipitation`, `wind_speed_10m`
- **URL** : https://open-meteo.com/en/docs/historical-weather-api
- **Licence** : CC BY 4.0
- **Date de téléchargement** : 2026-12-11
- **Taille** : 5 CSV, 87 720 lignes, X,XX Mo

## Problème
Parmi Paris, Lyon, Marseille, Lille et Toulouse, quelle ville a compté le plus d'heures au-dessus de 30 °C en 2024 et en 2025 ?
Le résultat est calculé avec Spark puis recalculé indépendamment avec DuckDB à partir des données brutes.

## Chemins S3
- Brut : `s3://user-s-yezza-ece/bigdata_project/raw/` (`<ville>.csv` + `<ville>.metadata.json` avec SHA-256)
- Traité : `s3://user-s-yezza-ece/bigdata_project/processed/hot_hours/year=*/` (Parquet)
- Qualité : `s3://user-s-yezza-ece/bigdata_project/processed/quality_report/`
- Benchmark : `s3://user-s-yezza-ece/bigdata_project/processed/benchmarks/`

## Reproduction
```bash
git clone <URL_DU_REPO> && cd bigdata_project
export BUCKET=user-s-yezza-ece
pip install -r src/requirements.txt
bash src/run_all.sh
```
Étapes séparées (chaque étape peut être relancée seule, les écritures sont en overwrite) :
```bash
cd src
python 01_ingest.py      # API -> S3 raw/
python 02_process.py     # Spark : qualité + agrégation -> S3 processed/
python 03_verify.py      # SHA-256 + recalcul DuckDB indépendant
python 04_benchmark.py   # pandas vs DuckDB vs Spark, x1/x10/x100
python s3_ls.py          # contenu du bucket
```
