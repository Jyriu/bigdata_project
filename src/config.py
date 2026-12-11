"""Configuration commune. Sur Onyxia, les identifiants S3 sont déjà dans l'environnement."""
import os

BUCKET = os.environ.get("BUCKET")
if not BUCKET:
    raise SystemExit("Définis d'abord ton bucket : export BUCKET=<ton_identifiant_onyxia>")

PREFIX = "bigdata_project"
RAW = f"{BUCKET}/{PREFIX}/raw"
PROCESSED = f"{BUCKET}/{PREFIX}/processed"
ENDPOINT = os.environ["AWS_S3_ENDPOINT"].replace("https://", "").replace("http://", "")

CITIES = {
    "Paris": (48.8566, 2.3522),
    "Lyon": (45.7640, 4.8357),
    "Marseille": (43.2965, 5.3698),
    "Lille": (50.6292, 3.0573),
    "Toulouse": (43.6047, 1.4442),
}
START, END = "2024-01-01", "2025-12-31"
THRESHOLD_C = 30.0


def s3fs_client():
    import s3fs
    return s3fs.S3FileSystem(
        client_kwargs={"endpoint_url": f"https://{ENDPOINT}"},
        key=os.environ["AWS_ACCESS_KEY_ID"],
        secret=os.environ["AWS_SECRET_ACCESS_KEY"],
        token=os.environ.get("AWS_SESSION_TOKEN"),
    )
