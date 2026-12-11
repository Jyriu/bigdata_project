"""Étape 1 : télécharge les données horaires Open-Meteo (5 villes, 2024-2025, UTC)
et les dépose telles quelles sur S3 (raw/), avec un metadata.json (source, date, SHA-256)."""
import csv, io, json, time, datetime, hashlib, os, requests
from config import CITIES, START, END, RAW, BUCKET, s3fs_client

URL = "https://archive-api.open-meteo.com/v1/archive"
fs = s3fs_client()
ns = os.environ.get("KUBERNETES_NAMESPACE", "?")
print(f"=== {datetime.datetime.now():%Y-%m-%d %H:%M:%S} | namespace: {ns} | bucket: {BUCKET} ===")
total_bytes, t0 = 0, time.time()

for city, (lat, lon) in CITIES.items():
    params = dict(latitude=lat, longitude=lon, start_date=START, end_date=END,
                  hourly="temperature_2m,precipitation,wind_speed_10m", timezone="GMT")
    r = requests.get(URL, params=params, timeout=60)
    r.raise_for_status()
    h = r.json()["hourly"]
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(["time_utc", "city", "temperature_2m", "precipitation", "wind_speed_10m"])
    for row in zip(h["time"], [city] * len(h["time"]), h["temperature_2m"], h["precipitation"], h["wind_speed_10m"]):
        w.writerow(row)
    data = buf.getvalue().encode()
    total_bytes += len(data)
    path = f"{RAW}/{city.lower()}.csv"
    with fs.open(path, "wb") as f:
        f.write(data)
    meta = {"source": URL, "params": params, "downloaded_at": datetime.datetime.now().isoformat(timespec="seconds"),
            "rows": len(h["time"]), "bytes": len(data), "sha256": hashlib.sha256(data).hexdigest()}
    with fs.open(f"{RAW}/{city.lower()}.metadata.json", "w") as f:
        json.dump(meta, f, indent=2)
    print(f"  {city:10s} {len(h['time'])} lignes  {len(data)/1e6:.2f} Mo  sha256={meta['sha256'][:16]}...  -> s3://{path}")
    time.sleep(1)

print(f"TOTAL brut : {total_bytes/1e6:.2f} Mo (limite du sujet : 1 à 5 Mo) — {time.time()-t0:.1f} s")
assert 1e6 <= total_bytes <= 5e6, "Taille hors limites du sujet !"
