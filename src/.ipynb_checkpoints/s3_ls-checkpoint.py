"""Liste le contenu S3 du projet. Usage : python src/s3_ls.py [raw|processed]"""
import sys, os, datetime
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from config import BUCKET, PREFIX, s3fs_client

fs = s3fs_client()
root = f"{BUCKET}/{PREFIX}" + (f"/{sys.argv[1]}" if len(sys.argv) > 1 else "")
ns = os.environ.get("KUBERNETES_NAMESPACE", "?")
print(f"=== {datetime.datetime.now():%Y-%m-%d %H:%M:%S} | namespace: {ns} | s3://{root}/ ===")
total = 0
for path, info in sorted(fs.find(root, detail=True).items()):
    total += info["size"]
    print(f"{info['size']:>12,d}  s3://{path}")
print(f"TOTAL : {total/1e6:.2f} Mo")
