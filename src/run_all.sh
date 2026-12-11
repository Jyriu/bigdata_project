#!/usr/bin/env bash
# Lance tout le pipeline. Usage : export BUCKET=<identifiant_onyxia> && bash src/run_all.sh
set -euo pipefail
cd "$(dirname "$0")"
export TZ=Europe/Paris
pip install -q -r requirements.txt
mkdir -p ../evidence
python 01_ingest.py                | tee ../evidence/log_01_ingest.txt
python 02_process.py 2>/dev/null   | tee ../evidence/log_02_process.txt
python 03_verify.py                | tee ../evidence/log_03_verify.txt
python 04_benchmark.py 2>/dev/null | tee ../evidence/log_04_benchmark.txt
python s3_ls.py                    | tee ../evidence/log_05_s3.txt
