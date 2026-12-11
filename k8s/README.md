Job Kubernetes qui rejoue la vérification indépendante (src/03_verify.py) dans un pod dédié du namespace.
- job-verify.yaml : Job (code par ConfigMap, identifiants S3 par Secret, conteneur non-root, requests/limits explicites)
- run_on_k8s.sh   : crée ConfigMap + Secret, lance le Job, affiche `kubectl get job,pods` et les logs
Lancement : `export BUCKET=user-s-yezza-ece && bash k8s/run_on_k8s.sh`
