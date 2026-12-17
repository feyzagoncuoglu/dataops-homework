# DataOps Pipeline — RustFS → Pandas → PostgreSQL

Daily store transactions land in object storage dirty. This repository cleans them with Pandas and
loads them into PostgreSQL for business users. Code goes from `dev` to `main` through a reviewed
Pull Request; Airflow picks up every merge to `main` automatically.

```
 GitHub  dev ──PR (CI + review)──► main
                                     │  GitDagBundle: Airflow reads dags/ from main
                                     ▼
 Airflow  dataops_pipeline  (checks main every 5 min, runs on a new commit)
   check_new_commit ─► deploy_code_to_spark_client ─► clean_and_load ─► mark_commit_deployed
                         │ SSHOperator                 │ SSHOperator
                         ▼                             ▼
                     spark_client: git reset to     spark_client: python3 app/clean_transactions.py
                     the merged commit,             RustFS  s3://dataops-bronze/raw/dirty_store_transactions.csv
                     pip install requirements         → pandas cleaning
                                                      → PostgreSQL traindb.public.clean_data_transactions (full load)
```

## Repository layout

| Path | Purpose |
|:--|:--|
| `dags/dataops_pipeline_dag.py` | Airflow 3 DAG (read by GitDagBundle from `main`) |
| `app/clean_transactions.py` | Pandas application: read from RustFS, clean, full load to PostgreSQL |
| `app/requirements.txt` | Libraries the app needs on `spark_client` (installed by the DAG) |
| `scripts/upload_to_rustfs.py` | Data generator: downloads the CSV and uploads it to RustFS |
| `tests/test_clean_transactions.py` | Unit tests for the cleaning rules and the S3 read |
| `.github/workflows/ci.yml` | CI: flake8 + pytest on every PR to `main` and push to `dev` |

## Run the tests locally

```bash
pip install -r requirements-dev.txt
pytest -v
flake8 app scripts tests
```

Setup instructions (RustFS, Airflow, connections, GitHub) are in
[`dataops_homework_solution.md`](dataops_homework_solution.md).
