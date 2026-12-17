# DataOps Assignment Instructions
## Problem
In this task, you will step into the role of a Data Engineer to build a data pipeline designed for processing and delivering clean data to end-users. The goal is to handle daily incoming datasets stored in object storage, clean the data, and load it into a database for business users to consume.

As a Data Engineer, your responsibilities will involve implementing the steps detailed below to ensure seamless ingestion, transformation, and delivery of high-quality data. This assignment will test your ability to work with modern data engineering tools and frameworks, including RustFS, Airflow, Pandas/PySpark, and CI/CD pipelines.


## Dataset Upload:
Download the dataset from the following URL:
https://raw.githubusercontent.com/erkansirin78/datasets/refs/heads/master/dirty_store_transactions.csv

Upload this dataset to the RustFS `dataops-bronze` bucket as the object `raw/dirty_store_transactions.csv`. You can upload the file manually or use a data-generator.

## Create a GitHub Repository:
Set up a new GitHub repository to manage your project.
Perform all your development tasks on the `dev` branch of the repository.

## Branch Management:
Merge the changes from the dev branch to the `main` branch via a Pull Request (PR). Ensure all PRs are reviewed and approved before merging.

## Trigger Airflow Workflows:
Any changes merged into the main branch must automatically trigger the Airflow workflow.

## Data Cleaning:

Use **Pandas** or **PySpark** for cleaning the dirty_store_transactions.csv file.
Ensure the cleaning script is capable of handling missing values, duplicates, and any other data quality issues.

## Code Execution Environment

Execute your **Pandas/PySpark** application within the `spark_client` container using `SSHOperator` in an Airflow DAG.

## Data Sink
Ensure that your application reads data from the object storage and writes the cleaned data into a PostgreSQL `traindb` database, `public` schema, `clean_data_transactions` table. Since the data size is small you can perform `full load` when trigger the pipeline.

## Automation of Code Deployment:
**Do not manually transfer** the Pandas/PySpark application code or DAG files to the airflow or spark_client containers.
Ensure that changes in the main branch are automatically integrated and deployed to the respective environments.

## Continuous Integration and Deployment:
Use `Git` and the Airflow Git DAG bundle (`GitDagBundle`) for Continuous Integration (CI): Airflow reads the DAGs from the `main` branch of your repository.
Use Airflow for Continuous Deployment (CD) to execute workflows triggered by repository changes.
---

# Solution

## Architecture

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

| Requirement | How it is met |
|:--|:--|
| Dataset in RustFS | `scripts/upload_to_rustfs.py` creates `dataops-bronze` and uploads `raw/dirty_store_transactions.csv` |
| Development on `dev` | All commits go to `dev` |
| Reviewed PR to `main` | Branch protection on `main`: PR required, 1 approval, CI check must pass |
| CI | GitHub Actions runs flake8 + pytest on every PR; Airflow reads DAGs from `main` with **GitDagBundle** |
| Merge to `main` triggers Airflow | `check_new_commit` compares the latest `main` commit with the last deployed one; a new commit runs the pipeline, otherwise the run is skipped |
| No manual code transfer | DAG: GitDagBundle pulls it. App: `deploy_code_to_spark_client` runs `git fetch` + `git reset --hard <merged commit>` inside `spark_client` |
| Pandas in `spark_client` via SSHOperator | `clean_and_load` runs `python3 app/clean_transactions.py` over SSH |
| Sink | `traindb.public.clean_data_transactions`, full load (`if_exists="replace"`) in one transaction |

## 1. Dataset upload to RustFS

Either upload the file in the RustFS console (bucket `dataops-bronze`, object `raw/dirty_store_transactions.csv`)
or run the data generator from the host:

```bash
pip install boto3
RUSTFS_ENDPOINT=http://localhost:9000 RUSTFS_ACCESS_KEY=rustfsadmin RUSTFS_SECRET_KEY=rustfsadmin \
  python scripts/upload_to_rustfs.py
```
```
Created bucket dataops-bronze
Uploaded s3://dataops-bronze/raw/dirty_store_transactions.csv (2609524 bytes)
```

## 2. GitHub repository and branch management

```bash
git init -b main
git add . && git commit -m "Initial DataOps pipeline"
git remote add origin https://github.com/<user>/<repo>.git
git push -u origin main
git checkout -b dev && git push -u origin dev      # all development happens here
```

**Settings → Branches → Add branch protection rule** for `main`:
- Require a pull request before merging → Require approvals: **1**
- Require status checks to pass → **test** (the CI job)

Flow: commit to `dev` → open PR `dev → main` → CI turns green → reviewer approves → merge.
(GitHub does not let you approve your own PR: add a classmate or the instructor as a collaborator to review.)

## 3. Airflow configuration (docker-compose)

In the `x-airflow-common` → `environment` section of `docker-compose.yaml`:

```yaml
    _PIP_ADDITIONAL_REQUIREMENTS: "apache-airflow-providers-git apache-airflow-providers-ssh"
    # Read DAGs from the main branch of the GitHub repo (keeps the local dags/ folder as well)
    AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST: >-
      [{"name": "dags-folder", "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle", "kwargs": {}},
       {"name": "dataops_git", "classpath": "airflow.providers.git.bundles.git.GitDagBundle",
        "kwargs": {"git_conn_id": "git_default", "tracking_ref": "main", "subdir": "dags", "refresh_interval": 60}}]
    AIRFLOW_CONN_GIT_DEFAULT: '{"conn_type": "git", "host": "https://github.com/<user>/<repo>.git"}'
```

Then `docker compose up -d`. For a **private** repo, use `https://<token>@github.com/<user>/<repo>.git` as the host
(the same URL is also used by `spark_client` to pull the code).

Connections (Admin → Connections):

| Conn Id | Type | Values |
|:--|:--|:--|
| `git_default` | Git | from the env var above |
| `spark_ssh_conn` | SSH | Host `spark_client`, Port `22`, Login / Password of the spark_client SSH user, Extra `{"no_host_key_check": true}` |
| `rustfs_conn` | Amazon Web Services | Login = access key, Password = secret key, Extra `{"endpoint_url": "http://rustfs:9000"}` |
| `postgresql_conn` | Postgres | Host `postgres`, Database `traindb`, Login `train`, Password `Ankara06`, Port `5432` (from homework 1) |

`spark_client` needs `git`, `python3` and `pip` (one-time environment setup, not code transfer):
`docker compose exec -u root spark_client bash -c "apt-get update && apt-get install -y git python3-pip"`.

## 4. Data cleaning (`app/clean_transactions.py`)

Profiling the raw file showed:

| Problem in the raw data | Example | Fix |
|:--|:--|:--|
| Exact duplicate rows | 31,912 of 37,853 rows | `drop_duplicates` (after cleaning, so noisy copies also match) |
| Noise characters in `STORE_LOCATION` | `New York(`, `Miami*`, `New York"` | keep letters/spaces only, title case → 5 cities |
| Suffix noise in `PRODUCT_ID` | `72619323C`, `52503356^` | keep digits only (each 8-digit id has exactly one variant, so nothing is merged wrongly) |
| Prices stored as text | `$31`, `$20.77` | strip `$`, convert to numeric |
| Text date | `2019-11-26` | convert to `date` |

Generic rules so future daily files are handled as well:
- Whitespace trimmed; empty strings, `null`, `NaN`, `None`, `?` treated as missing.
- Missing prices derived where possible (`sp = mrp − discount`, etc.); missing `store_location` filled from the same `store_id`.
- Rows still missing a key field or price are dropped; invalid numbers / dates become missing and are dropped.
- Business rules: no negative prices, `discount ≤ mrp`, `cp ≤ mrp`, `sp = mrp − discount`.
- Run aborts (table untouched) if cleaning returns 0 rows; row count is verified after loading.

Row counts per step: `{'input': 37853, 'after_missing': 37853, 'after_rules': 37853, 'after_duplicates': 5941}`

Unit tests (`pytest -v`): 7 passed.

## 5. DAG (`dags/dataops_pipeline_dag.py`)

| Task | Operator | What it does |
|:--|:--|:--|
| `check_new_commit` | ShortCircuitOperator | `git ls-remote` on `main`; continues only if the commit is new (or the run is manual) |
| `deploy_code_to_spark_client` | SSHOperator | clone once, then `git fetch` + `git reset --hard <commit>`; `pip install -r app/requirements.txt` |
| `clean_and_load` | SSHOperator | `python3 app/clean_transactions.py` with credentials from Airflow connections |
| `mark_commit_deployed` | PythonOperator | saves the commit in Variable `dataops_last_deployed_sha` |

`schedule="*/5 * * * *"`, `catchup=False`, `max_active_runs=1`.
A merge to `main` is picked up within ~5 minutes: GitDagBundle refreshes the DAG, `check_new_commit` sees the new
commit, the new code is deployed to `spark_client` and the pipeline runs. Runs without a new commit are skipped.

![alt](dag_graph.png)

## 6. Verification

```sql
SELECT COUNT(*) FROM public.clean_data_transactions;
```
```
 count
-------
  5941
```

```sql
SELECT * FROM public.clean_data_transactions LIMIT 5;
```
```
 store_id | store_location | product_category | product_id |  mrp  |  cp   | discount |  sp   |    date
----------+----------------+------------------+------------+-------+-------+----------+-------+------------
 BE1054   | Houston        | Cosmetics        | 39945983   | 38.00 | 24.32 |     1.90 | 36.10 | 2019-11-26
 BE1054   | Houston        | Cosmetics        | 42080078   | 85.00 | 63.75 |     8.50 | 76.50 | 2019-11-26
 BE1054   | Houston        | Cosmetics        | 56582031   | 78.00 | 51.48 |     7.02 | 70.98 | 2019-11-26
 BE1054   | Houston        | Cosmetics        | 75519714   | 20.00 | 14.40 |     0.40 | 19.60 | 2019-11-26
 BE1054   | Houston        | Cosmetics        | 78010864   | 35.00 | 23.10 |     3.50 | 31.50 | 2019-11-26
```

```sql
SELECT store_location, COUNT(*) AS rows, ROUND(SUM(sp), 2) AS total_sales
FROM public.clean_data_transactions GROUP BY 1 ORDER BY 2 DESC;
```
```
 store_location | rows | total_sales
----------------+------+-------------
 Washington     | 1434 |    75133.02
 Miami          | 1209 |    61882.56
 New York       | 1152 |    59346.27
 Denver         | 1091 |    56800.42
 Houston        | 1055 |    55467.40
```

```sql
-- data quality check: no duplicates and no noise characters left
SELECT COUNT(*) - COUNT(DISTINCT (store_id, product_id, mrp, cp, discount, sp, date)) AS duplicate_rows,
       COUNT(*) FILTER (WHERE store_location ~ '[^A-Za-z ]' OR product_id ~ '\D')   AS dirty_values
FROM public.clean_data_transactions;
```
```
 duplicate_rows | dirty_values
----------------+--------------
              0 |            0
```

![alt](pr_merged.png)
![alt](psql_result.png)
