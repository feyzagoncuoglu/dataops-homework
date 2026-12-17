"""
DataOps pipeline (Airflow 3).

CI : Airflow reads this file from the `main` branch through GitDagBundle.
CD : every few minutes the DAG checks the latest commit on `main`.
     When there is a new commit (= a PR was merged), it
       1. deploys the code to spark_client   (git clone / reset to that commit)
       2. runs app/clean_transactions.py     (RustFS -> pandas -> PostgreSQL)
       3. remembers the commit as deployed   (Airflow Variable)
     A manual trigger always runs the pipeline.

Connections used (Admin -> Connections):
  git_default      Git        host = https://github.com/<user>/<repo>.git  (same one GitDagBundle uses)
  spark_ssh_conn   SSH        host = spark_client, port 22, login/password of the container
  rustfs_conn      Amazon Web Services   login = access key, password = secret key,
                                         extra = {"endpoint_url": "http://rustfs:9000"}
  postgresql_conn  Postgres   host = postgres, db = traindb, login = train  (from homework 1)
"""
import subprocess
from datetime import datetime, timedelta

from airflow.providers.ssh.operators.ssh import SSHOperator
from airflow.providers.standard.operators.python import PythonOperator, ShortCircuitOperator
from airflow.sdk import DAG, BaseHook, Variable

GIT_CONN_ID = "git_default"
SSH_CONN_ID = "spark_ssh_conn"
BRANCH = "main"
LAST_SHA_VARIABLE = "dataops_last_deployed_sha"
REMOTE_REPO_DIR = "$HOME/dataops-homework"   # checkout location inside spark_client


def check_new_commit(**context):
    """Return the latest commit SHA of `main` if it still needs to run, else False (= skip)."""
    repo_url = BaseHook.get_connection(GIT_CONN_ID).host
    out = subprocess.run(
        ["git", "ls-remote", repo_url, f"refs/heads/{BRANCH}"],
        check=True, capture_output=True, text=True, timeout=60,
    ).stdout.split()
    if not out:
        raise RuntimeError(f"Branch {BRANCH!r} not found in {repo_url}")
    latest_sha = out[0]
    last_sha = Variable.get(LAST_SHA_VARIABLE, default=None)
    run_type = str(context["dag_run"].run_type).lower()

    print(f"latest {BRANCH} commit : {latest_sha}")
    print(f"last deployed commit: {last_sha}")
    print(f"run type            : {run_type}")

    if latest_sha != last_sha or "manual" in run_type:
        return latest_sha          # truthy -> downstream tasks run
    print("No new commit on main, nothing to deploy. Skipping.")
    return False                   # falsy  -> downstream tasks are skipped


def mark_deployed(ti, **_):
    sha = ti.xcom_pull(task_ids="check_new_commit")
    Variable.set(LAST_SHA_VARIABLE, sha)
    print(f"Marked {sha} as deployed.")


SHA = "{{ ti.xcom_pull(task_ids='check_new_commit') }}"

# Runs on spark_client: get the exact commit from GitHub and install requirements.
DEPLOY_COMMAND = f"""
set -e
REPO_DIR="{REMOTE_REPO_DIR}"
if [ ! -d "$REPO_DIR/.git" ]; then
  git clone --branch {BRANCH} "{{{{ conn.{GIT_CONN_ID}.host }}}}" "$REPO_DIR"
fi
cd "$REPO_DIR"
git remote set-url origin "{{{{ conn.{GIT_CONN_ID}.host }}}}"
git fetch --quiet origin {BRANCH}
git reset --hard {SHA}
git log -1 --oneline
PIP_BREAK_SYSTEM_PACKAGES=1 python3 -m pip install --quiet --disable-pip-version-check -r app/requirements.txt
"""

# Runs on spark_client: credentials come from Airflow connections (masked in the logs).
RUN_COMMAND = f"""
set -e
cd "{REMOTE_REPO_DIR}"
export RUSTFS_ENDPOINT='{{{{ conn.rustfs_conn.extra_dejson.get("endpoint_url", "http://rustfs:9000") }}}}'
export RUSTFS_ACCESS_KEY='{{{{ conn.rustfs_conn.login }}}}'
export RUSTFS_SECRET_KEY='{{{{ conn.rustfs_conn.password }}}}'
export SOURCE_BUCKET='dataops-bronze'
export SOURCE_KEY='raw/dirty_store_transactions.csv'
export PG_HOST='{{{{ conn.postgresql_conn.host }}}}'
export PG_PORT='{{{{ conn.postgresql_conn.port or 5432 }}}}'
export PG_DB='{{{{ conn.postgresql_conn.schema }}}}'
export PG_USER='{{{{ conn.postgresql_conn.login }}}}'
export PG_PASSWORD='{{{{ conn.postgresql_conn.password }}}}'
export PG_SCHEMA='public'
export PG_TABLE='clean_data_transactions'
python3 app/clean_transactions.py
"""

with DAG(
    dag_id="dataops_pipeline",
    description="RustFS -> pandas cleaning on spark_client -> PostgreSQL, deployed from main",
    start_date=datetime(2024, 1, 1),
    schedule="*/5 * * * *",        # poll main every 5 minutes; runs only on a new commit
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "dataops", "retries": 1, "retry_delay": timedelta(minutes=1)},
    tags=["dataops", "homework"],
) as dag:

    t_check = ShortCircuitOperator(
        task_id="check_new_commit",
        python_callable=check_new_commit,
    )

    t_deploy = SSHOperator(
        task_id="deploy_code_to_spark_client",
        ssh_conn_id=SSH_CONN_ID,
        command=DEPLOY_COMMAND,
        cmd_timeout=900,
    )

    t_run = SSHOperator(
        task_id="clean_and_load",
        ssh_conn_id=SSH_CONN_ID,
        command=RUN_COMMAND,
        cmd_timeout=900,
    )

    t_mark = PythonOperator(
        task_id="mark_commit_deployed",
        python_callable=mark_deployed,
    )

    t_check >> t_deploy >> t_run >> t_mark
