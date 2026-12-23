from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator

default_args = {
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

PG_ENV = (
    "PYTHONPATH=/opt/airflow/plugins "
    "PG_HOST=pg-github PG_PORT=5432 PG_DATABASE=github_db "
    "PG_USER=etl_user PG_PASSWORD=etl_pass "
)

DRIVE_ENV = (
    "DRIVE_OAUTH_TOKEN_PATH=/opt/airflow/config/token.json "
    "DRIVE_REPORT_FOLDER_ID=17fAX8Oo_qdWeDzNibLQWKGN1RWezuhFM "
)

with DAG(
    dag_id="git_ariflow_dag",
    start_date=datetime(2026, 12, 1),
    schedule="@daily",
    catchup=False,
    default_args=default_args,
    tags=["github", "postgres", "drive"],
) as dag:
    # i. Lectura / descarga de config.json desde Google Drive
    read_drive_config = BashOperator(
        task_id="read_drive_config",
        bash_command=(
            "set -e && "
            "PYTHONPATH=/opt/airflow/plugins "
            f"{DRIVE_ENV}"
            "CONFIG_OUT_PATH=/opt/airflow/plugins/config.json "
            "python /opt/airflow/plugins/fetch_drive_config.py"
        ),
    )

    # ii. Extracción desde GitHub usando el config descargado
    extract_github = BashOperator(
        task_id="extract_github",
        bash_command=(
           f"{PG_ENV} "
           "RAW_DATA_DIR=/opt/airflow/data/raw "
           "python /opt/airflow/plugins/extractor.py "
           "--local-config /opt/airflow/plugins/config.json "
           "--state-file /opt/airflow/state/watermark.json"
        ),
    )

    # iii. Carga a PostgreSQL + transformación SQL
    load_pg_github = BashOperator(
        task_id="load_pg_github",
        bash_command=(
           f"{PG_ENV} "
           "RAW_DATA_DIR=/opt/airflow/data/raw "
           "python /opt/airflow/plugins/loader.py"
        ),
)

    transform_sql = BashOperator(
        task_id="transform_sql",
        bash_command=(
            "set -e && "
            "if [ -d /opt/airflow/sql ] && ls /opt/airflow/sql/*.sql >/dev/null 2>&1; then "
            "  for f in /opt/airflow/sql/*.sql; do "
            "    echo \"Ejecutando $f\"; "
            "    PGPASSWORD=etl_pass psql -h pg-github -p 5432 -U etl_user -d github_db -v ON_ERROR_STOP=1 -f \"$f\"; "
            "  done; "
            "else "
            "  echo 'Sin scripts SQL adicionales; transformación cubierta por reporter.py'; "
            "fi"
        ),
    )

    # iv. Generación del CSV y subida/actualización en Google Drive vía OAuth 2.0
    generate_and_upload_report = BashOperator(
        task_id="generate_and_upload_report",
        bash_command=(
            f"{PG_ENV}"
            f"{DRIVE_ENV}"
            "REPORT_CSV_PATH=/tmp/github_summary.csv "
            "python /opt/airflow/plugins/reporter.py"
        ),
    )

    (
        read_drive_config
        >> extract_github
        >> load_pg_github
        >> transform_sql
        >> generate_and_upload_report
    )