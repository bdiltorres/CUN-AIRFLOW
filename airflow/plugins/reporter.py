import csv
import os
from pathlib import Path

import psycopg2
from google.auth.transport.requests import Request
from google.oauth2.credentials import Credentials
from googleapiclient.discovery import build
from googleapiclient.http import MediaFileUpload

OAUTH_SCOPES = ["https://www.googleapis.com/auth/drive.file"]

SUMMARY_SQL = """
SELECT
    COALESCE(i.repo, c.repo) AS repo,
    COALESCE(i.issues_count, 0) AS issues_count,
    COALESCE(c.commits_count, 0) AS commits_count
FROM (
    SELECT repo, COUNT(*) AS issues_count
    FROM public.raw_github_issues
    GROUP BY repo
) i
FULL OUTER JOIN (
    SELECT repo, COUNT(*) AS commits_count
    FROM public.raw_github_commits
    GROUP BY repo
) c ON i.repo = c.repo
ORDER BY repo;
"""


def get_pg_conn():
    return psycopg2.connect(
        host=os.getenv("PG_HOST", "pg-github"),
        port=int(os.getenv("PG_PORT", "5432")),
        dbname=os.getenv("PG_DATABASE", "github_db"),
        user=os.getenv("PG_USER", "etl_user"),
        password=os.getenv("PG_PASSWORD", "etl_pass"),
    )


def write_summary_csv(csv_path: Path) -> None:
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    with get_pg_conn() as conn, conn.cursor() as cur:
        cur.execute(SUMMARY_SQL)
        rows = cur.fetchall()
        headers = [desc[0] for desc in cur.description]

    with csv_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(headers)
        writer.writerows(rows)


def upload_or_update_drive_file(local_path: Path, folder_id: str, token_path: str) -> str:
    path_obj = Path(token_path)
    creds = Credentials.from_authorized_user_file(str(path_obj), scopes=OAUTH_SCOPES)
    if creds.expired and creds.refresh_token:
        creds.refresh(Request())
        path_obj.write_text(creds.to_json(), encoding="utf-8")

    service = build("drive", "v3", credentials=creds)

    query = (
        f"'{folder_id}' in parents and name = '{local_path.name}' and trashed = false"
    )
    existing = (
        service.files()
        .list(q=query, fields="files(id, name)", pageSize=1)
        .execute()
        .get("files", [])
    )
    media = MediaFileUpload(str(local_path), mimetype="text/csv", resumable=True)

    if existing:
        file_id = existing[0]["id"]
        updated = service.files().update(fileId=file_id, media_body=media).execute()
        return updated["id"]

    metadata = {"name": local_path.name, "parents": [folder_id]}
    created = service.files().create(body=metadata, media_body=media, fields="id").execute()
    return created["id"]


def main() -> None:
    out_csv = Path(os.getenv("REPORT_CSV_PATH", "/opt/airflow/reports/github_summary.csv"))
    write_summary_csv(out_csv)

    folder_id = os.getenv("DRIVE_REPORT_FOLDER_ID") or os.getenv("DRIVE_FOLDER_ID", "")
    token_path = (
        os.getenv("DRIVE_OAUTH_TOKEN_PATH")
        or os.getenv("DRIVE_CREDENTIALS_PATH", "")
    )
    if folder_id and token_path and Path(token_path).exists():
        file_id = upload_or_update_drive_file(out_csv, folder_id, token_path)
        print(f"Reporte generado en {out_csv} y subido a Drive (file_id={file_id}).")
    else:
        print(f"Reporte generado en {out_csv} (sin subida a Drive: revisa credenciales/carpeta).")


if __name__ == "__main__":
    main()