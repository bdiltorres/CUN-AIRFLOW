import io
import json
import os
from pathlib import Path

from google.auth.transport.requests import Request
from google.oauth2.credentials import Credentials
from googleapiclient.discovery import build
from googleapiclient.http import MediaIoBaseDownload

SCOPES = ["https://www.googleapis.com/auth/drive.file"]


def get_service(token_path: Path):
    creds = Credentials.from_authorized_user_file(str(token_path), scopes=SCOPES)
    if creds.expired and creds.refresh_token:
        creds.refresh(Request())
        token_path.write_text(creds.to_json(), encoding="utf-8")
    return build("drive", "v3", credentials=creds)


def main() -> None:
    token_path = Path(os.getenv("DRIVE_OAUTH_TOKEN_PATH", "/opt/airflow/config/token.json"))
    out_path = Path(os.getenv("CONFIG_OUT_PATH", "/opt/airflow/plugins/config.json"))
    file_id = os.getenv("DRIVE_CONFIG_FILE_ID", "")
    folder_id = os.getenv("DRIVE_REPORT_FOLDER_ID") or os.getenv("DRIVE_FOLDER_ID", "")

    service = get_service(token_path)

    if not file_id:
        query = "name = 'config.json' and trashed = false"
        if folder_id:
            query = f"'{folder_id}' in parents and {query}"
        files = (
            service.files()
            .list(q=query, fields="files(id, name)", pageSize=1)
            .execute()
            .get("files", [])
        )
        if not files:
            raise FileNotFoundError("No se encontro config.json en Google Drive.")
        file_id = files[0]["id"]

    request = service.files().get_media(fileId=file_id)
    buf = io.BytesIO()
    downloader = MediaIoBaseDownload(buf, request)
    done = False
    while not done:
        _, done = downloader.next_chunk()

    raw_text = buf.getvalue().decode("utf-8")
    json.loads(raw_text)

    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(raw_text, encoding="utf-8")
    print(f"config.json descargado desde Drive (file_id={file_id}) hacia {out_path}")


if __name__ == "__main__":
    main()