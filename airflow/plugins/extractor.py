import argparse
import io
import json
import os
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import requests
from google.oauth2 import service_account
from googleapiclient.discovery import build
from googleapiclient.http import MediaIoBaseDownload

GITHUB_API = "https://api.github.com"
DRIVE_SCOPES = ["https://www.googleapis.com/auth/drive.readonly"]


def load_dotenv_if_present(dotenv_path: Path) -> None:
    if not dotenv_path.exists():
        return
    for raw_line in dotenv_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip().strip('"').strip("'")
        if key:
            os.environ.setdefault(key, value)


def load_config_from_drive(folder_id: str, credentials_path: str, filename: str = "config.json") -> dict[str, Any]:
    creds = service_account.Credentials.from_service_account_file(credentials_path, scopes=DRIVE_SCOPES)
    service = build("drive", "v3", credentials=creds)

    query = f"'{folder_id}' in parents and name = '{filename}' and trashed = false"
    files = service.files().list(q=query, fields="files(id, name)", pageSize=10).execute().get("files", [])
    if not files:
        raise FileNotFoundError(f"No se encontró '{filename}' en la carpeta {folder_id}.")

    request = service.files().get_media(fileId=files[0]["id"])
    buffer = io.BytesIO()
    downloader = MediaIoBaseDownload(buffer, request)
    done = False
    while not done:
        _, done = downloader.next_chunk()

    return json.loads(buffer.getvalue().decode("utf-8"))


def load_config(local_fallback: Path) -> dict[str, Any]:
    folder_id = os.environ.get("DRIVE_FOLDER_ID", "").strip()
    creds_path = os.environ.get("DRIVE_CREDENTIALS_PATH", "").strip()
    if folder_id and creds_path and Path(creds_path).exists():
        return load_config_from_drive(folder_id, creds_path)
    if local_fallback.exists():
        return json.loads(local_fallback.read_text(encoding="utf-8"))
    raise RuntimeError("No se pudo cargar config.json desde Drive ni desde la ruta local.")


def github_headers(token: str | None) -> dict[str, str]:
    headers = {
        "Accept": "application/vnd.github+json",
        "User-Agent": "bdiltorres-airflow-extractor",
        "X-GitHub-Api-Version": "2022-11-28",
    }
    if token:
        headers["Authorization"] = f"Bearer {token}"
    return headers


def _wait_for_rate_limit(resp: requests.Response, max_sleep_seconds: int = 900) -> None:
    retry_after = resp.headers.get("Retry-After")
    reset_epoch = resp.headers.get("X-RateLimit-Reset")
    wait_seconds = 0

    if retry_after and retry_after.isdigit():
        wait_seconds = int(retry_after)
    elif reset_epoch and reset_epoch.isdigit():
        wait_seconds = max(0, int(reset_epoch) - int(time.time()) + 2)

    if wait_seconds <= 0 or wait_seconds > max_sleep_seconds:
        reset_utc = (
            time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime(int(reset_epoch)))
            if reset_epoch and reset_epoch.isdigit()
            else "desconocida"
        )
        raise RuntimeError(f"Rate limit agotado (espera={wait_seconds}s, reinicio={reset_utc}).")

    print(f"[RATE LIMIT] Esperando {wait_seconds}s hasta reinicio de cuota...")
    time.sleep(wait_seconds)


def fetch_paginated(
    url: str,
    headers: dict[str, str],
    params: dict[str, Any],
    max_pages: int | None = None,
) -> list[dict[str, Any]]:
    records: list[dict[str, Any]] = []
    page = 1
    while True:
        if max_pages is not None and page > max_pages:
            break
        page_params = {**params, "per_page": 100, "page": page}
        resp = requests.get(url, headers=headers, params=page_params, timeout=30)

        if resp.status_code == 404 and page == 1:
            return []
        if resp.status_code == 422 and page > 1:
            print(f"[WARN] 422 en {url} (page={page}); corte parcial.")
            break
        if resp.status_code == 403 and resp.headers.get("X-RateLimit-Remaining") == "0":
            _wait_for_rate_limit(resp)
            continue

        resp.raise_for_status()
        batch = resp.json()
        if not batch:
            break
        records.extend(batch)

        if resp.headers.get("X-RateLimit-Remaining") == "0":
            _wait_for_rate_limit(resp)

        if len(batch) < 100 or 'rel="next"' not in resp.headers.get("Link", ""):
            break
        page += 1
    return records


def load_state(state_path: Path) -> dict[str, Any]:
    if state_path.exists():
        return json.loads(state_path.read_text(encoding="utf-8"))
    return {"repos": {}}


def save_state(state_path: Path, state: dict[str, Any]) -> None:
    state_path.parent.mkdir(parents=True, exist_ok=True)
    state_path.write_text(json.dumps(state, indent=2, ensure_ascii=False), encoding="utf-8")


def main() -> None:
    parser = argparse.ArgumentParser(description="Extractor incremental de GitHub (issues y commits).")
    parser.add_argument("--output-dir", default="data/raw", help="Directorio de salida JSONL.")
    parser.add_argument("--state-file", default="state/watermark.json", help="Archivo de marca de agua.")
    parser.add_argument("--local-config", default="config.json", help="Respaldo local de config.json.")
    parser.add_argument("--env-file", default=".env", help="Archivo .env opcional para ejecución local.")
    parser.add_argument("--max-pages", type=int, default=None, help="Límite opcional de páginas por endpoint.")
    parser.add_argument("--overlap-seconds", type=int, default=60, help="Colchón incremental en segundos.")
    args = parser.parse_args()

    load_dotenv_if_present(Path(args.env_file))

    token = os.environ.get("GITHUB_TOKEN", "").strip() or None
    headers = github_headers(token)

    config = load_config(Path(args.local_config))
    repos: list[str] = config.get("repositories", [])

    state_path = Path(args.state_file)
    state = load_state(state_path)
    output_dir = Path(args.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    issues_out = output_dir / "issues.jsonl"
    commits_out = output_dir / "commits.jsonl"
     
    issues_out.write_text("", encoding="utf-8")
    commits_out.write_text("", encoding="utf-8")  
     
    total_issues = 0
    total_commits = 0
 
    with issues_out.open("a", encoding="utf-8") as f_issues, commits_out.open("a", encoding="utf-8") as f_commits:
        for repo in repos:
            run_timestamp = datetime.now(timezone.utc).isoformat()
            repo_state = state["repos"].setdefault(repo, {})
            full_load_done = bool(repo_state.get("full_load_done", False))

            issue_params: dict[str, Any] = {"state": "all", "sort": "updated", "direction": "asc"}
            since_issues = repo_state.get("issues_since")
            if full_load_done and since_issues:
                dt = datetime.fromisoformat(since_issues.replace("Z", "+00:00")) - timedelta(seconds=args.overlap_seconds)
                issue_params["since"] = dt.astimezone(timezone.utc).isoformat()

            commit_params: dict[str, Any] = {}
            since_commits = repo_state.get("commits_since")
            if full_load_done and since_commits:
                dt = datetime.fromisoformat(since_commits.replace("Z", "+00:00")) - timedelta(seconds=args.overlap_seconds)
                commit_params["since"] = dt.astimezone(timezone.utc).isoformat()

            try:
                raw_issues = fetch_paginated(
                    f"{GITHUB_API}/repos/{repo}/issues",
                    headers=headers,
                    params=issue_params,
                    max_pages=args.max_pages,
                )
                issues = [item for item in raw_issues if "pull_request" not in item]

                raw_commits = fetch_paginated(
                    f"{GITHUB_API}/repos/{repo}/commits",
                    headers=headers,
                    params=commit_params,
                    max_pages=args.max_pages,
                )

                max_issue_updated = since_issues
                for issue in issues:
                    updated_at = issue.get("updated_at")
                    if updated_at and (max_issue_updated is None or updated_at > max_issue_updated):
                        max_issue_updated = updated_at
                    row = {
                        "extracted_at": run_timestamp,
                        "repository": repo,
                        "issue_number": issue.get("number"),
                        "issue_id": issue.get("id"),
                        "title": issue.get("title"),
                        "state": issue.get("state"),
                        "user_login": (issue.get("user") or {}).get("login"),
                        "created_at": issue.get("created_at"),
                        "updated_at": updated_at,
                        "closed_at": issue.get("closed_at"),
                        "comments": issue.get("comments"),
                        "html_url": issue.get("html_url"),
                    }
                    f_issues.write(json.dumps(row, ensure_ascii=False) + "\n")
                    total_issues += 1

                max_commit_date = since_commits
                for commit in raw_commits:
                    commit_info = commit.get("commit") or {}
                    author_info = commit_info.get("author") or {}
                    commit_date = author_info.get("date")
                    if commit_date and (max_commit_date is None or commit_date > max_commit_date):
                        max_commit_date = commit_date
                    row = {
                        "extracted_at": run_timestamp,
                        "repository": repo,
                        "sha": commit.get("sha"),
                        "author_name": author_info.get("name"),
                        "author_email": author_info.get("email"),
                        "author_login": (commit.get("author") or {}).get("login"),
                        "commit_date": commit_date,
                        "message": (commit_info.get("message") or "").splitlines()[0] if commit_info.get("message") else "",
                        "html_url": commit.get("html_url"),
                    }
                    f_commits.write(json.dumps(row, ensure_ascii=False) + "\n")
                    total_commits += 1

                f_issues.flush()
                f_commits.flush()

                repo_state["full_load_done"] = True
                if max_issue_updated:
                    repo_state["issues_since"] = max_issue_updated
                if max_commit_date:
                    repo_state["commits_since"] = max_commit_date
                repo_state["last_run_at"] = run_timestamp
                save_state(state_path, state)

                mode = "incremental" if full_load_done else "full_load"
                print(f"[{repo}] ({mode}) issues={len(issues)} | commits={len(raw_commits)}")
            except Exception as exc:
                print(f"[ERROR] Falló {repo}: {exc}")

    print(f"Extracción completa. Total issues={total_issues}, total commits={total_commits}")


if __name__ == "__main__":
    main()