import json
import os
from pathlib import Path
import psycopg2
from psycopg2.extras import execute_batch


def get_conn():
    return psycopg2.connect(
        host=os.getenv("PG_HOST", "localhost"),
        port=int(os.getenv("PG_PORT", "5432")),
        dbname=os.getenv("PG_DB", "github_db"),
        user=os.getenv("PG_USER", "etl_user"),
        password=os.getenv("PG_PASSWORD", "etl_pass"),
    )


def load_issues(cur, path: Path) -> int:
    if not path.exists():
        return 0
    sql = """
    INSERT INTO raw_github_issues (
        repo, issue_id, number, title, state, created_at, updated_at, extracted_at, payload, loaded_at
    )
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb, NOW())
    ON CONFLICT (repo, issue_id) DO UPDATE SET
        number       = EXCLUDED.number,
        title        = EXCLUDED.title,
        state        = EXCLUDED.state,
        updated_at   = EXCLUDED.updated_at,
        extracted_at = EXCLUDED.extracted_at,
        payload      = EXCLUDED.payload,
        loaded_at    = NOW();
    """
    rows = []
    with path.open("r", encoding="utf-8") as f:
        for line in f:
            if not line.strip():
                continue
            rec = json.loads(line)
            repo = rec.get("repository") or "bdiltorres/cun-pv"
            issue_id = rec.get("issue_id")
            if issue_id is None:
                continue
            rows.append((
                repo,
                int(issue_id),
                rec.get("issue_number"),
                rec.get("title"),
                rec.get("state"),
                rec.get("created_at"),
                rec.get("updated_at"),
                rec.get("extracted_at"),
                json.dumps(rec, ensure_ascii=False),
            ))
    if rows:
        execute_batch(cur, sql, rows, page_size=500)
    return len(rows)


def load_commits(cur, path: Path) -> int:
    if not path.exists():
        return 0
    sql = """
    INSERT INTO raw_github_commits (
        repo, sha, author_name, author_date, message, extracted_at, payload, loaded_at
    )
    VALUES (%s, %s, %s, %s, %s, %s, %s::jsonb, NOW())
    ON CONFLICT (repo, sha) DO UPDATE SET
        author_name  = EXCLUDED.author_name,
        author_date  = EXCLUDED.author_date,
        message      = EXCLUDED.message,
        extracted_at = EXCLUDED.extracted_at,
        payload      = EXCLUDED.payload,
        loaded_at    = NOW();
    """
    rows = []
    with path.open("r", encoding="utf-8") as f:
        for line in f:
            if not line.strip():
                continue
            rec = json.loads(line)
            repo = rec.get("repository") or "bdiltorres/cun-pv"
            sha = rec.get("sha")
            if not sha:
                continue
            rows.append((
                repo,
                sha,
                rec.get("author_name"),
                rec.get("commit_date"),
                rec.get("message"),
                rec.get("extracted_at"),
                json.dumps(rec, ensure_ascii=False),
            ))
    if rows:
        execute_batch(cur, sql, rows, page_size=500)
    return len(rows)


def main():
    raw_dir = Path(os.getenv("RAW_DATA_DIR", r"C:\dev\Git-Ariflow\data\raw"))
    with get_conn() as conn:
        with conn.cursor() as cur:
            n_issues = load_issues(cur, raw_dir / "issues.jsonl")
            n_commits = load_commits(cur, raw_dir / "commits.jsonl")
        conn.commit()
    print(f"Carga completa -> issues={n_issues}, commits={n_commits}")


if __name__ == "__main__":
    main()