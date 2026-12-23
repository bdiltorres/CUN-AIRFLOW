CREATE TABLE IF NOT EXISTS raw_github_issues (
    repo         TEXT        NOT NULL,
    issue_id     BIGINT      NOT NULL,
    number       INTEGER,
    title        TEXT,
    state        TEXT,
    created_at   TIMESTAMPTZ,
    updated_at   TIMESTAMPTZ,
    payload      JSONB       NOT NULL,
    loaded_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (repo, issue_id)
);

CREATE TABLE IF NOT EXISTS raw_github_commits (
    repo         TEXT        NOT NULL,
    sha          TEXT        NOT NULL,
    author_name  TEXT,
    author_date  TIMESTAMPTZ,
    message      TEXT,
    payload      JSONB       NOT NULL,
    loaded_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (repo, sha)
);