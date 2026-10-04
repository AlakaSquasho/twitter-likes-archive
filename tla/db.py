"""SQLite 存储层：hash_to_links / link_to_hashes 双向映射 + processed_tweets 状态表。

表里的 tweet_id 列实际存的是「帖子键」（见 models.PostRef）：Twitter 沿用裸数字
ID 以兼容历史数据，其余来源带 bsky: / e621: 前缀。列名保持不改，免去对已有
archive.db 做数据迁移。
"""

from __future__ import annotations

import sqlite3
from datetime import datetime, timezone
from pathlib import Path

_SCHEMA = """
CREATE TABLE IF NOT EXISTS hash_to_links (
    sha256      TEXT NOT NULL,
    tweet_id    TEXT NOT NULL,
    media_index INTEGER NOT NULL,
    file_path   TEXT NOT NULL,
    media_type  TEXT,
    archived_at TEXT NOT NULL,
    PRIMARY KEY (sha256, tweet_id, media_index)
);
CREATE INDEX IF NOT EXISTS idx_h2l_tweet ON hash_to_links(tweet_id);

CREATE TABLE IF NOT EXISTS link_to_hashes (
    tweet_id    TEXT NOT NULL,
    media_index INTEGER NOT NULL,
    sha256      TEXT NOT NULL,
    file_path   TEXT NOT NULL,
    PRIMARY KEY (tweet_id, media_index)
);
CREATE INDEX IF NOT EXISTS idx_l2h_hash ON link_to_hashes(sha256);

CREATE TABLE IF NOT EXISTS processed_tweets (
    tweet_id      TEXT PRIMARY KEY,
    source_url    TEXT NOT NULL,
    canonical_url TEXT,
    status        TEXT NOT NULL,
    detail        TEXT,
    updated_at    TEXT NOT NULL
);
"""


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def connect(db_path: Path) -> sqlite3.Connection:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_path), timeout=30)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA busy_timeout=30000")
    init_db(conn)
    return conn


def init_db(conn: sqlite3.Connection) -> None:
    conn.executescript(_SCHEMA)


def get_processed(conn: sqlite3.Connection, key: str) -> sqlite3.Row | None:
    return conn.execute(
        "SELECT * FROM processed_tweets WHERE tweet_id = ?", (key,)
    ).fetchone()


def lookup_hash_sources(conn: sqlite3.Connection, sha256: str, exclude_key: str) -> list[sqlite3.Row]:
    """查找同一哈希在其他帖子中出现过的记录（用于重复内容提示）。"""
    return conn.execute(
        """SELECT h.sha256, h.tweet_id, h.file_path, p.canonical_url
           FROM hash_to_links h
           LEFT JOIN processed_tweets p ON p.tweet_id = h.tweet_id
           WHERE h.sha256 = ? AND h.tweet_id != ?
           GROUP BY h.tweet_id""",
        (sha256, exclude_key),
    ).fetchall()


def save_archive(
    conn: sqlite3.Connection,
    *,
    key: str,
    source_url: str,
    canonical_url: str | None,
    items: list[dict],
) -> None:
    """items: [{media_index, file_path, sha256, media_type}]，单事务写入三张表。"""
    ts = now_iso()
    with conn:
        conn.execute(
            """INSERT INTO processed_tweets (tweet_id, source_url, canonical_url, status, updated_at)
               VALUES (?, ?, ?, 'ok', ?)
               ON CONFLICT(tweet_id) DO UPDATE SET
                   canonical_url = excluded.canonical_url,
                   status = 'ok',
                   detail = NULL,
                   updated_at = excluded.updated_at""",
            (key, source_url, canonical_url, ts),
        )
        for it in items:
            conn.execute(
                """INSERT OR REPLACE INTO hash_to_links
                   (sha256, tweet_id, media_index, file_path, media_type, archived_at)
                   VALUES (?, ?, ?, ?, ?, ?)""",
                (it["sha256"], key, it["media_index"], it["file_path"],
                 it["media_type"], ts),
            )
            conn.execute(
                """INSERT OR REPLACE INTO link_to_hashes
                   (tweet_id, media_index, sha256, file_path)
                   VALUES (?, ?, ?, ?)""",
                (key, it["media_index"], it["sha256"], it["file_path"]),
            )


def mark_status(
    conn: sqlite3.Connection,
    *,
    key: str,
    source_url: str,
    status: str,
    detail: str | None = None,
) -> None:
    with conn:
        conn.execute(
            """INSERT INTO processed_tweets (tweet_id, source_url, status, detail, updated_at)
               VALUES (?, ?, ?, ?, ?)
               ON CONFLICT(tweet_id) DO UPDATE SET
                   status = excluded.status,
                   detail = excluded.detail,
                   updated_at = excluded.updated_at""",
            (key, source_url, status, detail, now_iso()),
        )


def get_post_media(conn: sqlite3.Connection, key: str) -> list[sqlite3.Row]:
    """返回该帖子已入库的全部媒体记录（含文件路径），供移除文件用。"""
    return conn.execute(
        "SELECT * FROM link_to_hashes WHERE tweet_id = ?", (key,)
    ).fetchall()


def delete_post(conn: sqlite3.Connection, key: str) -> None:
    """移除一条帖子在三张表中的全部记录。"""
    with conn:
        conn.execute("DELETE FROM link_to_hashes WHERE tweet_id = ?", (key,))
        conn.execute("DELETE FROM hash_to_links WHERE tweet_id = ?", (key,))
        conn.execute("DELETE FROM processed_tweets WHERE tweet_id = ?", (key,))
