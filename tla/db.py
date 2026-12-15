"""SQLite 存储层：hash_to_links / link_to_hashes 双向映射 + processed_tweets 状态表
+ media_phashes 感知哈希索引。

表里的 tweet_id 列实际存的是「帖子键」（见 models.PostRef）：Twitter 沿用裸数字
ID 以兼容历史数据，其余来源带 bsky: / e621: 前缀。列名保持不改，免去对已有
archive.db 做数据迁移。
"""

from __future__ import annotations

import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable, Sequence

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

CREATE TABLE IF NOT EXISTS media_phashes (
    sha256      TEXT PRIMARY KEY,
    phash       TEXT NOT NULL,
    computed_at TEXT NOT NULL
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


def lookup_hash_matches(conn: sqlite3.Connection, sha256: str) -> list[sqlite3.Row]:
    """按内容哈希反查已归档该媒体的帖子（图片反查用）。

    与 lookup_hash_sources 的区别：不排除任何帖子，并把 canonical_url 一并带出。
    """
    return conn.execute(
        """SELECT h.tweet_id, h.media_index, h.file_path, h.media_type,
                  p.canonical_url, p.source_url
           FROM hash_to_links h
           LEFT JOIN processed_tweets p ON p.tweet_id = h.tweet_id
           WHERE h.sha256 = ?
           ORDER BY h.tweet_id, h.media_index""",
        (sha256,),
    ).fetchall()


def pack_phash(value: int) -> str:
    """pHash 存 16 进制文本：SQLite 的 INTEGER 是有符号 64 位，无符号值最高位置 1
    时会超出范围（绑定即抛 OverflowError）。比较全在 Python 里做，不需要 SQL 算术。
    """
    return format(value & 0xFFFFFFFFFFFFFFFF, "016x")


def unpack_phash(text: str) -> int:
    return int(text, 16)


def save_phashes(conn: sqlite3.Connection, pairs: Iterable[tuple[str, int]]) -> None:
    """写入感知哈希，单事务。pairs: [(sha256, phash), ...]"""
    ts = now_iso()
    with conn:
        conn.executemany(
            """INSERT INTO media_phashes (sha256, phash, computed_at)
               VALUES (?, ?, ?)
               ON CONFLICT(sha256) DO UPDATE SET
                   phash = excluded.phash,
                   computed_at = excluded.computed_at""",
            [(sha256, pack_phash(h), ts) for sha256, h in pairs],
        )


def indexed_phashes(conn: sqlite3.Connection, sha256s: Sequence[str]) -> set[str]:
    """这些内容哈希里已经建过感知哈希索引的那些（用于跳过重复计算）。"""
    found: set[str] = set()
    for i in range(0, len(sha256s), 500):  # 避开 SQLite 的变量数上限
        chunk = sha256s[i:i + 500]
        marks = ",".join("?" * len(chunk))
        found.update(
            row[0] for row in conn.execute(
                f"SELECT sha256 FROM media_phashes WHERE sha256 IN ({marks})", chunk)
        )
    return found


def iter_phashes(conn: sqlite3.Connection) -> list[tuple[str, int]]:
    """全部已建索引的 (sha256, phash)，供相似度比对。

    必须带 EXISTS 守卫：unarchive 只删帖子记录、不删 media_phashes（同一份内容可能
    还被别的帖子引用），残留的孤儿行若参与比对，可能成为最近邻并回出一条已失效的链接。
    """
    return [
        (row["sha256"], unpack_phash(row["phash"]))
        for row in conn.execute(
            """SELECT mp.sha256, mp.phash FROM media_phashes mp
               WHERE EXISTS (SELECT 1 FROM hash_to_links h WHERE h.sha256 = mp.sha256)"""
        )
    ]


def iter_missing_phashes(
    conn: sqlite3.Connection,
    *,
    redo: bool = False,
) -> list[sqlite3.Row]:
    """待补索引的媒体：sha256 + 其中一个文件路径（同一份内容只算一次）。"""
    sql = """SELECT l.sha256, MIN(l.file_path) AS file_path
             FROM link_to_hashes l"""
    if not redo:
        sql += " LEFT JOIN media_phashes mp ON mp.sha256 = l.sha256 WHERE mp.sha256 IS NULL"
    sql += " GROUP BY l.sha256 ORDER BY l.sha256"
    return conn.execute(sql).fetchall()


def save_archive(
    conn: sqlite3.Connection,
    *,
    key: str,
    source_url: str,
    canonical_url: str | None,
    items: list[dict],
    status: str = "ok",
    detail: str | None = None,
) -> None:
    """items: [{media_index, file_path, sha256, media_type}]，单事务写入三张表。

    status 供「部分媒体失败」使用：把已下载条目和 failed 状态一起原子落库，
    避免先写 ok 再改 failed 之间留下虚假的已归档状态。
    """
    ts = now_iso()
    with conn:
        conn.execute(
            """INSERT INTO processed_tweets
               (tweet_id, source_url, canonical_url, status, detail, updated_at)
               VALUES (?, ?, ?, ?, ?, ?)
               ON CONFLICT(tweet_id) DO UPDATE SET
                   canonical_url = excluded.canonical_url,
                   status = excluded.status,
                   detail = excluded.detail,
                   updated_at = excluded.updated_at""",
            (key, source_url, canonical_url, status, detail, ts),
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
