from __future__ import annotations

import os
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent


def _load_env(path: Path) -> None:
    if not path.exists():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        key = key.strip()
        value = value.strip().strip('"').strip("'")
        if key:
            os.environ.setdefault(key, value)


_load_env(BASE_DIR / ".env")

def _resolve(value: str) -> Path:
    p = Path(value)
    return p if p.is_absolute() else BASE_DIR / p


BOT_TOKEN: str = os.environ.get("BOT_TOKEN", "")
DELAY_SECONDS: float = float(os.environ.get("DELAY_SECONDS", "2"))
MEDIA_DIR: Path = _resolve(os.environ.get("MEDIA_DIR", "media"))
DB_PATH: Path = _resolve(os.environ.get("DB_PATH", "archive.db"))
MEDIA_FILES_PER_DIR: int = int(os.environ.get("MEDIA_FILES_PER_DIR", "1000"))


def _split_users(raw: str) -> tuple[tuple[int, ...], tuple[str, ...]]:
    """解析逗号分隔的 ALLOWED_USERS：纯数字视为 user_id，其余按用户名。"""
    ids: list[int] = []
    names: list[str] = []
    for part in raw.split(","):
        part = part.strip().lstrip("@")
        if not part:
            continue
        if part.isdigit():
            ids.append(int(part))
        else:
            names.append(part.lower())
    return tuple(ids), tuple(names)


ALLOWED_USER_IDS, ALLOWED_USERNAMES = _split_users(os.environ.get("ALLOWED_USERS", ""))

HTTP_TIMEOUT = 30.0
USER_AGENT = "twitter-likes-archive/1.0"
