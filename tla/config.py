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


def _resolve_flag(raw: str, default: bool) -> bool:
    """解析布尔开关：留空取默认，认得出的是那几种常见写法，认不出直接抛错。

    与 _resolve_notify_chat 同样的取舍：写错了就在启动时炸掉，好过静默按相反的意思跑。
    """
    raw = raw.strip().lower()
    if not raw:
        return default
    if raw in ("1", "true", "yes", "on"):
        return True
    if raw in ("0", "false", "no", "off"):
        return False
    raise ValueError(f"无法识别的布尔值: {raw!r}（请用 true / false）")


def _resolve_positive_seconds(name: str, default: float) -> float:
    raw = os.environ.get(name, "").strip()
    value = float(raw) if raw else default
    if value <= 0:
        raise ValueError(f"{name} 必须大于 0，当前为 {value:g}")
    return value


BOT_TOKEN: str = os.environ.get("BOT_TOKEN", "")
DELAY_SECONDS: float = float(os.environ.get("DELAY_SECONDS", "2"))
MEDIA_DIR: Path = _resolve(os.environ.get("MEDIA_DIR", "media"))
DB_PATH: Path = _resolve(os.environ.get("DB_PATH", "archive.db"))
MEDIA_FILES_PER_DIR: int = int(os.environ.get("MEDIA_FILES_PER_DIR", "1000"))
# 图片近似反查（感知哈希 pHash）的最大汉明距离，取值 0-64。SHA-256 精确匹配落空时
# 退回相似度比对，差异不超过该值即认为同一张图。10 可容忍 Telegram 的重压缩；
# 调大更宽松但也更容易误判，调小更严格。
PHASH_MAX_DISTANCE: int = int(os.environ.get("PHASH_MAX_DISTANCE", "10"))

# 本地归档 HTTP 接口：油猴脚本在 x.com 点赞时把帖子链接发到这里，触发归档。
# 走这里而不是 Telegram——Bot API 无法以「用户」身份向 bot 投递消息。留空则
# 完全不启动该接口，对不用这个功能的部署零影响。
INGEST_TOKEN: str = os.environ.get("INGEST_TOKEN", "")
# 浏览器与归档机通常不是同一台机器，须填归档机的局域网 IP，否则只监听本机。
INGEST_HOST: str = os.environ.get("INGEST_HOST", "127.0.0.1")
INGEST_PORT: int = int(os.environ.get("INGEST_PORT", "8765"))
# 请求体上限（字节）。体里只有一条链接或一个裸推文 ID，64KB 已极宽松。
INGEST_MAX_BODY: int = int(os.environ.get("INGEST_MAX_BODY", "65536"))
# 归档接口的回执策略：结果本来就是「已归档过」时，要不要也发一条 Telegram 回执。
# 油猴那边点赞→取消→再点赞是两次点赞操作，第二次必然落到 already；不想在 Telegram
# 里看到它就设成 false。浏览器里的提示不受影响，照旧显示。
# 只影响这个接口：人直接发给 bot 的链接一律照常回复（那条路径不经过这里）。
INGEST_NOTIFY_ALREADY: bool = _resolve_flag(
    os.environ.get("INGEST_NOTIFY_ALREADY", ""), True)

# 轮询看门狗：长时间没有成功的 getUpdates 就强制退出，由外部 supervisor 拉起。
# 只有 run_polling 会话期间才检查，重启退避与优雅退出不会误杀。
WATCHDOG_ENABLED: bool = _resolve_flag(
    os.environ.get("WATCHDOG_ENABLED", ""), True)
WATCHDOG_CHECK_INTERVAL: float = _resolve_positive_seconds(
    "WATCHDOG_CHECK_INTERVAL", 30.0)
WATCHDOG_STALE_SECONDS: float = _resolve_positive_seconds(
    "WATCHDOG_STALE_SECONDS", 600.0)
WATCHDOG_STARTUP_GRACE_SECONDS: float = _resolve_positive_seconds(
    "WATCHDOG_STARTUP_GRACE_SECONDS", 900.0)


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


def _resolve_notify_chat(raw: str) -> int | None:
    """解析回执发往哪个 chat：显式配置优先，否则用第一个白名单用户的私聊。

    私聊的 chat_id 与 user_id 是同一个数，故可直接拿 ALLOWED_USERS 里的数字 ID
    当默认值，省掉一次配置。填了非数字则直接抛错——启动时炸掉好过静默不回执。
    """
    raw = raw.strip()
    if raw:
        return int(raw)
    return ALLOWED_USER_IDS[0] if ALLOWED_USER_IDS else None


# 点赞自动归档的回执发往何处。填负数群 ID 则发群；留空则发到上面那个私聊。
# 两者都没有（ALLOWED_USERS 只填了用户名）时为 None，接口照常工作，只是不回执。
INGEST_NOTIFY_CHAT_ID: int | None = _resolve_notify_chat(
    os.environ.get("INGEST_NOTIFY_CHAT_ID", ""))

HTTP_TIMEOUT = 30.0
# e621 官方要求 User-Agent 能标识身份并留联系方式，否则可能被拦（403）；
# 默认值够用，被拦时在 .env 里改成带联系方式的串即可，无需改代码。
USER_AGENT: str = os.environ.get("USER_AGENT", "twitter-likes-archive/1.0")
