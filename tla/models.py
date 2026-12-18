"""跨来源共用的数据模型与异常。

「来源」指帖子的站点：twitter / bluesky / e621。每个来源模块（fxtwitter.py、
bluesky.py、e621.py）都提供 find_all() 与 fetch()，产出这里定义的类型，
由 sources.py 统一分发。新增来源不必改动 archiver / bot / backfill。
"""

from __future__ import annotations

from dataclasses import dataclass


class FetchFailed(Exception):
    """暂时性失败（网络 / 限流 / 未知响应），可重试。"""

    def __init__(self, message: str = "", response_summary: str = "") -> None:
        super().__init__(message)
        self.response_summary = response_summary


class PostDeleted(Exception):
    """帖子不存在、已删除、作者被封禁或内容不可见，重试无意义。"""

    def __init__(self, message: str = "", response_summary: str = "") -> None:
        super().__init__(message)
        self.response_summary = response_summary


class TransientNotFound(PostDeleted):
    """上游偶发 404（帖子其实可能还在，如 FxTwitter 上游抖动），先重试再定性。

    继承 PostDeleted，重试耗尽后按 PostDeleted 处理，归档侧无需区分。
    """


@dataclass
class MediaItem:
    index: int          # 在帖子内的位置，0 起
    media_type: str     # photo | video | gif
    url: str
    ext: str            # 含点，如 ".jpg" / ".mp4"
    hls: bool = False   # url 是 HLS 播放列表（m3u8），需 downloader.download_hls


@dataclass
class PostInfo:
    canonical_url: str
    media: list[MediaItem]
    # 内容其实是一次转发（repost/boost），canonical_url 指向的是被转发的原帖。
    # FxTwitter 对 /status/<转发id> 返回的就是原帖：内容、媒体、canonical_url 全是
    # 原帖的，只有 reposted_by 标明是谁转的。archiver 据此把归档目标换成原帖，
    # 否则同一份媒体会以「转发 id」和「原帖 id」两个键各落一份。
    is_repost: bool = False


@dataclass(frozen=True)
class PostRef:
    """从文本里识别出的一处帖子引用，也是入库用的幂等键。

    key   —— DB 主键 / 幂等键。Twitter 沿用裸数字 ID（与历史数据一致），
             其余来源带前缀：bsky:<handle>/<rkey>、e621:<id>。
    stem  —— 媒体文件名主干，同样带来源前缀，避免不同来源的同名 ID 撞车。
    arg   —— 交给该来源 fetch() 的原始标识（推文 ID / at-uri / 帖子 ID）。
    url   —— 面向人的来源链接，入库记在 processed_tweets.source_url。
    """

    source: str
    key: str
    stem: str
    arg: str
    url: str
