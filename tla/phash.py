"""感知哈希（pHash）：容忍重新压缩 / 缩放 / 换格式的近似图片查找。

归档去重用的 SHA-256 要求字节完全一致——图片只要被重新编码（最典型的是 Telegram
把用户发的图压成 JPEG）就查不到；pHash 取的是图片的低频结构，两图哈希的汉明距离
越小越像，因此适合「这张图出自哪条帖子」这类近似反查。

DCT 用纯 Python 实现（不引 numpy），Pillow 只在解码函数内部惰性导入：这样没装
Pillow 的环境也能 import 本模块，跑纯数学部分的测试。
"""

from __future__ import annotations

import io
import math
from pathlib import Path
from typing import Iterable, Sequence

PHASH_BITS = 64
# 保留的低频系数边长：8x8 共 64 个系数，正好一位一个
_HASH_SIZE = 8
# 先缩到 32x32 再做 DCT：相当于对 8x8 做 4 倍过采样，压掉缩放的混叠
_IMG_SIZE = 32
# 解码前的像素上限，挡住解压炸弹和异常大图（Pillow 自身的上限在版本间会变）
_MAX_PIXELS = 50_000_000
# 内容过于单一（纯色/近乎空白）的哈希几乎全 0 或全 1，此时 pHash 不可信
_DEGENERATE_ONES = 2

# 可解码的静态图。刻意不含 .gif：动图只取首帧，pHash 没有意义
IMAGE_EXTS = frozenset({".jpg", ".jpeg", ".png", ".webp", ".bmp", ".tif", ".tiff"})

# cos((2x+1)uπ/2N)，u 只取前 8 个低频，x 覆盖整行 32 个像素
_COS = [
    [math.cos((2 * x + 1) * u * math.pi / (2 * _IMG_SIZE)) for x in range(_IMG_SIZE)]
    for u in range(_HASH_SIZE)
]


def is_indexable(path: Path | str) -> bool:
    return Path(path).suffix.lower() in IMAGE_EXTS


def hamming(a: int, b: int) -> int:
    # 不用 int.bit_count()（3.10+ 才有），bin().count 慢几倍但代价只有毫秒级
    return bin(a ^ b).count("1")


def is_degenerate(h: int) -> bool:
    ones = bin(h).count("1")
    return ones <= _DEGENERATE_ONES or ones >= PHASH_BITS - _DEGENERATE_ONES


def _dct_lowfreq(gray: Sequence[float]) -> list[float]:
    """32x32 灰度（行优先）→ 左上 8x8 的 DCT-II 低频系数，行优先。

    可分离实现：先对每行按 8 个 u 投影，再按列合成，约 1 万次乘法（全量 2D DCT 要 100 万）。
    """
    proj = []
    for u in range(_HASH_SIZE):
        cu = _COS[u]
        proj.append([
            sum(gray[y * _IMG_SIZE + x] * cu[x] for x in range(_IMG_SIZE))
            for y in range(_IMG_SIZE)
        ])
    coeffs = []
    for u in range(_HASH_SIZE):
        pu = proj[u]
        for v in range(_HASH_SIZE):
            cv = _COS[v]
            coeffs.append(sum(pu[y] * cv[y] for y in range(_IMG_SIZE)))
    return coeffs


def _bits(coeffs: Sequence[float]) -> int:
    """系数大于中位数置 1。中位数对全部 64 个系数取（不剔除 DC，与 imagehash 库口径一致）。"""
    ordered = sorted(coeffs)
    n = len(ordered)  # 恒为 64（偶数），中位数取中间两个的平均
    median = (ordered[n // 2 - 1] + ordered[n // 2]) / 2
    bits = 0
    for i, c in enumerate(coeffs):
        if c > median:
            bits |= 1 << i
    return bits


def _pil():
    """惰性导入 Pillow。没装时抛 ImportError——那是部署问题，不该被当成「这不是图片」。"""
    from PIL import Image, ImageOps
    return Image, ImageOps


def phash_from_image(im) -> int:
    """从已打开的 PIL 图像算 pHash。"""
    Image, ImageOps = _pil()
    # 手机照片带 EXIF 方向，Telegram 会应用并剥掉它；不归一化的话两边像素差 90°
    im = ImageOps.exif_transpose(im)
    if im.mode in ("RGBA", "LA", "PA") or (im.mode == "P" and "transparency" in im.info):
        # 透明区必须铺白底：直接 convert("L") 会把它当黑，PNG 的哈希随之失真
        rgba = im.convert("RGBA")
        white = Image.new("RGBA", rgba.size, (255, 255, 255, 255))
        im = Image.alpha_composite(white, rgba)
    resample = getattr(Image, "Resampling", Image).LANCZOS
    gray = im.convert("L").resize((_IMG_SIZE, _IMG_SIZE), resample)
    # 用 tobytes() 取像素（mode L 即每像素一字节，行优先），不用已废弃的 getdata()
    return _bits(_dct_lowfreq(list(gray.tobytes())))


def _phash_of(open_image) -> int | None:
    """open_image 是「打开图片」的无参回调，放进 try 内调用——Image.open 遇到非图片
    字节在打开时就抛异常，放在外面就漏掉了。任何解码失败都返回 None。
    """
    try:
        with open_image() as im:
            if im.width * im.height > _MAX_PIXELS:
                return None
            return phash_from_image(im)
    except Exception:
        # 不是图片、损坏、格式不支持——都当作「算不出来」，由调用方决定怎么回话
        return None


def compute_phash(path: Path) -> int | None:
    Image, _ = _pil()
    return _phash_of(lambda: Image.open(path))


def compute_phash_bytes(raw: bytes) -> int | None:
    Image, _ = _pil()
    return _phash_of(lambda: Image.open(io.BytesIO(raw)))


def compute_many(pairs: Iterable[tuple[str, Path]]) -> list[tuple[str, int]]:
    """批量算哈希，返回算得出的 (sha256, phash)。供归档侧在工作线程里调用。"""
    out: list[tuple[str, int]] = []
    for sha256, path in pairs:
        h = compute_phash(path)
        if h is not None:
            out.append((sha256, h))
    return out


def best_match(
    query: int,
    candidates: Iterable[tuple[str, int]],
    max_distance: int,
) -> tuple[int, list[str]] | None:
    """在候选里找汉明距离最小的一组。

    返回 (最小距离, [sha256, ...])；最小距离超过 max_distance 则返回 None。
    距离并列的候选全部返回——同一张图可能被多个来源归档过，它们同样接近。
    """
    best = max_distance + 1
    keys: list[str] = []
    for sha256, h in candidates:
        d = hamming(query, h)
        if d < best:
            best, keys = d, [sha256]
        elif d == best:
            keys.append(sha256)
    return (best, keys) if best <= max_distance else None
