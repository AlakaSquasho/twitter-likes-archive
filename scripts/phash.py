"""批量补建图片的感知哈希（pHash）索引，供 bot 做相似图片反查。

用法:
    python -m scripts.phash [--limit N] [--redo] [--batch N] [--delay 秒]

首次启用「发图反查」、或改了 pHash 相关参数后跑一次即可；随时 Ctrl+C 中断，
重跑会自动跳过已建好的部分。视频等非静态图不参与索引。
"""

from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from tla import db, phash  # noqa: E402
from tla.config import DB_PATH, MEDIA_DIR  # noqa: E402


def run(limit: int | None, redo: bool, batch: int, delay: float) -> int:
    conn = db.connect(DB_PATH)
    all_rows = db.iter_missing_phashes(conn, redo=redo)
    # 只处理静态图：视频（.ts/.mp4/.webm）没有 pHash，且下次运行还会再列出来，
    # 在 SQL 里按扩展名筛不如在这里过滤干净
    rows = [r for r in all_rows if phash.is_indexable(r["file_path"])]
    skipped = len(all_rows) - len(rows)
    if limit:
        rows = rows[:limit]
    total = len(rows)
    print(f"待建索引 {total} 个图片（跳过非静态图 {skipped} 个）")
    if not total:
        print("没有需要处理的文件")
        conn.close()
        return 0

    built = undecodable = gone = 0
    pending: list[tuple[str, int]] = []
    for i, row in enumerate(rows, 1):
        sha256, rel_path = row["sha256"], row["file_path"]
        path = MEDIA_DIR.parent / rel_path
        if not path.exists():
            gone += 1
            print(f"[{i}/{total}] ! 文件不在磁盘: {rel_path}")
            continue
        h = phash.compute_phash(path)
        if h is None:
            undecodable += 1
            print(f"[{i}/{total}] - 无法解码: {Path(rel_path).name}")
            continue
        pending.append((sha256, h))
        built += 1
        print(f"[{i}/{total}] ✓ {sha256[:12]} {Path(rel_path).name}")
        # 分批落库：中断最多丢一批，重跑接着来
        if len(pending) >= batch:
            db.save_phashes(conn, pending)
            pending.clear()
        if delay:
            time.sleep(delay)
    if pending:
        db.save_phashes(conn, pending)

    print("\n===== 汇总 =====")
    print(f"新建索引: {built}  无法解码: {undecodable}  文件缺失: {gone}")
    conn.close()
    return 0


def main() -> int:
    # 重定向时 stdout 为块缓冲，进度会攒到退出才输出；改为行缓冲实时可见
    sys.stdout.reconfigure(line_buffering=True)

    ap = argparse.ArgumentParser(description="补建图片感知哈希索引")
    ap.add_argument("--limit", type=int, default=None, help="只处理前 N 个（测试用）")
    ap.add_argument("--redo", action="store_true",
                    help="连已建过索引的也重算（改了 pHash 参数后用）")
    ap.add_argument("--batch", type=int, default=200,
                    help="每处理多少个落一次库（默认 200）")
    ap.add_argument("--delay", type=float, default=0.0,
                    help="每个文件之间的间隔秒数（默认 0，无网络请求，仅用于放缓磁盘 IO）")
    args = ap.parse_args()

    try:
        return run(args.limit, args.redo, args.batch, args.delay)
    except KeyboardInterrupt:
        print("\n中断：已落库的索引均保留，可直接重跑继续")
        return 130


if __name__ == "__main__":
    sys.exit(main())
