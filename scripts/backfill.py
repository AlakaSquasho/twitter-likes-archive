"""批量回填：读取链接列表，逐条归档（限速、断点续传、失败记录）。

用法:
    python -m scripts.backfill [输入文件] [--limit N] [--delay 秒]

输入文件默认 likes.txt，每行一条帖子链接（twitter/x、bsky.app、e621.net）。
重复运行安全（已归档自动跳过）。
"""

from __future__ import annotations

import argparse
import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from tla import db  # noqa: E402
from tla.archiver import archive_post  # noqa: E402
from tla.config import DB_PATH, DELAY_SECONDS  # noqa: E402
from tla.http import make_client  # noqa: E402
from tla.sources import PostRef, dedupe_refs, extract_one, extract_refs  # noqa: E402


def load_refs(path: Path) -> list[PostRef]:
    refs: list[PostRef] = []
    skipped = 0
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        found = extract_refs(line)
        if not found:
            # 整行就是一个裸推文 ID 的情况
            one = extract_one(line)
            found = [one] if one else []
        if found:
            refs.extend(found)
        else:
            skipped += 1
            print(f"[跳过] 无法解析: {line}")
    if skipped:
        print(f"共 {skipped} 行无法解析为支持的帖子链接")
    return dedupe_refs(refs)


async def run(input_path: Path, limit: int | None, delay: float) -> int:
    refs = load_refs(input_path)
    if limit:
        refs = refs[:limit]
    total = len(refs)
    print(f"待处理 {total} 条（去重后）")

    conn = db.connect(DB_PATH)
    counts = {"ok": 0, "no_media": 0, "deleted": 0, "failed": 0,
              "already": 0}
    errors: list[str] = []

    async with make_client() as client:
        for i, ref in enumerate(refs, 1):
            try:
                r = await archive_post(client, conn, ref)
            except Exception as e:  # 防御：单条意外异常不中断整批
                counts["failed"] += 1
                errors.append(f"{ref.key}\texception\t{type(e).__name__}: {e}")
                print(f"[{i}/{total}] {ref.key} 意外异常: {e}")
                continue

            if r.status in ("already", "already_deleted"):
                counts["already"] += 1
            elif r.status in counts:
                counts[r.status] += 1
            if r.status == "failed":
                errors.append(f"{ref.key}\tfailed\t{r.detail}")
            if r.status == "deleted":
                errors.append(f"{ref.key}\tdeleted\t{r.detail}")

            flag = {"ok": "✓", "no_media": "-", "deleted": "✗",
                    "failed": "!", "already": "=", "already_deleted": "="}.get(r.status, "?")
            extra = f" 图{r.photos}+视频{r.videos}" if r.status == "ok" else ""
            dup_note = f" [重复×{len(r.duplicates)}]" if r.duplicates else ""
            print(f"[{i}/{total}] {flag} {ref.key}{extra}{dup_note}"
                  + (f" ({r.detail})" if r.status == "failed" and r.detail else ""))

            # 已跳过的没发请求，不需要等待；实际发起抓取的才限速
            if not r.done_before and i < total:
                await asyncio.sleep(delay)

    print("\n===== 汇总 =====")
    print(f"新归档: {counts['ok']}  无媒体: {counts['no_media']}  "
          f"已删除: {counts['deleted']}  失败: {counts['failed']}  "
          f"之前已归档: {counts['already']}")
    if errors:
        err_log = input_path.parent / "backfill_errors.log"
        err_log.write_text("\n".join(errors) + "\n", encoding="utf-8")
        print(f"{len(errors)} 条问题已写入 {err_log.name}")
    conn.close()
    return 0


def main() -> int:
    # 重定向时 stdout 为块缓冲，进度会攒到退出才输出；改为行缓冲实时可见
    sys.stdout.reconfigure(line_buffering=True)

    ap = argparse.ArgumentParser(description="帖子媒体批量归档")
    ap.add_argument("input", nargs="?", default="likes.txt",
                    help="链接列表文件（默认 likes.txt）")
    ap.add_argument("--limit", type=int, default=None,
                    help="只处理前 N 条（测试用）")
    ap.add_argument("--delay", type=float, default=None,
                    help="请求间隔秒数（覆盖 DELAY_SECONDS）")
    args = ap.parse_args()

    input_path = Path(args.input)
    if not input_path.exists():
        print(f"输入文件不存在: {input_path}")
        return 1
    delay = args.delay if args.delay is not None else DELAY_SECONDS
    try:
        return asyncio.run(run(input_path, args.limit, delay))
    except KeyboardInterrupt:
        print("\n中断：已完成的事务均已入库，可直接重跑继续")
        return 130


if __name__ == "__main__":
    sys.exit(main())
