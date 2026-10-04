# twitter-likes-archive

把帖子媒体批量归档到本地，并维护双向哈希映射用于去重管理；附带一个 Telegram bot，随时发链接即可增量归档，发一张图还能反查它出自哪条帖子。

- 支持来源：Twitter/X（[FxTwitter](https://github.com/FixTweet/FxTwitter) 免费 API）、Bluesky（AT Protocol 公开 API）、[e621](https://e621.net)（公开 API），均无需登录
- 范围：图片 + 视频/GIF
- 去重：SHA-256 内容哈希，**跨来源**生效（同一张图分别来自 e621 与 Bluesky 会被识别为重复）
- 反查：给 bot 发一张图，查出它出自哪条已归档帖子——SHA-256 精确匹配，落空则用**感知哈希（pHash）**找最相似的一张
- 存储：SQLite（`hash_to_links` / `link_to_hashes` / `processed_tweets` / `media_phashes` 四张表）
- 链接规范：入库统一为 `https://x.com/<作者>/status/<id>`、`https://bsky.app/profile/<handle>/post/<rkey>`、`https://e621.net/posts/<id>`

### 各来源取到的媒体

| 来源 | 图片 | 视频 |
| --- | --- | --- |
| Twitter/X | 原图（`name=orig`） | 原视频 |
| Bluesky | **作者 PDS 上的原始 blob**（不是 cdn.bsky.app 的转码版） | HLS 分片拼接为 `.ts` |
| e621 | 原图 | 原视频（webm/mp4） |

## 安装

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env   # 填入 BOT_TOKEN（bot 功能需要）；可调 DELAY_SECONDS / MEDIA_FILES_PER_DIR / PHASH_MAX_DISTANCE
```

## 批量回填

链接列表放入 `likes.txt`（每行一条，支持 twitter.com / x.com、bsky.app、`at://` 帖子 URI、e621.net / e926.net；整行就是一个裸推文 ID 也可），然后：

```bash
python -m scripts.backfill                # 全量，默认间隔 2 秒
python -m scripts.backfill --limit 5      # 先小样试跑
python -m scripts.backfill --delay 3      # 自定义限速
```

- 幂等：重复运行自动跳过已归档/已删除的帖子；失败的会重试
- 失败与删除清单写入 `backfill_errors.log`
- Ctrl+C 随时中断，已完成条目均已入库，直接重跑继续

## 图片反查的索引

「发一张图反查出自哪条帖子」里的相似匹配需要感知哈希（pHash）索引。归档时新图片会
自动建；**存量图片**要手动跑一次（首次启用该功能、或改了 pHash 参数之后）：

```bash
python -m scripts.phash              # 全量；随时 Ctrl+C 中断，重跑自动跳过已建好的
python -m scripts.phash --limit 20   # 先小样试跑
python -m scripts.phash --redo       # 连已建过的也重算
```

- 只索引静态图（jpg / jpeg / png / webp / bmp / tif / tiff）；视频与 GIF 不参与
- 依赖 Pillow（已列在 `requirements.txt`，`pip install -r requirements.txt` 即装上）
- DCT 是纯 Python 实现，约每张几十毫秒；几万张图大致需要几分钟到几十分钟
- 没建过索引的图片仍然支持 SHA-256 精确反查，只是少了相似匹配

## Telegram bot

在 `.env` 中填入 `BOT_TOKEN` 和 `ALLOWED_USERS`（允许使用的 Telegram 用户，
逗号分隔多个；推荐数字 user_id，向 @userinfobot 发消息可查自己的 ID，也支持用户名写法）后：

```bash
python -m bot.main
```

- 鉴权：仅 `ALLOWED_USERS` 中的用户消息会被处理，其余静默忽略；未配置时拒绝启动
- 处理流程：收到含链接的消息先回复 `⏳ 处理中…`，完成后原地编辑为最终结果
  （成功为 ✅ 归档摘要，失败为 ❌ 失败原因）；一条消息可含多个链接
- 日志：处理日志打印到终端（stdout），含收到的消息、识别出的帖子链接、
  每条归档结果与失败原因；未识别到链接也会记录，便于排查是没收到还是格式问题
- 稳定性：抓取请求与媒体下载均带 3 次指数退避重试；网络故障自动重建连接池；
  Telegram 轮询断线由框架自动重连（启动时就无法联网则退出，恢复后重启即可）
- 移除归档：`/unarchive <链接>`（别名 `/u`）删除该帖子的记录与媒体文件；直接回复一条
  含帖子链接的消息再发 `/u` 同样生效（自动读取被回复消息里的链接）。命令后带链接时
  只移除命令里的链接，不带则回退到被回复的消息
- 图片反查：只发一张图片（不带任何链接）时反查它出自哪条已归档帖子，分两步：
  - **SHA-256 精确匹配**：图片以「文件」方式发送时保留原始字节，能字节级命中 → `🔍 完全匹配`
  - **pHash 近似匹配**：精确查不到时（典型是 Telegram 把「图片」重压缩成 JPEG）按感知
    哈希找最相似的一张 → `🔍 最相似（差异 N/64）`。差异越小越像，10 以内认为同一张图
    （`.env` 的 `PHASH_MAX_DISTANCE` 可调）。措辞是「最相似」而不是「找到」——这是近似
    匹配，请结合差异值判断
- 相似反查需要先建索引：归档时新图自动建；**存量图片跑一次 `python -m scripts.phash`**
  （可中断，重跑自动接着来；只索引静态图，视频不参与）。没建过索引的图片只能精确匹配
- 图片超过 20MB 时 Bot API 不允许 bot 下载，会直接提示

向 bot 发送含帖子链接的消息即可。回复示例：

- `✅ 已归档 3 张图 + 1 个视频`（附规范化链接；有重复内容会附 ⚠️ 提示及来源链接）
- `ℹ️ 此前已归档过` / `➖ 该帖无媒体` / `🚫 已删除` / `❌ 失败原因`
- `/unarchive <链接>`：`🗑 已移除：<键>（N 个媒体文件）` / `ℹ️ 未找到归档记录`
- 只发一张图片：`🔍 完全匹配：<链接>` / `🔍 最相似（差异 3/64）：<链接>` /
  `🔍 未找到匹配的归档记录（精确与相似都没有）`；纯色或近乎空白的图会提示感知哈希不可靠
- 一条消息可发多个链接；不含支持的链接的文本不会触发抓取

## 数据查询

媒体文件平铺存放于分桶目录：`media/<桶号>/<stem>.<扩展名>`，一条帖子有多张图时为 `<stem>_1.jpg`、`<stem>_2.jpg`（序号从 1 起）。Twitter 的 stem 就是推文 ID，其余来源带前缀以示区分：Bluesky 为 `bsky_<handle>_<rkey>`，e621 为 `e621_<帖子ID>`；Bluesky 的视频存为 `.ts`。单目录默认最多 1000 个文件，放满后新文件进下一个桶（同一条帖子的媒体始终在同一桶）；容量由 `.env` 中 `MEDIA_FILES_PER_DIR` 配置。

```sql
-- 某哈希出现在哪些帖子（查重）
SELECT * FROM hash_to_links WHERE sha256 = '<哈希>';
-- 某条帖子的全部媒体哈希与文件
SELECT * FROM link_to_hashes WHERE tweet_id = '<键>';   -- 如 'bsky:handle/3abc'、'e621:12345'
-- 归档进度统计
SELECT status, COUNT(*) FROM processed_tweets GROUP BY status;
-- 感知哈希索引（phash 是 64 位哈希的 16 进制文本，用来看索引建了多少）
SELECT COUNT(*) FROM media_phashes;
SELECT * FROM media_phashes WHERE sha256 = '<哈希>';
```

> 注：`link_to_hashes.tweet_id` / `processed_tweets.tweet_id` 两列现在存的是「帖子键」——
> Twitter 沿用裸数字 ID 以兼容既有数据，其余来源带 `bsky:` / `e621:` 前缀。列名保持不变，
> 因此**升级不需要迁移已有的 archive.db**。
