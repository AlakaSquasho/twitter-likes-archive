# twitter-likes-archive

把 Twitter/X 点赞的帖子媒体批量归档到本地，并维护双向哈希映射用于去重管理；附带一个 Telegram bot，随时发链接即可增量归档。

- 抓取：[FxTwitter](https://github.com/FixTweet/FxTwitter) 免费 API（无需登录）
- 范围：图片 + 视频/GIF
- 去重：SHA-256 内容哈希
- 存储：SQLite（`hash_to_links` / `link_to_hashes` / `processed_tweets` 三张表）
- 链接规范：入库统一为 `https://x.com/<作者>/status/<id>`（作者 handle 来自 API 响应，零额外请求）

## 安装

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env   # 填入 BOT_TOKEN（bot 功能需要）；可调 DELAY_SECONDS / MEDIA_FILES_PER_DIR
```

## 批量回填 likes

链接列表放入 `likes.txt`（每行一条，支持 twitter.com / x.com 各种路径形式），然后：

```bash
python -m scripts.backfill                # 全量，默认间隔 2 秒
python -m scripts.backfill --limit 5      # 先小样试跑
python -m scripts.backfill --delay 3      # 自定义限速
```

- 幂等：重复运行自动跳过已归档/已删除的推文；失败的会重试
- 失败与删除清单写入 `backfill_errors.log`
- Ctrl+C 随时中断，已完成条目均已入库，直接重跑继续

## Telegram bot

在 `.env` 中填入 `BOT_TOKEN` 和 `ALLOWED_USERS`（允许使用的 Telegram 用户，
逗号分隔多个；推荐数字 user_id，向 @userinfobot 发消息可查自己的 ID，也支持用户名写法）后：

```bash
python -m bot.main
```

- 鉴权：仅 `ALLOWED_USERS` 中的用户消息会被处理，其余静默忽略；未配置时拒绝启动
- 处理流程：收到含链接的消息先回复 `⏳ 处理中…`，完成后原地编辑为最终结果
  （成功为 ✅ 归档摘要，失败为 ❌ 失败原因）；一条消息可含多个链接
- 日志：处理日志打印到终端（stdout），含收到的消息、识别出的推文 ID、
  每条归档结果与失败原因；未识别到链接也会记录，便于排查是没收到还是格式问题
- 稳定性：FxTwitter 请求与媒体下载均带 3 次指数退避重试；网络故障自动重建连接池；
  Telegram 轮询断线由框架自动重连（启动时就无法联网则退出，恢复后重启即可）
- 移除归档：`/unarchive <链接>`（别名 `/u`）删除该推文的记录与媒体文件；直接回复一条
  含推文链接的消息再发 `/u` 同样生效（自动读取被回复消息里的链接）。命令后带链接时
  只移除命令里的链接，不带则回退到被回复的消息

向 bot 发送含推文链接的消息即可。回复示例：

- `✅ 已归档 3 张图 + 1 个视频`（附规范化链接；有重复内容会附 ⚠️ 提示及来源链接）
- `ℹ️ 此前已归档过` / `➖ 该帖无媒体` / `🚫 已删除` / `❌ 失败原因`
- `/unarchive <链接>`：`🗑 已移除：<id>（N 个媒体文件）` / `ℹ️ 未找到归档记录`
- 一条消息可发多个链接；非推特文本不会触发抓取

## 数据查询

媒体文件平铺存放于分桶目录：`media/<桶号>/<tweetId>.<扩展名>`，一条帖子有多张图时为 `<tweetId>_1.jpg`、`<tweetId>_2.jpg`（序号从 1 起）。单目录默认最多 1000 个文件，放满后新文件进下一个桶（同一条帖子的媒体始终在同一桶）；容量由 `.env` 中 `MEDIA_FILES_PER_DIR` 配置。

```sql
-- 某哈希出现在哪些推文（查重）
SELECT * FROM hash_to_links WHERE sha256 = '<哈希>';
-- 某条推文的全部媒体哈希与文件
SELECT * FROM link_to_hashes WHERE tweet_id = '<id>';
-- 归档进度统计
SELECT status, COUNT(*) FROM processed_tweets GROUP BY status;
```
