# twitter-likes-archive

把帖子媒体批量归档到本地，并维护双向哈希映射用于去重管理；附带一个 Telegram bot，随时发链接即可增量归档，发一张图还能反查它出自哪条帖子。

- 支持来源：Twitter/X（[FxTwitter](https://github.com/FixTweet/FxTwitter) 免费 API）、Bluesky（AT Protocol 公开 API）、[e621](https://e621.net)（公开 API），均无需登录
- 范围：图片 + 视频/GIF
- 去重：SHA-256 内容哈希，**跨来源**生效（同一张图分别来自 e621 与 Bluesky 会被识别为重复）；重复的那份不再另存字节，改成硬链接到已有文件
- 反查：给 bot 发一张图，查出它出自哪条已归档帖子——SHA-256 精确匹配，落空则用**感知哈希（pHash）**找最相似的一张
- 存储：SQLite（`hash_to_links` / `link_to_hashes` / `processed_tweets` / `media_phashes` 四张表）
- 自动归档：油猴脚本让**在 x.com 点赞即自动归档**，并在 Telegram 里收到回执（见[点赞自动归档](#点赞自动归档油猴脚本)）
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
cp .env.example .env   # 填入 BOT_TOKEN；可调 DELAY_SECONDS / MEDIA_FILES_PER_DIR / PHASH_MAX_DISTANCE
```

## 批量回填

链接列表放入 `likes.txt`（每行一条，支持 twitter.com / x.com、bsky.app、`at://` 帖子 URI、e621.net / e926.net；整行就是一个裸推文 ID 也可），然后：

```bash
python -m scripts.backfill                # 全量，默认间隔 2 秒
python -m scripts.backfill --limit 5      # 先小样试跑
python -m scripts.backfill --delay 3      # 自定义限速
```

- 幂等：重复运行自动跳过已归档/无媒体的帖子；失败与已删除的链接重发时会重新抓取
- 失败与删除清单写入 `backfill_errors.log`；Ctrl+C 随时中断，重跑接着来

## 图片反查的索引

相似匹配需要感知哈希（pHash）索引：归档时新图片会自动建，**存量图片**要手动跑一次
（首次启用该功能、或改了 pHash 参数之后）：

```bash
python -m scripts.phash              # 全量；随时 Ctrl+C，重跑自动跳过已建好的
python -m scripts.phash --limit 20   # 先小样试跑
python -m scripts.phash --redo       # 连已建过的也重算
```

- 只索引静态图（jpg / jpeg / png / webp / bmp / tif / tiff），视频与 GIF 不参与
- DCT 是纯 Python 实现，约每张几十毫秒；几万张图大致几分钟到几十分钟
- 没建过索引的图片仍能 SHA-256 精确反查，只是少了相似匹配

## Telegram bot

在 `.env` 中填入 `BOT_TOKEN` 和 `ALLOWED_USERS`（允许使用的 Telegram 用户，逗号分隔多个；
推荐数字 user_id，向 @userinfobot 发消息可查自己的 ID）后：

```bash
python -m bot.main
```

- 鉴权：仅 `ALLOWED_USERS` 中的用户消息会被处理，其余静默忽略；未配置时拒绝启动
- 处理流程：收到含链接的消息先回复 `⏳ 处理中…`，抓取/下载进入重试时原地更新为「第几次、失败原因、多久后重试」，完成后写入最终结果；一条消息可含多个链接，不含支持的链接的文本不会触发抓取
- 移除归档：`/unarchive <链接>`（别名 `/u`）删除该帖子的记录与媒体文件；也可直接回复一条
  含链接的消息再发 `/u`
- 图片反查：只发一张图片（不带链接）时先 SHA-256 精确、未命中再 pHash 近似，回复始终带差异值
  `N/64`（10 以内认为同一张，`.env` 的 `PHASH_MAX_DISTANCE` 可调），纯色/近乎空白的图会提示哈希
  不可靠；相似匹配需要先建索引（存量图片跑一次 `python -m scripts.phash`）。图片超过 20MB 时
  Bot API 不允许 bot 下载，会直接提示
- 稳定性：抓取与下载均带 3 次指数退避重试（FxTwitter 偶发 `code: 404` 额外重试 2 次，退避 2s / 4s）；网络故障自动重建连接池；Telegram 轮询断线由框架自动重连；消息处理和 Telegram 收发移出更新队列，归档慢或发消息卡住不会让后续消息无人处理
- 日志：处理日志打到 stdout（收到的消息、识别出的链接、每条结果与失败原因），没识别出链接也记录

回复示例：

- `✅ 已归档 3 张图 + 1 个视频`（附规范化链接；内容与已有帖子重复时附 `⚠️`，已共用同一份文件时为 `♻️`）
- `ℹ️ 此前已归档过` / `➖ 该帖无媒体` / `🚫 已删除` / `❌ 失败原因`
- `/unarchive <链接>`：`🗑 已移除：<键>（N 个媒体文件）` / `ℹ️ 未找到归档记录`
- 只发一张图片：`🔍 完全匹配：<链接>` / `🔍 最相似（差异 3/64）：<链接>` / `🔍 未找到匹配的归档记录`

### 看门狗与外部托管

bot 内置轮询看门狗，专门处理「进程还活着、但事件循环或 Telegram 轮询已经卡死」的情况：下层硬超时
依赖事件循环还能调度，真卡住时不会抛异常，内部重启逻辑也就不会触发。看门狗在独立线程里观察最近
一次成功的 `getUpdates` 响应——它成功同时说明事件循环和 Telegram 链路都正常。超过阈值仍没有成功
响应时，直接往 stderr 写一行 `看门狗：…` 并以退出码 1 结束进程。

**看门狗只负责退出，不负责拉起**，必须由外部 supervisor 托管：systemd `Restart=always`、Docker
`restart: unless-stopped` 或 macOS launchd `KeepAlive`。`nohup python -m bot.main &` 裸跑时进程被
看门狗杀掉后没有东西会再拉起它；内部的重启逻辑也兜不住这种硬退出。检查只在每轮 `run_polling`
期间进行，内部异常重启的退避和正常退出不会误触发。

`.env` 可调（默认开启，改完需重启 bot）：

```bash
WATCHDOG_ENABLED=true
WATCHDOG_CHECK_INTERVAL=30          # 检查间隔（秒）
WATCHDOG_STALE_SECONDS=600          # 已有成功轮询后，多久没有新的成功就退出
WATCHDOG_STARTUP_GRACE_SECONDS=900  # 一轮轮询首次成功前的启动宽限
```

`WATCHDOG_STALE_SECONDS` 应明显大于长轮询的 90s 读超时，给连续几次网络失败留余地；首次成功前
（含初始化）用的是启动宽限。看门狗被杀后会跳过关闭流程，归档库事务和下载的原子改名本身按进程
可能中断设计，重新拉起后正常继续。

macOS 用 launchd 托管时，创建 `logs/`，复制模板 `deploy/com.example.twitter-likes-archive.plist`，
替换其中的 `{{PYTHON_PATH}}`（建议填 `.venv/bin/python` 的绝对路径）和 `{{REPO_PATH}}` 后安装：

```bash
mkdir -p logs
cp deploy/com.example.twitter-likes-archive.plist ~/Library/LaunchAgents/
# 编辑 ~/Library/LaunchAgents/com.example.twitter-likes-archive.plist 中的占位符
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.example.twitter-likes-archive.plist
```

launchd 启动环境极简，`BOT_TOKEN`、`ALLOWED_USERS` 等配置请放在项目根目录的 `.env` 里。停止并卸载：

```bash
launchctl bootout gui/$(id -u)/com.example.twitter-likes-archive
```

## 点赞自动归档（油猴脚本）

在 x.com 上点赞就自动归档该帖子，并在 Telegram 里收到一条回执——**不需要再申请第二个 bot**。

### 服务端配置

在 `.env` 里加上（改完**必须重启** `python -m bot.main`，`.env` 只在启动时读一次）：

```bash
# 随机 token；留空则完全不启动这个接口，不影响现有功能
# python3 -c "import secrets;print(secrets.token_urlsafe(32))"
INGEST_TOKEN=<一串随机字符>

# 归档机的局域网 IP（用 ifconfig / ipconfig 查），否则只监听本机、浏览器连不上
INGEST_HOST=192.168.1.20
INGEST_PORT=8765

# 可选：回执发到群里（负数群 ID）；留空则发到你与 bot 的私聊
# INGEST_NOTIFY_CHAT_ID=-1001234567890
```

启动日志会打印实际监听的地址，方便核对；记得在归档机的防火墙放行该端口。
**这个接口能触发归档并写盘，务必配强随机 token，不要暴露到公网**——跨机访问建议走
Tailscale / WireGuard 之类的组网，而不是端口映射。

### 安装油猴脚本

1. 浏览器装 [Tampermonkey](https://www.tampermonkey.net/)
2. 新建脚本，把 `userscript/twitter-likes-archive.user.js` 的内容粘进去保存
   （首次安装时 Tampermonkey 会就 `@connect *` 请求授权；把脚本里的 `@connect` 改成归档机 IP
   可以收窄这个权限）
3. 打开 x.com，点右下角徽章 → **设置** → 填入 `http://<归档机IP>:8765` 与上面的 `INGEST_TOKEN`
   （token 存在浏览器本地，不写进脚本源码）

### 使用

点赞即可。右下角徽章形如 `⚡ 128`（累计归档数），有待发/失败时追加 `· ⏳2` / `· ✖1`，颜色区分
状态（绿=连通、黄=有积压、红=有失败），每次点赞弹一条结果提示。**徽章可拖动**（位置存在浏览器里，
刷新后仍在，会被夹在视口内），轻点才是开关面板；面板上方是不动的状态区，下方是固定高度、内部自己滚的
日志区（留最近 20 条，存在浏览器本地）。面板上的按钮：设置、重发失败、清空队列、清空记录——
「清空记录」只清浏览器本地，归档机上的文件与数据库不受影响。

Telegram 里会出现一条回执，**脚本发起的归档首行带 `⚡ 来自 x.com 点赞`**：

```
⚡ 来自 x.com 点赞
✅ 已归档 3 张图
https://x.com/xxx/status/1234567890
```

- **一次点赞 = 一条回执**：点赞转发帖也只有一条（服务端改按被转发的原帖归档）。归档够快就直接出
  结果，耗时长的（视频）会先冒一条「⏳ 归档中…」再原地改成结果。取消赞后再点赞是两次点赞操作，
  就回两条，第二条是「ℹ️ 此前已归档过」——不想在 Telegram 里看到这第二条，就把 `.env` 的
  `INGEST_NOTIFY_ALREADY` 设成 `false`（浏览器里的提示照旧，你直接发给 bot 的链接也照旧回复）
- 检测方式：拦截 X 的 `FavoriteTweet` GraphQL 请求（覆盖时间线、详情页、引用推文、键盘快捷键），
  另有点击兜底；兜底会等主路径先报，所以一次点赞只发一条请求。只匹配 operation 名，
  X 轮换 GraphQL 的 queryId 不受影响
- 只认点赞。取消点赞不会取消归档，要删档仍用 `/unarchive`
- 归档机休眠/离线时点赞不会丢：请求进本地队列按指数退避重试，机器恢复后自动补齐

### 覆盖范围与注意

- **手机 App 上点的赞不会被归档**：脚本只能看到浏览器里的请求。手机上点的赞需要事后在电脑上打开
  该帖子点赞，或把链接发给 bot
- 群回执：bot 在群里默认开着 privacy mode，只能收到命令和 @提及。想让那个群同时充当手动转发通道
  （手动贴链接也能归档），要去 @BotFather 关掉 privacy mode
- 连接是明文 HTTP + token，适合内网/VPN 环境；要跨公网请自行加 HTTPS 反代

## 数据查询

媒体文件平铺存放于 `media/<桶号>/<stem>.<扩展名>`，一条帖子多张图时为 `<stem>_1.jpg`、
`<stem>_2.jpg`。Twitter 的 stem 就是推文 ID，其余来源带前缀（Bluesky `bsky_<handle>_<rkey>`、
e621 `e621_<帖子ID>`；Bluesky 的视频存为 `.ts`）。单目录最多 `MEDIA_FILES_PER_DIR`（默认 1000）个
文件，同一条帖子的媒体始终在同一桶。同一份内容被多条帖子归档时只有第一次占盘，后来者的文件名是指向
它的**硬链接**（不支持硬链接的文件系统会退回独立副本并在日志里记一条警告）；`/unarchive` 各删各的名字。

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
