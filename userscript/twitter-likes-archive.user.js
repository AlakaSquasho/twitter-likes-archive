// ==UserScript==
// @name         点赞自动归档 · twitter-likes-archive
// @namespace    tla
// @version      1.2.0
// @description  在 x.com 点赞时把该帖子发给本地归档服务，并显示归档结果
// @match        https://x.com/*
// @match        https://twitter.com/*
// @grant        GM_xmlhttpRequest
// @grant        GM_setValue
// @grant        GM_getValue
// @grant        GM_addStyle
// @grant        GM_registerMenuCommand
// @grant        GM_notification
// @grant        unsafeWindow
// @connect      *
// @run-at       document-start
// @noframes
// ==/UserScript==

// @connect * 是为了开箱即用（归档机 IP 由你在菜单里填，脚本事先不知道）。
// 更稳妥的做法是把它收窄成归档机的地址，例如：
//     // @connect      192.168.1.20
//     // @connect      127.0.0.1

(function () {
  "use strict";

  const KEY_CFG = "tla_cfg";          // { base, token }
  const KEY_QUEUE = "tla_queue";      // [{ id, op, tries, nextAt }]
  // { <推文ID>: 时间戳 }：本机记下「归档过的帖子」，只为徽章上的计数。
  // 刻意不拿它挡重复提交——点赞→取消→再点赞应当立刻照常走一遍，
  // 否则测试时得等窗口过期才知道有没有生效。
  const KEY_DONE = "tla_done";
  const KEY_HISTORY = "tla_history";  // 最近几条结果，给面板看
  const KEY_LASTERR = "tla_lasterr";  // { text, at }，让徽章持续报红直到下次成功

  const LASTERR_HOLD_MS = 3600000;    // 配置类错误报红保留 1 小时

  const TICK_MS = 30000;              // 队列扫描间隔
  const SEND_GAP_MS = 1000;           // 两条之间的空隙，别把连接堆在归档锁前
  const BACKOFF_BASE_MS = 30000;
  const BACKOFF_MAX_MS = 600000;
  const MAX_TRIES = 30;               // 超过就停手，等手动重发
  const MAX_QUEUE = 500;
  const DONE_TTL_MS = 7 * 24 * 3600 * 1000;   // 计数只留最近这么久，免得无限长大
  // 点击兜底等多久才决定自己发不发：主路径（拦截 GraphQL 请求）正常时，
  // 一次点赞在它那儿已经报过了，兜底就不该再发一遍
  const FALLBACK_DELAY_MS = 3000;
  // 与服务端的 ARCHIVE_TIMEOUT 一致：长视频要等挺久，客户端超时设短了会误报失败
  const REQUEST_TIMEOUT_MS = 600000;
  const HISTORY_MAX = 20;
  const LIKE_OP = "FavoriteTweet";    // 只认这个 operation 名，不硬编码 queryId
  const UNLIKE_OP = "UnfavoriteTweet";

  // unsafeWindow 才能改到页面自身的 fetch/XHR；只改沙箱里的 window 是无效的
  const win = typeof unsafeWindow !== "undefined" ? unsafeWindow : window;

  // ---------- 配置与队列（都存 GM 存储，跨会话保留）----------

  function readJSON(key, fallback) {
    try {
      const raw = GM_getValue(key, "");
      if (!raw) return fallback;
      const value = JSON.parse(raw);
      return value === null || value === undefined ? fallback : value;
    } catch (e) {
      return fallback;
    }
  }

  function writeJSON(key, value) {
    try {
      GM_setValue(key, JSON.stringify(value));
    } catch (e) {
      /* 存储写失败不影响使用，忽略 */
    }
  }

  function getCfg() {
    const cfg = readJSON(KEY_CFG, {});
    return { base: (cfg.base || "").trim(), token: (cfg.token || "").trim() };
  }

  function configured() {
    const cfg = getCfg();
    return Boolean(cfg.base && cfg.token);
  }

  function getQueue() {
    const q = readJSON(KEY_QUEUE, []);
    return Array.isArray(q) ? q : [];
  }

  function setQueue(q) {
    writeJSON(KEY_QUEUE, q);
  }

  function markDone(id) {
    const done = readJSON(KEY_DONE, {});
    const now = Date.now();
    done[id] = now;
    // 顺手清掉过期的，免得这个表无限长大
    for (const key of Object.keys(done)) {
      if (now - done[key] > DONE_TTL_MS) delete done[key];
    }
    writeJSON(KEY_DONE, done);
  }

  // 主路径（拦截 FavoriteTweet 请求）报了赞的时间。点击兜底用它判断
  // 「这次点击是不是已经被主路径处理过了」，从而不重复发第二条请求。
  let lastHookLikeAt = 0;

  // 本页面会话里已经为哪些帖子报过「点赞」。同一次点赞可能被多个信号重复发现，
  // 只有在明确观察到取消赞之后才允许再次提交，否则取消→再点赞的测试会受影响。
  const reportedLikes = new Set();
  let opSeq = 0;

  // 一次点赞动作的操作 ID。队列里的自动重试会复用同一个 ID，服务端据此识别
  // 「响应丢了，客户端又送了一遍」，不会重复归档或重复发回执。
  function newOp() {
    opSeq += 1;
    return "op-" + Date.now().toString(36) + "-" + opSeq + "-"
      + Math.random().toString(36).slice(2, 8);
  }

  function pushHistory(entry) {
    const history = readJSON(KEY_HISTORY, []);
    const list = Array.isArray(history) ? history : [];
    list.unshift(entry);
    writeJSON(KEY_HISTORY, list.slice(0, HISTORY_MAX));
  }

  function lastError() {
    const err = readJSON(KEY_LASTERR, null);
    if (!err || !err.at) return null;
    if (Date.now() - err.at > LASTERR_HOLD_MS) return null;
    return err.text || "出错了";
  }

  function setLastError(text) {
    writeJSON(KEY_LASTERR, { text: text, at: Date.now() });
  }

  function clearLastError() {
    writeJSON(KEY_LASTERR, null);
  }

  // ---------- 界面：徽章 + 面板 + 瞬时提示 ----------

  const CSS = [
    ".tla-badge{position:fixed;right:12px;bottom:12px;z-index:2147483647;",
    "font:12px/1.6 -apple-system,BlinkMacSystemFont,'Segoe UI',sans-serif;",
    "padding:4px 10px;border-radius:14px;color:#fff;cursor:grab;",
    "touch-action:none;",   // 触屏上按住拖动时别让页面跟着滚
    // nowrap 是必需的：徽章用 left/top 定位后「可用宽度 = 视口宽 − left」，
    // 拖到靠右时可用宽度变小，文字就会被挤成两行
    "white-space:nowrap;",
    "background:#8e8e93;box-shadow:0 1px 4px rgba(0,0,0,.3);user-select:none;}",
    ".tla-ok{background:#34c759;}.tla-wait{background:#ff9f0a;}",
    ".tla-bad{background:#ff3b30;}.tla-off{background:#8e8e93;}",
    // left/top 由 JS 按徽章位置算，故这里不写死 right/bottom。
    // 纵向 flex：头部固定不滚，日志区自己滚——面板总高就不会被日志撑长。
    ".tla-panel{position:fixed;left:0;top:0;z-index:2147483647;width:320px;",
    "display:none;flex-direction:column;background:#15202b;color:#e7e9ea;",
    "font:12px/1.6 -apple-system,BlinkMacSystemFont,'Segoe UI',sans-serif;",
    "border:1px solid #38444d;border-radius:10px;padding:10px;",
    "box-shadow:0 4px 16px rgba(0,0,0,.5);}",
    ".tla-panel.tla-open{display:flex;}",
    ".tla-panel h4{margin:0 0 6px;font-size:13px;}",
    ".tla-head{flex:none;}",
    // flex-basis 固定高度（内容多了在里面滚），面板总高才不随记录数变化；
    // 视口太矮时允许被压缩到 min-height
    ".tla-log{flex:0 1 132px;min-height:56px;overflow-y:auto;overflow-x:hidden;",
    "margin-top:8px;border-top:1px solid #22303c;padding-top:2px;}",
    ".tla-row{padding:3px 0;border-bottom:1px solid #22303c;word-break:break-all;}",
    ".tla-panel .tla-actions{display:flex;flex-wrap:wrap;gap:6px;margin-top:8px;}",
    ".tla-panel button{flex:1 1 auto;white-space:nowrap;padding:4px 6px;",
    "border-radius:6px;cursor:pointer;border:1px solid #38444d;",
    "background:#1e2732;color:#e7e9ea;font-size:12px;}",
    ".tla-toast{position:fixed;left:0;top:0;z-index:2147483647;",
    "background:rgba(0,0,0,.85);color:#fff;padding:6px 12px;border-radius:8px;",
    "font:12px/1.6 -apple-system,BlinkMacSystemFont,'Segoe UI',sans-serif;",
    "opacity:0;transition:opacity .25s;pointer-events:none;}",
    ".tla-toast.tla-show{opacity:1;}",
  ].join("");

  const KEY_POS = "tla_pos";          // { left, top }，徽章被拖到哪儿
  const BADGE_MARGIN = 12;
  const DRAG_SLOP = 4;                // 位移不超过这么多像素就算点击，不算拖动

  let badgeEl = null;
  let panelEl = null;
  let toastEl = null;
  let toastTimer = null;
  let dragActive = false;

  function clamp(value, low, high) {
    if (high < low) return low;       // 视口比元素还小时别产生反区间
    return Math.max(low, Math.min(value, high));
  }

  function buildUI() {
    if (!document.body) return;
    GM_addStyle(CSS);

    badgeEl = document.createElement("div");
    badgeEl.className = "tla-badge";

    panelEl = document.createElement("div");
    panelEl.className = "tla-panel";

    toastEl = document.createElement("div");
    toastEl.className = "tla-toast";

    document.body.appendChild(badgeEl);
    document.body.appendChild(panelEl);
    document.body.appendChild(toastEl);

    installDrag();
  }

  /** 徽章既是被拖动的把手，也是面板的开关——靠位移量区分这两件事。 */
  function installDrag() {
    let moved = false;
    let offsetX = 0;
    let offsetY = 0;
    let startX = 0;
    let startY = 0;

    function place(left, top) {
      badgeEl.style.left = left + "px";
      badgeEl.style.top = top + "px";
      badgeEl.style.right = "auto";
      badgeEl.style.bottom = "auto";
    }

    badgeEl.addEventListener("pointerdown", function (event) {
      if (typeof event.button === "number" && event.button !== 0) return;
      const rect = badgeEl.getBoundingClientRect();
      dragActive = true;
      moved = false;
      offsetX = event.clientX - rect.left;
      offsetY = event.clientY - rect.top;
      startX = event.clientX;
      startY = event.clientY;
      try { badgeEl.setPointerCapture(event.pointerId); } catch (e) { /* 忽略 */ }
      badgeEl.style.cursor = "grabbing";
      event.preventDefault();
    });

    badgeEl.addEventListener("pointermove", function (event) {
      if (!dragActive) return;
      if (!moved && Math.abs(event.clientX - startX) <= DRAG_SLOP
          && Math.abs(event.clientY - startY) <= DRAG_SLOP) {
        return;
      }
      moved = true;
      place(
        clamp(event.clientX - offsetX, 0, win.innerWidth - badgeEl.offsetWidth),
        clamp(event.clientY - offsetY, 0, win.innerHeight - badgeEl.offsetHeight));
      if (panelOpen()) placePanel();
    });

    function finish(event) {
      if (!dragActive) return;
      dragActive = false;
      badgeEl.style.cursor = "grab";
      try { badgeEl.releasePointerCapture(event.pointerId); } catch (e) { /* 忽略 */ }
      if (!moved) {
        togglePanel();
        return;
      }
      const rect = badgeEl.getBoundingClientRect();
      writeJSON(KEY_POS, { left: Math.round(rect.left), top: Math.round(rect.top) });
    }

    badgeEl.addEventListener("pointerup", finish);
    badgeEl.addEventListener("pointercancel", function () {
      dragActive = false;
      badgeEl.style.cursor = "grab";
    });
  }

  /** 把存下来的位置应用回徽章；没存过就用 CSS 的右下角默认值。 */
  function applyPos() {
    if (!badgeEl) return;
    const pos = readJSON(KEY_POS, null);
    if (!pos || typeof pos.left !== "number" || typeof pos.top !== "number") return;
    badgeEl.style.left = clamp(pos.left, 0,
      win.innerWidth - badgeEl.offsetWidth) + "px";
    badgeEl.style.top = clamp(pos.top, 0,
      win.innerHeight - badgeEl.offsetHeight) + "px";
    badgeEl.style.right = "auto";
    badgeEl.style.bottom = "auto";
  }

  /** 面板贴着徽章放，并且始终留在视口内（徽章拖到边上时也不越界）。 */
  function placePanel() {
    if (!badgeEl || !panelEl) return;
    const badge = badgeEl.getBoundingClientRect();
    const width = Math.min(320, win.innerWidth - 2 * BADGE_MARGIN);
    panelEl.style.width = width + "px";

    const left = clamp(badge.right - width, BADGE_MARGIN,
                       win.innerWidth - width - BADGE_MARGIN);
    panelEl.style.left = left + "px";
    panelEl.style.right = "auto";

    // 上限按视口给足（要留出徽章和两侧边距），再量实际高度决定放上方还是下方
    panelEl.style.maxHeight =
      Math.max(120, win.innerHeight - 2 * BADGE_MARGIN - 40) + "px";
    const height = panelEl.offsetHeight;
    let top = badge.top - 8 - height;
    if (top < BADGE_MARGIN) {
      top = Math.min(badge.bottom + 8, win.innerHeight - height - BADGE_MARGIN);
    }
    panelEl.style.top = Math.max(BADGE_MARGIN, top) + "px";
    panelEl.style.bottom = "auto";
  }

  /** 瞬时提示也贴着徽章走，免得徽章拖到别处、提示还留在原来那个角落。 */
  function placeToast() {
    if (!badgeEl || !toastEl) return;
    const badge = badgeEl.getBoundingClientRect();
    const width = toastEl.offsetWidth || 120;
    toastEl.style.left = clamp(badge.right - width, BADGE_MARGIN,
                               win.innerWidth - width - BADGE_MARGIN) + "px";
    toastEl.style.right = "auto";
    let top = badge.top - 8 - (toastEl.offsetHeight || 28);
    if (top < BADGE_MARGIN) top = badge.bottom + 8;
    toastEl.style.top = Math.max(BADGE_MARGIN, top) + "px";
    toastEl.style.bottom = "auto";
  }

  /** 面板是否展开。用类而不是 display 字面值，免得跟 CSS 的 flex 互相打架。 */
  function panelOpen() {
    return Boolean(panelEl) && panelEl.classList.contains("tla-open");
  }

  function togglePanel() {
    if (!panelEl) return;
    if (panelOpen()) panelEl.classList.remove("tla-open");
    else panelEl.classList.add("tla-open");
    if (panelOpen()) render();   // render 末尾会在面板打开时重新定位
  }

  function toast(text) {
    if (!toastEl) return;
    toastEl.textContent = text;
    placeToast();
    toastEl.classList.add("tla-show");
    if (toastTimer) clearTimeout(toastTimer);
    toastTimer = setTimeout(function () {
      if (toastEl) toastEl.classList.remove("tla-show");
    }, 3000);
  }

  function describe(res) {
    if (!res) return "✖ 归档失败";
    if (res.error === "unauthorized") return "🔑 token 不对，请在菜单里重设";
    if (res.error === "invalid_link") return "❓ 不是可识别的帖子链接";
    if (res.error === "busy") return "⏳ 上一条还在处理，稍后重试";
    const status = res.status;
    if (status === "ok") {
      const parts = [];
      if (res.photos) parts.push(res.photos + " 张图");
      if (res.videos) parts.push(res.videos + " 个视频");
      return "✓ 已归档" + (parts.length ? " " + parts.join(" + ") : "");
    }
    if (status === "already") return "ℹ️ 此前已归档过";
    if (status === "no_media") return "➖ 该帖无媒体";
    if (status === "deleted") return "🚫 帖子不存在或已删除";
    return "✖ 归档失败";
  }

  function render() {
    if (!badgeEl) return;
    const queue = getQueue();
    const failed = queue.filter(function (it) { return (it.tries || 0) >= MAX_TRIES; }).length;
    const done = readJSON(KEY_DONE, {});
    const error = lastError();

    let cls = "tla-ok";
    if (!configured()) cls = "tla-off";
    else if (failed || error) cls = "tla-bad";
    else if (queue.length) cls = "tla-wait";
    badgeEl.className = "tla-badge " + cls;

    const count = Object.keys(done).length;
    // 文案尽量短：徽章是浮在页面上的小胶囊，长了会占地方。
    // 完整说法放在 title 里，鼠标一悬停就能看到
    badgeEl.textContent = "⚡ " + count
      + (queue.length ? " · ⏳" + queue.length : "")
      + (failed ? " · ✖" + failed : "");
    if (!configured()) {
      badgeEl.title = "还没配置归档服务，点击查看详情";
    } else if (error) {
      badgeEl.title = "上次出错：" + error;
    } else {
      badgeEl.title = "已归档 " + count + " 条"
        + (queue.length ? "，待发 " + queue.length + " 条" : "")
        + (failed ? "，失败 " + failed + " 条" : "")
        + "\n" + getCfg().base + "（点击查看详情）";
    }

    if (!panelEl) return;
    const history = readJSON(KEY_HISTORY, []);
    const rows = (Array.isArray(history) ? history : []).map(function (h) {
      return '<div class="tla-row">' + escapeHtml(h.text) + "</div>";
    }).join("");

    // 重刷 innerHTML 会丢掉日志区的滚动位置，先记下来再还原——
    // 否则每来一条新记录就把正在翻旧日志的人弹回顶部
    const oldLog = panelEl.querySelector(".tla-log");
    const scrollTop = oldLog ? oldLog.scrollTop : 0;

    panelEl.innerHTML =
      "<h4>点赞自动归档</h4>" +
      // 头部固定不动
      '<div class="tla-head">' +
      '<div class="tla-row">服务：' + escapeHtml(getCfg().base || "（未配置）") + "</div>" +
      (error ? '<div class="tla-row">⚠️ 上次出错：' + escapeHtml(error) + "</div>" : "") +
      '<div class="tla-row">已归档 ' + count + " · 待发 " + queue.length +
      " · 失败 " + failed + "</div>" +
      '<div class="tla-actions">' +
      "<button id='tla-set'>设置</button>" +
      "<button id='tla-retry'>重发失败</button>" +
      "<button id='tla-clear'>清空队列</button>" +
      "<button id='tla-forget'>清空记录</button>" +
      "</div>" +
      "</div>" +
      // 日志区限高、内部滚动，面板总高因此恒定
      '<div class="tla-log">' +
      (rows || '<div class="tla-row">（暂无记录）</div>') +
      "</div>";

    const newLog = panelEl.querySelector(".tla-log");
    if (newLog) newLog.scrollTop = scrollTop;

    const setBtn = panelEl.querySelector("#tla-set");
    const retryBtn = panelEl.querySelector("#tla-retry");
    const clearBtn = panelEl.querySelector("#tla-clear");
    const forgetBtn = panelEl.querySelector("#tla-forget");
    if (setBtn) setBtn.addEventListener("click", openSettings);
    if (retryBtn) {
      retryBtn.addEventListener("click", function () {
        const q = getQueue().map(function (it) {
          return { id: it.id, tries: 0, nextAt: Date.now() };
        });
        setQueue(q);
        toast("已重置重试计数");
        render();
        pump();
      });
    }
    if (clearBtn) {
      clearBtn.addEventListener("click", function () {
        if (!confirm("清空待发队列？这些点赞将不会再被归档（除非重新提交）。")) return;
        setQueue([]);
        render();
      });
    }
    if (forgetBtn) {
      forgetBtn.addEventListener("click", function () {
        if (!confirm("清空本机记录？\n\n"
            + "· 面板里的日志与徽章上的「已归档」计数会清零\n"
            + "· 待发队列不受影响\n"
            + "· 清的是浏览器本地记录；归档机上的文件与数据库完全不受影响")) return;
        writeJSON(KEY_HISTORY, []);
        writeJSON(KEY_DONE, {});
        clearLastError();
        toast("本机记录已清空");
        render();
      });
    }

    // 文案变长后徽章会变宽，可能顶出视口右边；拖动中别插手，否则会把手指位置拽偏
    if (!dragActive) applyPos();
    // 内容变了高度也会变，面板开着就得重新找个不越界的位置
    if (panelOpen()) placePanel();
  }

  function escapeHtml(value) {
    return String(value === null || value === undefined ? "" : value)
      .replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");
  }

  function openSettings() {
    const cfg = getCfg();
    const base = prompt(
      "归档服务地址（如 http://192.168.1.20:8765）\n对应 .env 里的 INGEST_HOST 和 INGEST_PORT",
      cfg.base || "http://");
    if (base === null) return;
    const token = prompt("访问 token（.env 里的 INGEST_TOKEN）", cfg.token || "");
    if (token === null) return;
    writeJSON(KEY_CFG, { base: base.trim().replace(/\/+$/, ""), token: token.trim() });
    clearLastError();   // 刚改过配置，让徽章有机会变回绿
    toast("设置已保存");
    render();
  }

  // ---------- 发送与重试队列 ----------

  function send(item, callback) {
    const id = item.id;
    const cfg = getCfg();
    if (!cfg.base || !cfg.token) {
      callback({ ok: false, error: "unconfigured", retry: false });
      return;
    }
    // 必须用 GM_xmlhttpRequest 而不是页面的 fetch：https 页面打 http 接口会被
    // 混合内容策略直接拦死，且跨域本来也需要 CORS 头（我们服务端刻意不发）
    GM_xmlhttpRequest({
      method: "POST",
      url: cfg.base + "/ingest",
      headers: {
        "Content-Type": "application/json",
        "Authorization": "Bearer " + cfg.token,
      },
      data: JSON.stringify({
        text: "https://x.com/i/web/status/" + id,
        op: item.op || "",
      }),
      timeout: REQUEST_TIMEOUT_MS,
      onload: function (resp) {
        let data = null;
        try {
          data = JSON.parse(resp.responseText);
        } catch (e) {
          data = null;
        }
        if (!data) {
          // 响应不是我们的 JSON（代理错误页之类）：5xx 与 408/429 值得重试
          const retryable = resp.status >= 500 || resp.status === 408 || resp.status === 429;
          callback({ ok: false, error: "http_" + resp.status, retry: retryable });
          return;
        }
        callback(data);
      },
      onerror: function () {
        callback({ ok: false, error: "network", retry: true });
      },
      ontimeout: function () {
        // 服务端还在处理时客户端超时：重发是安全的（服务端幂等，会回 already）
        callback({ ok: false, error: "timeout", retry: true });
      },
    });
  }

  let sending = false;
  let sendingId = null;
  let sendStartedAt = 0;

  function stamp() {
    return new Date().toLocaleTimeString() + "  ";
  }

  /** 把一次请求的结果落到队列上：终态出队、可重试的退避后留在队里。 */
  function applyResult(id, res) {
    const q = getQueue();
    let pos = -1;
    for (let i = 0; i < q.length; i++) {
      if (q[i].id === id) { pos = i; break; }
    }
    if (pos < 0) return;   // 别的标签页已经处理掉了

    if (res && res.retry === false) {
      // 一次点赞可能被重复检测成多条队列项：拿到终态后把它们一起清掉，
      // 否则残留项会接着把同一条帖子再归档（已经成功后再收到 already）。
      for (let i = q.length - 1; i >= 0; i--) {
        if (q[i].id === id) q.splice(i, 1);
      }
      const text = describe(res);
      if (res.status) {
        // 拿到的是真正的归档结论（ok / already / no_media / deleted）
        markDone(id);
        clearLastError();
      } else {
        // 请求层面的错误（token 不对、链接认不出）：不再自动重试，但也**不能**
        // 记成已归档——那样修好配置后重新点赞就成了永远不动的死记录。
        // 改为让徽章持续报红，直到下一次成功归档。
        setLastError(text + "（点赞 " + id + "）");
      }
      toast(text);
      pushHistory({ text: stamp() + text + "  " + id, id: id });
    } else {
      const tries = (q[pos].tries || 0) + 1;
      q[pos].tries = tries;
      q[pos].nextAt = Date.now() + Math.min(
        BACKOFF_BASE_MS * Math.pow(2, Math.min(tries, 10)), BACKOFF_MAX_MS);
      if (tries === 1) {
        pushHistory({ text: stamp() + "✖ 失败，已入队重试  " + id, id: id });
      }
      toast("✖ 归档失败，已入队重试");
    }
    setQueue(q);
    render();
  }

  function pump() {
    if (sending) {
      // 看门狗：MV3 下 service worker 被回收时 GM_xmlhttpRequest 的回调可能永不
      // 触发，sending 会永远卡在 true、整个队列就此停摆（而且毫无提示）。超过
      // 上限就当作一次超时失败处理，让它按退避重新排队。
      if (Date.now() - sendStartedAt > REQUEST_TIMEOUT_MS + 30000) {
        const stuckId = sendingId;
        sending = false;
        sendingId = null;
        if (stuckId) applyResult(stuckId, null);
      } else {
        return;
      }
    }
    if (!configured()) {
      render();
      return;
    }
    const queue = getQueue();
    const now = Date.now();
    let index = -1;
    for (let i = 0; i < queue.length; i++) {
      if (queue[i].nextAt <= now && (queue[i].tries || 0) < MAX_TRIES) {
        index = i;
        break;
      }
    }
    if (index < 0) {
      render();
      return;
    }

    const item = queue[index];
    if (!item.op) {
      item.op = newOp();
      setQueue(queue);
    }
    sending = true;
    sendingId = item.id;
    sendStartedAt = Date.now();
    render();

    send(item, function (res) {
      if (sendingId !== item.id) return;   // 已被看门狗接管，别再重复结算
      sending = false;
      sendingId = null;
      applyResult(item.id, res);
      // 单飞：隔一会儿再发下一条，既避免连接堆在归档锁前，也让回执一条条刷出来
      setTimeout(pump, SEND_GAP_MS);
    });
  }

  /** 主路径报来的点赞：记下时间戳，兜底路径据此让路（见 installClickFallback）。 */
  function onLikedDetected(id) {
    lastHookLikeAt = Date.now();
    onLiked(id);
  }

  function onUnlikedDetected(id) {
    reportedLikes.delete(id);
  }

  function onLiked(id) {
    if (!/^\d+$/.test(id)) return;
    if (!configured()) {
      toast("尚未配置归档服务（点右下角徽章）");
      return;
    }
    if (reportedLikes.has(id)) return;   // 同一次点赞被重复发现，别当成新点赞
    const queue = getQueue();
    for (let i = 0; i < queue.length; i++) {
      if (queue[i].id === id) {
        reportedLikes.add(id);
        return;   // 已在队列里，别重复排
      }
    }
    if (queue.length >= MAX_QUEUE) {
      toast("✖ 待发队列已满，本条丢弃");
      return;
    }
    queue.push({ id: id, op: newOp(), tries: 0, nextAt: Date.now() });
    reportedLikes.add(id);
    setQueue(queue);
    render();
    pump();
  }

  // ---------- 点赞检测 ----------

  function opNameOf(url) {
    // /i/api/graphql/<queryId>/FavoriteTweet  —— 只取 operation 名，
    // queryId 会随 X 发版轮换，硬编码它必然失效
    const m = /\/graphql\/[^/]+\/([A-Za-z0-9_]+)/.exec(url || "");
    return m ? m[1] : "";
  }

  function tweetIdFromBody(body) {
    let raw = null;
    if (typeof body === "string") {
      raw = body;
    } else if (body && typeof body.get === "function") {
      raw = body.get("variables");     // URLSearchParams
    }
    if (!raw) return null;
    try {
      const data = JSON.parse(raw);
      const id = data && data.variables && data.variables.tweet_id;
      return typeof id === "string" && /^\d+$/.test(id) ? id : null;
    } catch (e) {
      return null;
    }
  }

  function responseIsOk(data) {
    // X 会以 200 返回业务错误，errors 非空即视为点赞没成功，不该归档
    return !(data && data.errors);
  }

  function hookFetch() {
    const original = win.fetch;
    if (typeof original !== "function") return;
    win.fetch = function (input, init) {
      let url = "";
      let body = null;
      try {
        url = typeof input === "string" ? input : (input && input.url) || "";
        if (init && init.body) body = init.body;
      } catch (e) {
        /* 拿不到就算了，还有点击降级路径兜着 */
      }
      const promise = original.apply(this, arguments);
      const op = opNameOf(url);
      if (body && (op === LIKE_OP || op === UNLIKE_OP)) {
        const id = tweetIdFromBody(body);
        if (id) {
          promise.then(function (resp) {
            if (!resp || !resp.ok) return;
            // clone 一份来读，不能消费掉页面自己要读的那个 body
            resp.clone().json().then(function (data) {
              if (!responseIsOk(data)) return;
              if (op === LIKE_OP) onLikedDetected(id);
              else onUnlikedDetected(id);
            }).catch(function () { /* 响应不是 JSON：忽略 */ });
          }).catch(function () { /* 请求本身失败：忽略 */ });
        }
      }
      return promise;
    };
  }

  function hookXhr() {
    const XHR = win.XMLHttpRequest;
    if (!XHR || !XHR.prototype) return;
    const originalOpen = XHR.prototype.open;
    const originalSend = XHR.prototype.send;

    XHR.prototype.open = function (method, url) {
      try {
        this.__tlaUrl = typeof url === "string" ? url : "";
      } catch (e) { /* 忽略 */ }
      return originalOpen.apply(this, arguments);
    };

    XHR.prototype.send = function (body) {
      try {
        const op = opNameOf(this.__tlaUrl || "");
        if (op === LIKE_OP || op === UNLIKE_OP) {
          const id = tweetIdFromBody(body);
          if (id) {
            this.addEventListener("load", function () {
              if (this.status < 200 || this.status >= 300) return;
              let data = null;
              try {
                data = JSON.parse(this.responseText);
              } catch (e) {
                data = null;
              }
              if (!responseIsOk(data)) return;
              if (op === LIKE_OP) onLikedDetected(id);
              else onUnlikedDetected(id);
            });
          }
        }
      } catch (e) {
        /* 绝不能影响页面自己的请求 */
      }
      return originalSend.apply(this, arguments);
    };
  }

  function tweetIdFromNode(node) {
    let el = node;
    while (el && el.tagName !== "ARTICLE") el = el.parentElement;
    const scope = el || node.ownerDocument;
    if (!scope || !scope.querySelector) return null;
    // 首选 <time> 外面那层链接：它就是这条 article 自己的永久链接。位置固定，
    // 不会被正文里贴的链接、或引用推文里那条 /status/ 链接带偏。
    // （转发帖这里拿到的是被转发的原帖——article 渲染的就是原帖的那套头部。）
    const time = scope.querySelector("time");
    const anchor = time && time.parentElement;
    if (anchor && anchor.href) {
      const m = /\/status\/(\d+)/.exec(anchor.href);
      if (m) return m[1];
    }
    // 退一步：扫文章里出现的 /status/ 链接
    const links = scope.querySelectorAll('a[href*="/status/"]');
    for (let i = 0; i < links.length; i++) {
      const m = /\/status\/(\d+)/.exec(links[i].getAttribute("href") || "");
      if (m) return m[1];
    }
    return null;
  }

  function installClickFallback() {
    // 降级路径：X 改了 operation 名时主路径会失效，这条还能兜住。
    // 覆盖不到键盘快捷键，但只要两条路径都不中，就是真的没覆盖到。
    //
    // 它不是「第二条发送路径」——主路径报过的点赞它必须让路，否则一次点赞会
    // 发两条请求（同一个赞两个 id，服务端还得兜底去重）。故先抓 id，等
    // FALLBACK_DELAY_MS 再看这段时间里主路径报没报过：报过就什么都不做。
    document.addEventListener("click", function (event) {
      try {
        const path = event.composedPath ? event.composedPath() : [];
        for (let i = 0; i < path.length; i++) {
          const node = path[i];
          if (!node || typeof node.getAttribute !== "function") continue;
          const testId = node.getAttribute("data-testid");
          if (testId !== "like" && testId !== "unlike") continue;
          // 按钮在「未点赞」时叫 like，点它就是点赞；unlike 是取消赞，不归档，
          // 但要把「已报过」状态清掉，这样取消后再点赞能立刻再提交。
          if (testId === "unlike") {
            const id = tweetIdFromNode(node);
            if (id) onUnlikedDetected(id);
          } else if (testId === "like") {
            const id = tweetIdFromNode(node);
            const clickedAt = Date.now();
            if (id) {
              setTimeout(function () {
                if (lastHookLikeAt >= clickedAt) return;   // 主路径已经处理过了
                onLiked(id);
              }, FALLBACK_DELAY_MS);
            }
          }
          return;
        }
      } catch (e) {
        /* 忽略 */
      }
    }, true);
  }

  // ---------- 启动 ----------

  function init() {
    try {
      hookFetch();
      hookXhr();
    } catch (e) {
      /* hook 失败时点击降级仍然可用 */
    }

    function ready() {
      installClickFallback();
      buildUI();
      render();
      applyPos();
      pump();
      setInterval(pump, TICK_MS);
      try {
        win.addEventListener("resize", function () {
          applyPos();
          if (panelOpen()) placePanel();
        });
      } catch (e) { /* 忽略 */ }
      if (!configured()) {
        try {
          GM_notification({
            title: "点赞自动归档",
            text: "还没配置归档服务：点右下角徽章，填入归档机地址与 token。",
            timeout: 8000,
          });
        } catch (e) { /* 通知不可用就算了 */ }
      }
    }

    if (document.readyState === "loading") {
      document.addEventListener("DOMContentLoaded", ready, { once: true });
    } else {
      ready();
    }
  }

  GM_registerMenuCommand("设置归档服务…", openSettings);
  GM_registerMenuCommand("重发失败项", function () {
    setQueue(getQueue().map(function (it) {
      return { id: it.id, tries: 0, nextAt: Date.now() };
    }));
    toast("已重置重试计数");
    pump();
  });

  init();
})();
