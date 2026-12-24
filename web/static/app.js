const state = {
  mode: "local", // "local" | "relay"
  relayError: "",
  tasks: [],
  stats: {},
  filter: "all",
  search: "",
  expanded: new Set(),
  currentStream: null, // { taskId, fileIdx, url, name }
};

function apiPrefix() {
  return state.mode === "relay" ? "/api/relay" : "";
}

function fmtBytes(n) {
  if (!n || n <= 0) return "0 B";
  const units = ["B", "KB", "MB", "GB", "TB"];
  let idx = 0;
  let v = n;
  while (v >= 1024 && idx < units.length - 1) {
    v /= 1024;
    idx++;
  }
  return `${v.toFixed(v >= 100 || idx === 0 ? 0 : 1)} ${units[idx]}`;
}

function fmtSpeed(n) {
  return `${fmtBytes(n)}/s`;
}

function fmtETA(sec) {
  if (!sec || sec <= 0 || !isFinite(sec)) return "--";
  if (sec < 60) return `${sec}秒`;
  const m = Math.floor(sec / 60);
  const s = sec % 60;
  if (m < 60) return `${m}分${s}秒`;
  const h = Math.floor(m / 60);
  return `${h}时${m % 60}分`;
}

function escapeHTML(str) {
  return String(str || "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");
}

function statusLabel(st) {
  switch (st) {
    case "resolving": return { text: "解析元数据中", cls: "badge-warn" };
    case "downloading": return { text: "下载中", cls: "badge-kind" };
    case "completed": return { text: "已完成", cls: "badge-ok" };
    case "paused": return { text: "已暂停", cls: "" };
    case "missing": return { text: "文件缺失", cls: "badge-err" };
    case "error": return { text: "出错", cls: "badge-err" };
    default: return { text: st || "未知", cls: "" };
  }
}

function metaLabel(src) {
  switch (src) {
    case "local-cache": return "本地缓存秒开";
    case "public-cache":
    case "public-mirror": return "云端镜像秒开";
    case "registry": return "控制面缓存秒开";
    case "dht-peer": return "DHT/Peer 解析";
    case "torrent-file": return "种子文件";
    case "http-direct": return "多线程直连";
    default: return src || "";
  }
}

async function apiFetch(path, opts = {}) {
  const res = await fetch(path, opts);
  const data = await res.json().catch(() => ({}));
  if (!res.ok) {
    throw new Error(data.error || `HTTP ${res.status}`);
  }
  return data;
}

async function poll() {
  try {
    const data = await apiFetch(`${apiPrefix()}/api/tasks`);
    state.relayError = "";
    state.tasks = data.tasks || [];
    state.stats = data.stats || {};
    render();
    updatePlayerMeta();
  } catch (e) {
    if (state.mode === "relay") {
      state.relayError = e.message || "无法连接云端中转服务器";
      state.tasks = [];
      state.stats = {};
      render();
    }
  }
}

function getFilteredTasks() {
  return state.tasks.filter((t) => {
    if (state.filter === "active" && t.status !== "downloading" && t.status !== "resolving") return false;
    if (state.filter === "completed" && t.status !== "completed") return false;
    if (state.filter === "paused" && t.status !== "paused") return false;
    if (state.search && !t.name.toLowerCase().includes(state.search.toLowerCase())) return false;
    return true;
  });
}

function render() {
  // Update sidebar stats
  document.getElementById("global-down").textContent = fmtSpeed(state.stats.downloadSpeed || 0);
  document.getElementById("global-up").textContent = fmtSpeed(state.stats.uploadSpeed || 0);
  document.getElementById("global-trackers").textContent = `${state.stats.trackerCount || 0} 个`;
  document.getElementById("global-dht").textContent = `${state.stats.dhtNodes || 0} 个`;
  const portTxt = state.stats.listenPort ? `:${state.stats.listenPort}` : "--";
  const v6Txt = state.stats.hasIPv6 ? "IPv6✓" : "仅IPv4";
  document.getElementById("global-net").textContent = `${portTxt} · ${v6Txt}`;

  document.getElementById("count-all").textContent = state.tasks.length;
  document.getElementById("count-active").textContent = state.tasks.filter(
    (t) => t.status === "downloading" || t.status === "resolving"
  ).length;
  document.getElementById("count-completed").textContent = state.tasks.filter(
    (t) => t.status === "completed"
  ).length;
  document.getElementById("count-paused").textContent = state.tasks.filter(
    (t) => t.status === "paused"
  ).length;

  const list = getFilteredTasks();
  const container = document.getElementById("task-list");

  if (state.mode === "relay" && state.relayError) {
    container.innerHTML = `
      <div class="empty-state">
        <div class="empty-icon">☁️</div>
        <div class="empty-title">云端中转未连接</div>
        <div class="empty-desc">${escapeHTML(state.relayError)}<br/><br/>请点击左下角「⚙️ 网络 / 中转设置」填写你的公网服务器地址与密钥。</div>
      </div>`;
    return;
  }

  if (list.length === 0) {
    container.innerHTML = `
      <div class="empty-state">
        <div class="empty-icon">${state.mode === "relay" ? "☁️" : "🧲"}</div>
        <div class="empty-title">${state.mode === "relay" ? "云端中转暂无任务" : "暂无匹配任务"}</div>
        <div class="empty-desc">点击左上角「新建下载」添加磁力链接、.torrent 种子或 HTTP 链接，支持视频边下边播。</div>
      </div>`;
    return;
  }

  container.innerHTML = list.map((t) => renderTaskCard(t)).join("");
}

function renderTaskCard(t) {
  const st = statusLabel(t.status);
  const pct = Math.min(100, Math.max(0, t.progress || 0));
  const files = t.files || [];
  const playableFile = files.find((f) => f.playable);
  const isExpanded = state.expanded.has(t.id);

  let filesHTML = "";
  if (isExpanded && files.length > 0) {
    filesHTML = `
      <div class="file-panel">
        ${files
          .map(
            (f) => `
          <div class="file-row">
            <div class="file-left">
              ${
                t.kind !== "http"
                  ? `<input type="checkbox" ${f.selected ? "checked" : ""} onchange="toggleFile('${t.id}', ${f.index}, this.checked)" />`
                  : ""
              }
              <span class="file-path" title="${escapeHTML(f.path)}">${escapeHTML(f.path)}</span>
            </div>
            <div class="file-right">
              <span>${fmtBytes(f.completedBytes)} / ${fmtBytes(f.length)} (${(f.progress || 0).toFixed(1)}%)</span>
              ${
                f.playable
                  ? `<button class="btn-stream small" onclick="openPlayer('${t.id}', ${f.index}, '${escapeHTML(f.path).replace(/'/g, "\\'")}')">▶ 边下边播</button>`
                  : ""
              }
              ${
                state.mode === "relay"
                  ? `<button class="btn-ghost small" onclick="pullFromRelay('${t.id}', ${f.index})">⬇ 拉回本机</button>`
                  : ""
              }
            </div>
          </div>`
          )
          .join("")}
      </div>`;
  }

  return `
    <div class="task-card">
      <div class="task-head">
        <div class="task-title-block">
          <div class="task-name">${escapeHTML(t.name)}</div>
          <div class="task-badges">
            <span class="badge badge-kind">${escapeHTML((t.kind || "").toUpperCase())}</span>
            <span class="badge ${st.cls}">${st.text}</span>
            ${t.metadataSource ? `<span class="badge">${metaLabel(t.metadataSource)}</span>` : ""}
            ${(t.webSeeds || []).length > 0 ? `<span class="badge badge-ok">WebSeed ×${t.webSeeds.length}</span>` : ""}
            ${t.status === "resolving" && (Date.now() / 1000 - (t.createdAt || 0) > 90) && (t.totalPeers || 0) <= 1 ? `<span class="badge badge-err">公网无源/疑似死种，建议换源或导入 .torrent</span>` : ""}
          </div>
        </div>
        <div class="task-actions">
          ${
            playableFile
              ? `<button class="btn-stream" onclick="openPlayer('${t.id}', ${playableFile.index}, '${escapeHTML(playableFile.path).replace(/'/g, "\\'")}')">▶ 边下边播</button>`
              : ""
          }
          ${
            t.status === "paused"
              ? `<button class="btn-ghost" onclick="resumeTask('${t.id}')">继续</button>`
              : t.status !== "completed"
              ? `<button class="btn-ghost" onclick="pauseTask('${t.id}')">暂停</button>`
              : ""
          }
          ${
            t.kind !== "http"
              ? `<button class="btn-ghost" onclick="reannounceTask('${t.id}')" title="刷新 Tracker 与节点发现">刷新节点</button>
                 <button class="btn-ghost" onclick="openWebSeedModal('${t.id}')">加速源</button>`
              : ""
          }
          ${
            files.length > 0
              ? `<button class="btn-ghost" onclick="toggleExpand('${t.id}')">${isExpanded ? "收起文件" : `文件 (${files.length})`}</button>`
              : ""
          }
          <button class="btn-ghost" onclick="openFolder('${escapeHTML(t.savePath).replace(/'/g, "\\'")}')">📂</button>
          <button class="btn-ghost btn-danger" onclick="removeTask('${t.id}')">删除</button>
        </div>
      </div>

      <div class="progress-wrap">
        <div class="progress-bar">
          <div class="progress-fill ${t.status === "completed" ? "done" : ""}" style="width:${pct.toFixed(2)}%"></div>
        </div>
        <div class="progress-pct">${pct.toFixed(1)}%</div>
      </div>

      <div class="task-metrics">
        <span>大小 <strong>${fmtBytes(t.completedBytes)} / ${fmtBytes(t.totalBytes)}</strong></span>
        <span>下载 <strong>${fmtSpeed(t.downloadSpeed)}</strong></span>
        ${t.kind !== "http" ? `<span>上传 <strong>${fmtSpeed(t.uploadSpeed)}</strong></span>` : ""}
        <span>剩余 <strong>${fmtETA(t.etaSeconds)}</strong></span>
        ${
          t.kind !== "http"
            ? `<span>节点 <strong>${t.activePeers || 0}</strong> (做种 ${t.connectedSeeders || 0})</span>
               <span>Tracker <strong>${t.trackerCount || 0}</strong></span>`
            : `<span>连接 <strong>${t.activePeers || 0}</strong></span>`
        }
        ${t.error ? `<span style="color:var(--red)">错误：${escapeHTML(t.error)}</span>` : ""}
      </div>

      ${filesHTML}
    </div>`;
}

window.toggleExpand = function (id) {
  if (state.expanded.has(id)) state.expanded.delete(id);
  else state.expanded.add(id);
  render();
};

window.pauseTask = async function (id) {
  await apiFetch(`${apiPrefix()}/api/tasks/${id}/pause`, { method: "POST" });
  poll();
};

window.resumeTask = async function (id) {
  await apiFetch(`${apiPrefix()}/api/tasks/${id}/resume`, { method: "POST" });
  poll();
};

window.reannounceTask = async function (id) {
  await apiFetch(`${apiPrefix()}/api/tasks/${id}/reannounce`, { method: "POST" });
  poll();
};

window.pullFromRelay = async function (taskId, fileIdx) {
  try {
    await apiFetch("/api/pull-from-relay", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ taskId, fileIdx }),
    });
    alert("已加入「💻 本地引擎」高速拉回队列！切换到本地引擎可查看拉回进度。");
  } catch (e) {
    alert(`拉回失败：${e.message}`);
  }
};

window.removeTask = async function (id) {
  const deleteFiles = confirm("是否同时删除已下载的本地文件？\n点「确定」删除文件，点「取消」仅移除任务记录。");
  await apiFetch(`${apiPrefix()}/api/tasks/${id}?deleteFiles=${deleteFiles}`, { method: "DELETE" });
  poll();
};

window.toggleFile = async function (taskId, index, selected) {
  await apiFetch(`${apiPrefix()}/api/tasks/${taskId}/file`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ index, selected }),
  });
  poll();
};

window.openFolder = async function (path) {
  await apiFetch("/api/open-folder", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ path: path || "" }),
  });
};

window.openWebSeedModal = function (taskId) {
  document.getElementById("webseed-task-id").value = taskId;
  document.getElementById("webseed-urls").value = "";
  document.getElementById("webseed-error").classList.add("hidden");
  document.getElementById("modal-webseed").classList.remove("hidden");
};

window.openPlayer = function (taskId, fileIdx, fileName) {
  const streamUrl = `${window.location.origin}${apiPrefix()}/stream/${taskId}/${fileIdx}`;
  state.currentStream = { taskId, fileIdx, url: streamUrl, name: fileName };

  document.getElementById("player-title").textContent = fileName;
  const video = document.getElementById("vod-video");
  video.src = streamUrl;
  video.load();
  video.play().catch(() => {});

  document.getElementById("modal-player").classList.remove("hidden");
  updatePlayerMeta();
};

function updatePlayerMeta() {
  if (!state.currentStream) return;
  const t = state.tasks.find((x) => x.id === state.currentStream.taskId);
  if (!t) return;
  const f = (t.files || []).find((x) => x.index === state.currentStream.fileIdx);
  const pct = f ? (f.progress || 0).toFixed(1) : (t.progress || 0).toFixed(1);
  document.getElementById("player-meta").textContent =
    `缓冲进度 ${pct}% · ↓ ${fmtSpeed(t.downloadSpeed)} · 节点 ${t.activePeers || 0}（若 MKV 无声或黑屏，可点右侧用 IINA / VLC 播放）`;
}

function closeModal(id) {
  document.getElementById(id).classList.add("hidden");
  if (id === "modal-player") {
    const video = document.getElementById("vod-video");
    video.pause();
    video.removeAttribute("src");
    video.load();
    state.currentStream = null;
  }
}

// Event Listeners
document.getElementById("btn-new-task").addEventListener("click", () => {
  document.getElementById("input-uri").value = "";
  document.getElementById("input-torrent-file").value = "";
  document.getElementById("input-webseeds").value = "";
  document.getElementById("new-task-error").classList.add("hidden");
  document.getElementById("modal-new").classList.remove("hidden");
  document.getElementById("input-uri").focus();
});

document.getElementById("btn-open-dir").addEventListener("click", () => openFolder(""));

document.getElementById("btn-settings").addEventListener("click", async () => {
  document.getElementById("settings-error").classList.add("hidden");
  try {
    const s = await apiFetch("/api/settings");
    document.getElementById("input-proxy-url").value = s.proxyUrl || "";
    document.getElementById("input-download-dir").value = s.downloadDir || "";
    document.getElementById("input-listen-port").value = s.listenPort || 51413;
    document.getElementById("input-relay-url").value = s.relayUrl || "";
    document.getElementById("input-relay-token").value = s.relayToken || "";
    document.getElementById("input-accel-enabled").checked = !!s.accelEnabled;
    document.getElementById("input-accel-url").value = s.accelUrl || "";
    document.getElementById("input-accel-token").value = s.accelToken || "";
    document.getElementById("input-accel-feed-pubkey").value = s.accelFeedPubKey || "";
    document.getElementById("input-accel-pub-meta").checked = !!s.accelPublishMetadata;
    document.getElementById("input-accel-pub-content").checked = !!s.accelPublishContent;
    document.getElementById("input-accel-feed").checked = !!s.accelFeedEnabled;
  } catch (e) {}
  document.getElementById("modal-settings").classList.remove("hidden");
});

document.getElementById("btn-save-settings").addEventListener("click", async () => {
  const proxyUrl = document.getElementById("input-proxy-url").value.trim();
  const downloadDir = document.getElementById("input-download-dir").value.trim();
  const listenPort = parseInt(document.getElementById("input-listen-port").value.trim() || "51413", 10);
  const relayUrl = document.getElementById("input-relay-url").value.trim();
  const relayToken = document.getElementById("input-relay-token").value.trim();
  const accelEnabled = document.getElementById("input-accel-enabled").checked;
  const accelUrl = document.getElementById("input-accel-url").value.trim();
  const accelToken = document.getElementById("input-accel-token").value.trim();
  const accelFeedPubKey = document.getElementById("input-accel-feed-pubkey").value.trim();
  const accelPublishMetadata = document.getElementById("input-accel-pub-meta").checked;
  const accelPublishContent = document.getElementById("input-accel-pub-content").checked;
  const accelFeedEnabled = document.getElementById("input-accel-feed").checked;
  const errEl = document.getElementById("settings-error");
  errEl.classList.add("hidden");
  try {
    const res = await apiFetch("/api/settings", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        proxyUrl,
        downloadDir,
        listenPort: isNaN(listenPort) ? 51413 : listenPort,
        relayUrl,
        relayToken,
        accelEnabled,
        accelUrl,
        accelToken,
        accelFeedPubKey,
        accelPublishMetadata,
        accelPublishContent,
        accelFeedEnabled,
      }),
    });
    closeModal("modal-settings");
    poll();
    if (res && res.requiresRestart) {
      const fields = (res.restartFields || []).join("、");
      alert(`设置已保存。以下修改将在重启应用后生效：${fields || "端口/目录"}`);
    }
  } catch (err) {
    errEl.textContent = err.message;
    errEl.classList.remove("hidden");
  }
});

function setMode(mode) {
  state.mode = mode;
  state.relayError = "";
  state.tasks = [];
  document.getElementById("mode-local").classList.toggle("active", mode === "local");
  document.getElementById("mode-relay").classList.toggle("active", mode === "relay");
  poll();
}

document.getElementById("mode-local").addEventListener("click", () => setMode("local"));
document.getElementById("mode-relay").addEventListener("click", () => setMode("relay"));

async function loadDebugLog() {
  const pre = document.getElementById("debug-output");
  pre.textContent = "正在采集 Tracker / DHT / Peer 状态...";
  try {
    const res = await fetch(`${apiPrefix()}/api/debug`);
    pre.textContent = await res.text();
  } catch (e) {
    pre.textContent = `获取诊断日志失败: ${e.message}`;
  }
}

document.getElementById("btn-debug").addEventListener("click", () => {
  document.getElementById("modal-debug").classList.remove("hidden");
  loadDebugLog();
});

document.getElementById("btn-refresh-debug").addEventListener("click", loadDebugLog);

document.getElementById("btn-copy-debug").addEventListener("click", () => {
  const txt = document.getElementById("debug-output").textContent;
  navigator.clipboard?.writeText(txt).catch(() => {});
  const btn = document.getElementById("btn-copy-debug");
  btn.textContent = "已复制";
  setTimeout(() => (btn.textContent = "复制日志"), 1500);
});

document.getElementById("btn-submit-task").addEventListener("click", async () => {
  const uri = document.getElementById("input-uri").value.trim();
  const fileInput = document.getElementById("input-torrent-file");
  const webSeedsRaw = document.getElementById("input-webseeds").value.trim();
  const webSeeds = webSeedsRaw ? webSeedsRaw.split(/\r?\n/).map((s) => s.trim()).filter(Boolean) : [];
  const errEl = document.getElementById("new-task-error");
  errEl.classList.add("hidden");

  try {
    if (fileInput.files && fileInput.files.length > 0) {
      const fd = new FormData();
      fd.append("file", fileInput.files[0]);
      if (webSeeds.length > 0) fd.append("webSeeds", webSeeds.join("\n"));
      await apiFetch(`${apiPrefix()}/api/tasks/torrent`, { method: "POST", body: fd });
    } else if (uri) {
      await apiFetch(`${apiPrefix()}/api/tasks`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ uri, webSeeds }),
      });
    } else {
      throw new Error("请输入磁力/HTTP 链接，或选择一个 .torrent 种子文件");
    }
    closeModal("modal-new");
    poll();
  } catch (err) {
    errEl.textContent = err.message;
    errEl.classList.remove("hidden");
  }
});

document.getElementById("btn-submit-webseed").addEventListener("click", async () => {
  const taskId = document.getElementById("webseed-task-id").value;
  const urls = document.getElementById("webseed-urls").value
    .split(/\r?\n/)
    .map((s) => s.trim())
    .filter(Boolean);
  const errEl = document.getElementById("webseed-error");
  errEl.classList.add("hidden");
  try {
    await apiFetch(`${apiPrefix()}/api/tasks/${taskId}/webseeds`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ urls }),
    });
    closeModal("modal-webseed");
    poll();
  } catch (err) {
    errEl.textContent = err.message;
    errEl.classList.remove("hidden");
  }
});

document.getElementById("btn-copy-stream").addEventListener("click", () => {
  if (!state.currentStream) return;
  navigator.clipboard?.writeText(state.currentStream.url).catch(() => {});
  const btn = document.getElementById("btn-copy-stream");
  btn.textContent = "已复制";
  setTimeout(() => (btn.textContent = "复制流地址"), 1500);
});

async function launchExternal(player) {
  if (!state.currentStream) return;
  try {
    await apiFetch("/api/open-player", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ streamUrl: state.currentStream.url, player }),
    });
  } catch (e) {
    alert(`启动播放器失败：${e.message}\n可点击「复制流地址」后手动打开。`);
  }
}

document.getElementById("btn-play-iina").addEventListener("click", () => launchExternal("iina"));
document.getElementById("btn-play-vlc").addEventListener("click", () => launchExternal("vlc"));
document.getElementById("btn-play-qt").addEventListener("click", () => launchExternal("quicktime"));

document.querySelectorAll("[data-close]").forEach((btn) => {
  btn.addEventListener("click", () => closeModal(btn.getAttribute("data-close")));
});

document.querySelectorAll(".nav-item").forEach((btn) => {
  btn.addEventListener("click", () => {
    document.querySelectorAll(".nav-item").forEach((b) => b.classList.remove("active"));
    btn.classList.add("active");
    state.filter = btn.getAttribute("data-filter");
    document.getElementById("view-title").textContent = btn.querySelector("span").textContent;
    render();
  });
});

document.getElementById("search-input").addEventListener("input", (e) => {
  state.search = e.target.value;
  render();
});

// Initial poll + 1s live refresh
poll();
setInterval(poll, 1000);
