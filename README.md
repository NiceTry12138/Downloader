# Downloader

跨平台磁力 / BT / HTTP 下载器（优先 macOS，架构面向 Windows / Android / iOS 扩展），基于标准 BitTorrent 协议与现代工程实践，提供**元数据缓存加速、公共 Tracker 聚合、BEP-19 WebSeed 混合加速、视频边下边播**与**私人公网云端中转（Relay）**。

> **定位说明**：本项目专注于合规、开源可控的标准 BT/Magnet + 元数据缓存 + Tracker/WebSeed + VOD 边下边播 + 私人云端中转架构，**不包含**迅雷私有商业 P2SP（SHUB）/ DCDN 服务端协议。

## 核心架构（面向多端复用）

```text
cmd/downloader/        Go 引擎入口（内嵌 Web UI + REST API + 本地 HTTP Range 流媒体 + 可选 -token/-edge-token/-content-key/-priority-tokens/-max-upload 云端中转与控制面模式）
internal/engine/       核心下载引擎（anacrolix/torrent + 非阻塞并发元数据解析 + 120 公共/纯IP Tracker 池 + Range 拖动抢占 VOD + 原子 .part 断点续传 HTTP）
internal/accel/        自建开放控制面（OCP-01 元数据注册表 + OCP-02 内容索引与内容寻址 WebSeed + OCP-03 Ed25519 签名 Feed 与 Entitlement + OCP-04 EdgePool 边缘池）
internal/api/          JSON API、/stream/{taskId}/{fileIdx} 边下边播服务、/api/relay/* 零缓冲反向代理、/api/accel/* 控制面路由
web/static/            简洁响应式 UI（本地/云端中转一键切换 + OCP 加速配置 + 内置 HTML5 播放器 + IINA/VLC/QuickTime 外呼 + 诊断日志）
platforms/macos/       原生 macOS AppKit + WKWebView 壳（~180 行 Swift，零 Electron 体积开销）
```

### 多端扩展规划
- **macOS（已完成）**：`platforms/macos/App.swift`（WKWebView）+ `downloader-core`（darwin/arm64）
- **Linux 中转服务端（已完成）**：`downloader-core-linux-amd64` / `downloader-core-linux-arm64`（单文件部署，支持 `-token` 鉴权与 `-max-upload` 上传限速）
- **Windows（后续）**：WebView2 壳 + `downloader-core.exe`（windows/amd64）
- **Android / iOS（后续）**：`gomobile` 封装 `internal/engine` + 原生 WebView / Flutter UI 复用同一套 API 与本地流媒体接口

## 核心特性
1. **磁力元数据缓存加速**：本地 `.torrent` 持久化缓存 + 公开元数据镜像**并发竞速查询**（命中缓存时秒出文件列表，未命中自动回退 DHT/`ut_metadata` 并在解析后落盘缓存）。
2. **Tracker 自动增强**：内置精选域名 + 纯 IP（IPv4/IPv6）公共 Tracker 池并异步刷新（上限 120 个），自动注入到磁力与种子任务。
3. **边下边播（VOD）**：首次起播抢占片头 4 MB 与片尾 8 MB（加速 MP4 `moov` 与 MKV `Cues` 索引到达），拖动进度条时按 `Range` 偏移将目标后 12 MB 提升至 `PiecePriorityNow`，支持内置播放及一键调用 IINA / VLC / QuickTime。
4. **WebSeed 与 HTTP 断点续传**：支持新建或运行期动态注入 BEP-19 WebSeed；HTTP 直连支持重启恢复、分段状态持久化断点续传，并严格校验 `HTTP 206`（若服务端忽略 `Range` 返回 `200` 自动安全回退单流，避免文件错位损坏）。
5. **私人云端中转（Relay）与自建开放控制面（OCP，默认关闭）**：在无公网 IP / 无 IPv6 的内网环境下，可部署单文件 Linux 服务端到自己的公网 VPS，Mac 端一键切换「☁️ 云端中转」；开启 OCP 后可联动自建元数据注册表、SHA-256 内容索引 + 短期签名内容寻址 WebSeed（死种复活）、Ed25519 签名资源 Feed（防重放与权益分级）及多节点 EdgePool 健康探测与故障切换。

## 构建与发布
本项目通过 GitHub Actions（`.github/workflows/build-macos.yml`）在每次推送到 `main` 分支时自动交叉编译 macOS `Downloader.app`（使用 `rcodesign` 签名）及 Linux `amd64/arm64` 中转服务端二进制并发布到 GitHub Releases。
