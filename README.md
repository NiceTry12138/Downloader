# Downloader

跨平台磁力 / BT / HTTP 下载器（优先 macOS，架构面向 Windows / Android / iOS 扩展），支持**云端元数据缓存加速、公共 Tracker 聚合、BEP-19 WebSeed 混合加速、视频边下边播**。

## 核心架构（面向多端复用）

```text
cmd/downloader/        Go 引擎入口（内嵌 Web UI + REST API + 本地 HTTP Range 流媒体服务）
internal/engine/       核心下载引擎（anacrolix/torrent + 元数据缓存 + Tracker 池 + 首尾分片抢占 VOD + 多线程 HTTP）
internal/api/          JSON API 与 /stream/{taskId}/{fileIdx} 边下边播服务
web/static/            简洁响应式 UI（内置 HTML5 播放器 + IINA/VLC/QuickTime 外呼）
platforms/macos/       原生 macOS AppKit + WKWebView 壳（~180 行 Swift，零 Electron 体积开销）
```

### 多端扩展规划
- **macOS（已完成）**：`platforms/macos/App.swift`（WKWebView）+ `downloader-core`（darwin/arm64）
- **Windows（后续）**：WebView2 壳 + `downloader-core.exe`（windows/amd64）
- **Android / iOS（后续）**：`gomobile` 封装 `internal/engine` + 原生 WebView / Flutter UI 复用同一套 API 与本地流媒体接口

## 核心优化特性
1. **磁力元数据秒开**：本地 `.torrent` 持久化缓存 + 公开元数据镜像缓存并行查询，未命中无缝回退 DHT/`ut_metadata` 并在解析后自动落盘缓存。
2. **Tracker 自动增强**：内置精选公共 Tracker 池并异步刷新，自动注入到磁力与种子任务。
3. **边下边播（VOD）**：自动抢占视频文件头部 2% 与尾部 1% 分片（加速 MP4 `moov` 与 MKV `Cues` 索引到达），配合 `SetResponsive()` + 动态预读缓冲与 HTTP `206 Partial Content` Range 流式响应，支持内置播放及一键调用 IINA / VLC / QuickTime。
4. **WebSeed 混合加速**：支持新建任务或运行期动态注入 HTTP/HTTPS 镜像源（BEP-19），与公网 BT Peer 并发拉取。

## 构建与发布
本项目通过 GitHub Actions（`.github/workflows/build-macos.yml`）在每次推送到 `main` 分支时自动在 `macos-14` 上编译、签名、打包 `Downloader-macOS-arm64.zip` 并发布到 GitHub Releases。
