<p align="center">
  <img src="https://img.shields.io/badge/Python-3.8+-blue.svg" alt="Python 3.8+">
  <img src="https://img.shields.io/badge/License-MIT-green.svg" alt="MIT License">
  <img src="https://img.shields.io/badge/Zero_Dependencies-✓-success.svg" alt="Zero Dependencies">
  <img src="https://img.shields.io/badge/Cross_Platform-✓-blue.svg" alt="Cross Platform">
  <img src="https://img.shields.io/badge/Tests-23_Passing-brightgreen.svg" alt="Tests">
</p>

<h1 align="center">📨 SQLiteMsg-CLI</h1>

<p align="center">
  <strong>Lightweight Terminal SQLite Message Queue & Pub/Sub Engine</strong><br>
  轻量级終端SQLite消息隊列與發布訂閱引擎
</p>

<p align="center">
  <a href="#-簡體中文">简体中文</a> •
  <a href="#-繁體中文">繁體中文</a> •
  <a href="#-english">English</a>
</p>

---

<a id="-简体中文"></a>

## 🎉 项目介绍

**SQLiteMsg-CLI** 是一个零依赖、纯 Python 实现的轻量级终端消息队列与发布订阅引擎，基于 SQLite 构建。它为 SQLite-first 架构提供了完整的消息中间件能力，让你的单服务器应用无需引入 Redis、RabbitMQ 等外部消息中间件，即可拥有完整的消息队列功能。

### 💡 灵感来源

在 2026 年 SQLite-first 架构趋势下，越来越多项目选择 SQLite 作为唯一的数据存储方案。然而，当这些项目需要消息队列、发布订阅、定时任务等中间件能力时，不得不引入 Redis 等额外依赖，增加了系统复杂度和运维成本。SQLiteMsg-CLI 正是为了填补这一空白而生。

### 🌟 自研差异化亮点

- **🫧 零依赖**：纯 Python 标准库实现，无需安装任何第三方包
- **📊 TUI 仪表盘**：内置实时交互式终端监控面板
- **⏰ 定时调度**：内置 Cron 风格的定时任务调度器
- **📡 智能路由**：支持通配符模式的 Pub/Sub 主题路由
- **🔄 自动重试**：指数退避的自动重试机制 + 死信队列
- **📦 多格式导出**：支持 JSON/CSV/Markdown/TXT 多种数据导出格式

---

## ✨ 核心特性

| 特性 | 描述 |
|------|------|
| 🚀 **优先级队列** | 支持 1-10 级优先级，高优先级消息优先消费 |
| ⏳ **延迟消息** | 支持延迟投递，消息在指定时间后才可被消费 |
| 📡 **发布订阅** | 通配符主题路由，支持 `events.*`、`*.critical` 等模式 |
| ⏰ **定时任务** | 内置调度器，支持 `*/5s`、`*/1m`、`*/1h`、`*/1d` 表达式 |
| 🔄 **自动重试** | 指数退避重试 + 死信队列，确保消息不丢失 |
| 📊 **TUI 仪表盘** | 实时监控队列状态、消息吞吐量、主题热度 |
| 🔍 **消息搜索** | 按队列、状态、主题多维度搜索历史消息 |
| 📦 **数据导出** | JSON / CSV / Markdown / TXT 多格式导出 |
| 🔗 **关联追踪** | Correlation ID + Group ID 消息关联追踪 |
| 🏷️ **消息过期** | 支持消息 TTL，自动清理过期消息 |
| 🛡️ **线程安全** | 线程级连接管理，支持多线程并发访问 |
| 📡 **跨进程通知** | 基于 SQLite WAL 机制的跨进程消息通知 |

---

## 🚀 快速开始

### 环境要求

- **Python** 3.8 或更高版本
- 无需安装任何第三方依赖

### 安装

```bash
# 克隆仓库
git clone https://github.com/gitstq/SQLiteMsg-CLI.git
cd SQLiteMsg-CLI

# 直接运行（零依赖）
python3 sqlitemsg.py --help
```

### 基本使用

```bash
# 创建队列
python3 sqlitemsg.py queue create orders

# 发布消息
python3 sqlitemsg.py pub orders -p '{"order_id": 1001, "item": "Widget"}' -t "orders.created" --priority 2

# 消费消息
python3 sqlitemsg.py consume orders --batch 5

# 确认消息
python3 sqlitemsg.py ack <message_id>

# 查看统计
python3 sqlitemsg.py stats

# 启动仪表盘
python3 sqlitemsg.py dashboard
```

---

## 📖 详细使用指南

### 队列管理

```bash
# 创建队列（自定义最大重试次数）
python3 sqlitemsg.py queue create myqueue --retries 5

# 列出所有队列
python3 sqlitemsg.py queue list

# 查看队列详情
python3 sqlitemsg.py queue stats myqueue

# 清空队列消息
python3 sqlitemsg.py queue purge myqueue

# 删除队列（强制删除含待处理消息的队列）
python3 sqlitemsg.py queue delete myqueue --force
```

### 消息发布

```bash
# 发布 JSON 消息
python3 sqlitemsg.py pub myqueue -p '{"task": "process_data", "args": [1, 2, 3]}'

# 发布带主题和优先级的消息
python3 sqlitemsg.py pub myqueue -p '{"alert": "high_cpu"}' -t "monitoring.cpu" --priority 1

# 发布延迟消息（30秒后可用）
python3 sqlitemsg.py pub myqueue -p '{"reminder": "check_logs"}' --delay 30

# 发布定时消息（指定 Unix 时间戳）
python3 sqlitemsg.py pub myqueue -p '{"report": "daily"}' --scheduled 1717200000

# 发布带自定义 Header 的消息
python3 sqlitemsg.py pub myqueue -p '{"data": "value"}' --header "x-trace-id=abc123" --header "x-source=api"

# 发布带关联 ID 的消息
python3 sqlitemsg.py pub myqueue -p '{"step": "2of3"}' --correlation "workflow-001" --group "pipeline-a"
```

### 消息消费

```bash
# 消费单条消息
python3 sqlitemsg.py consume myqueue

# 批量消费
python3 sqlitemsg.py consume myqueue --batch 10

# JSON 格式输出
python3 sqlitemsg.py consume myqueue --batch 5 --output json

# 持续监听模式（自动确认）
python3 sqlitemsg.py consume myqueue --watch

# 按组消费
python3 sqlitemsg.py consume myqueue --group "pipeline-a"
```

### 消息确认与重试

```bash
# 确认消息处理完成
python3 sqlitemsg.py ack <message_id>

# 拒绝消息（触发重试）
python3 sqlitemsg.py nack <message_id> --error "Processing failed: timeout"

# 重新入队
python3 sqlitemsg.py requeue <message_id> --delay 5
```

### 发布订阅

```bash
# 订阅主题
python3 sqlitemsg.py sub alert-service "alerts.*" notification-queue

# 订阅所有主题
python3 sqlitemsg.py sub logger "*" log-queue

# 列出订阅
python3 sqlitemsg.py subs --topic "alerts"

# 取消订阅
python3 sqlitemsg.py unsub alert-service "alerts.*"

# 广播消息到所有匹配的订阅者
python3 sqlitemsg.py broadcast "alerts.critical" -p '{"level": "critical", "msg": "Disk full"}'
```

### 定时任务

```bash
# 创建定时任务（每5秒执行一次）
python3 sqlitemsg.py schedule health-check tasks -p '{"type": "health"}' --cron "*/5s"

# 创建每日任务
python3 sqlitemsg.py schedule daily-report tasks -p '{"type": "report"}' --cron "*/1d"

# 列出定时任务
python3 sqlitemsg.py schedules

# 删除定时任务
python3 sqlitemsg.py unschedule daily-report
```

### 死信队列管理

```bash
# 列出死信消息
python3 sqlitemsg.py dead list

# 重试死信消息
python3 sqlitemsg.py dead retry <dead_letter_id> --queue myqueue
```

### 数据导出

```bash
# 导出为 JSON
python3 sqlitemsg.py export -f json -o messages.json --queue myqueue

# 导出为 CSV
python3 sqlitemsg.py export -f csv -o messages.csv --type queues

# 导出为 Markdown 报告
python3 sqlitemsg.py export -f markdown -o report.md --type messages
```

### 仪表盘

```bash
# 启动交互式 TUI 仪表盘（默认1秒刷新）
python3 sqlitemsg.py dashboard

# 自定义刷新间隔
python3 sqlitemsg.py dashboard --refresh 2
```

### 其他命令

```bash
# 查看数据库信息
python3 sqlitemsg.py info

# 查看消息详情
python3 sqlitemsg.py get <message_id>

# 搜索消息
python3 sqlitemsg.py search myqueue --status completed --topic "orders.*" --limit 20

# 使用自定义数据库路径
python3 sqlitemsg.py -d /path/to/custom.db stats

# 静默模式
python3 sqlitemsg.py -q pub myqueue -p '{"data": "value"}'
```

---

## 💡 设计思路与迭代规划

### 设计理念

SQLiteMsg-CLI 遵循 **"SQLite-first 中间件"** 理念：

1. **零外部依赖**：仅使用 Python 标准库 + SQLite，无需 Redis、RabbitMQ 等外部服务
2. **事务一致性**：业务数据写入和消息入队可在同一 SQLite 事务中原子提交
3. **渐进增强**：从简单的队列开始，按需启用 Pub/Sub、定时任务等高级功能
4. **可观测性**：内置 TUI 仪表盘，实时监控系统状态

### 技术选型

| 组件 | 选择 | 原因 |
|------|------|------|
| 存储引擎 | SQLite | 零配置、嵌入式、ACID 事务、WAL 模式 |
| 语言 | Python | 标准库丰富、开发效率高、跨平台 |
| 并发模型 | 线程级连接 | SQLite 单写多读，线程隔离避免锁竞争 |
| 通知机制 | WAL + 轮询 | 跨进程兼容，无需额外守护进程 |

### 后续迭代规划

- [ ] 🌐 **Web 管理界面**：基于内置 HTTP 服务器的 Web Dashboard
- [ ] 🔌 **插件系统**：支持自定义消息处理器和中间件
- [ ] 📊 **指标导出**：Prometheus 格式的指标导出
- [ ] 🔄 **集群同步**：基于 SQLite WAL 的多实例同步
- [ ] 🐳 **Docker 镜像**：预构建的 Docker 部署方案
- [ ] 📡 **gRPC 接口**：提供 gRPC 协议的访问接口

---

## 📦 打包与部署指南

### 作为库使用

```python
from src.core.engine import MessageEngine

# 初始化引擎
engine = MessageEngine(db_path="myapp.db")

# 创建队列
engine.create_queue("tasks", max_retries=5)

# 发布消息
msg_id = engine.publish("tasks", {"action": "process", "data": [1, 2, 3]})

# 消费消息
messages = engine.consume("tasks", batch_size=10)
for msg in messages:
    # 处理消息...
    engine.ack(msg['id'])

# 关闭连接
engine.close()
```

### 环境兼容性

| 环境 | 支持状态 |
|------|---------|
| Linux (x86_64/ARM64) | ✅ 完全支持 |
| macOS (Intel/Apple Silicon) | ✅ 完全支持 |
| Windows (x86_64) | ✅ 完全支持 |
| Python 3.8+ | ✅ 完全支持 |

---

## 🤝 贡献指南

欢迎贡献代码！请遵循以下规范：

1. **Fork** 本仓库
2. 创建特性分支：`git checkout -b feature/amazing-feature`
3. 提交更改：`git commit -m 'feat: add amazing feature'`
4. 推送分支：`git push origin feature/amazing-feature`
5. 提交 **Pull Request**

### 提交规范

遵循 Angular 提交规范：
- `feat:` 新增功能
- `fix:` 修复问题
- `docs:` 文档更新
- `refactor:` 代码重构
- `test:` 测试相关
- `chore:` 构建/工具相关

---

## 📄 开源协议

本项目基于 [MIT License](LICENSE) 开源。

---

<a id="-繁體中文"></a>

## 🎉 專案介紹

**SQLiteMsg-CLI** 是一個零依賴、純 Python 實現的輕量級終端消息佇列與發布訂閱引擎，基於 SQLite 構建。它為 SQLite-first 架構提供了完整的消息中介軟體能力，讓你的單伺服器應用無需引入 Redis、RabbitMQ 等外部消息中介軟體，即可擁有完整的消息佇列功能。

### 💡 靈感來源

在 2026 年 SQLite-first 架構趨勢下，越來越多專案選擇 SQLite 作為唯一的資料儲存方案。然而，當這些專案需要消息佇列、發布訂閱、定時任務等中介軟體能力時，不得不引入 Redis 等額外依賴，增加了系統複雜度和運維成本。SQLiteMsg-CLI 正是為了填補這一空白而生。

### 🌟 自研差異化亮點

- **🫧 零依賴**：純 Python 標準庫實現，無需安裝任何第三方套件
- **📊 TUI 儀表板**：內建即時互動式終端監控面板
- **⏰ 定時排程**：內建 Cron 風格的定時任務排程器
- **📡 智慧路由**：支援萬用字元模式的 Pub/Sub 主題路由
- **🔄 自動重試**：指數退避的自動重試機制 + 死信佇列
- **📦 多格式匯出**：支援 JSON/CSV/Markdown/TXT 多種資料匯出格式

---

## ✨ 核心特性

| 特性 | 描述 |
|------|------|
| 🚀 **優先級佇列** | 支援 1-10 級優先級，高優先級消息優先消費 |
| ⏳ **延遲消息** | 支援延遲投遞，消息在指定時間後才可被消費 |
| 📡 **發布訂閱** | 萬用字元主題路由，支援 `events.*`、`*.critical` 等模式 |
| ⏰ **定時任務** | 內建排程器，支援 `*/5s`、`*/1m`、`*/1h`、`*/1d` 表達式 |
| 🔄 **自動重試** | 指數退避重試 + 死信佇列，確保消息不遺失 |
| 📊 **TUI 儀表板** | 即時監控佇列狀態、消息吞吐量、主題熱度 |
| 🔍 **消息搜尋** | 按佇列、狀態、主題多維度搜尋歷史消息 |
| 📦 **資料匯出** | JSON / CSV / Markdown / TXT 多格式匯出 |
| 🔗 **關聯追蹤** | Correlation ID + Group ID 消息關聯追蹤 |
| 🏷️ **消息過期** | 支援消息 TTL，自動清理過期消息 |
| 🛡️ **執行緒安全** | 執行緒級連線管理，支援多執行緒並發存取 |
| 📡 **跨程序通知** | 基於 SQLite WAL 機制的跨程序消息通知 |

---

## 🚀 快速開始

### 環境要求

- **Python** 3.8 或更高版本
- 無需安裝任何第三方依賴

### 安裝

```bash
# 克隆倉庫
git clone https://github.com/gitstq/SQLiteMsg-CLI.git
cd SQLiteMsg-CLI

# 直接運行（零依賴）
python3 sqlitemsg.py --help
```

### 基本使用

```bash
# 建立佇列
python3 sqlitemsg.py queue create orders

# 發布消息
python3 sqlitemsg.py pub orders -p '{"order_id": 1001, "item": "Widget"}' -t "orders.created" --priority 2

# 消費消息
python3 sqlitemsg.py consume orders --batch 5

# 確認消息
python3 sqlitemsg.py ack <message_id>

# 查看統計
python3 sqlitemsg.py stats

# 啟動儀表板
python3 sqlitemsg.py dashboard
```

---

## 📖 詳細使用指南

### 佇列管理

```bash
# 建立佇列（自訂最大重試次數）
python3 sqlitemsg.py queue create myqueue --retries 5

# 列出所有佇列
python3 sqlitemsg.py queue list

# 查看佇列詳情
python3 sqlitemsg.py queue stats myqueue

# 清空佇列消息
python3 sqlitemsg.py queue purge myqueue

# 刪除佇列（強制刪除含待處理消息的佇列）
python3 sqlitemsg.py queue delete myqueue --force
```

### 消息發布

```bash
# 發布 JSON 消息
python3 sqlitemsg.py pub myqueue -p '{"task": "process_data", "args": [1, 2, 3]}'

# 發布帶主題和優先級的消息
python3 sqlitemsg.py pub myqueue -p '{"alert": "high_cpu"}' -t "monitoring.cpu" --priority 1

# 發布延遲消息（30秒後可用）
python3 sqlitemsg.py pub myqueue -p '{"reminder": "check_logs"}' --delay 30

# 發布定時消息（指定 Unix 時間戳）
python3 sqlitemsg.py pub myqueue -p '{"report": "daily"}' --scheduled 1717200000
```

### 消息消費

```bash
# 消費單條消息
python3 sqlitemsg.py consume myqueue

# 批量消費
python3 sqlitemsg.py consume myqueue --batch 10

# 持續監聽模式（自動確認）
python3 sqlitemsg.py consume myqueue --watch
```

### 發布訂閱

```bash
# 訂閱主題
python3 sqlitemsg.py sub alert-service "alerts.*" notification-queue

# 廣播消息到所有匹配的訂閱者
python3 sqlitemsg.py broadcast "alerts.critical" -p '{"level": "critical", "msg": "Disk full"}'
```

### 定時任務

```bash
# 建立定時任務（每5秒執行一次）
python3 sqlitemsg.py schedule health-check tasks -p '{"type": "health"}' --cron "*/5s"

# 列出定時任務
python3 sqlitemsg.py schedules
```

### 資料匯出

```bash
# 匯出為 JSON
python3 sqlitemsg.py export -f json -o messages.json --queue myqueue

# 匯出為 Markdown 報告
python3 sqlitemsg.py export -f markdown -o report.md --type messages
```

---

## 💡 設計思路與迭代規劃

### 設計理念

SQLiteMsg-CLI 遵循 **"SQLite-first 中介軟體"** 理念：

1. **零外部依賴**：僅使用 Python 標準庫 + SQLite，無需 Redis、RabbitMQ 等外部服務
2. **事務一致性**：業務資料寫入和消息入隊可在同一 SQLite 事務中原子提交
3. **漸進增強**：從簡單的佇列開始，按需啟用 Pub/Sub、定時任務等進階功能
4. **可觀測性**：內建 TUI 儀表板，即時監控系統狀態

### 後續迭代規劃

- [ ] 🌐 **Web 管理介面**：基於內建 HTTP 伺服器的 Web Dashboard
- [ ] 🔌 **外掛系統**：支援自訂消息處理器和中介軟體
- [ ] 📊 **指標匯出**：Prometheus 格式的指標匯出
- [ ] 🔄 **叢集同步**：基於 SQLite WAL 的多實例同步
- [ ] 🐳 **Docker 映像**：預建構的 Docker 部署方案

---

## 📦 打包與部署指南

### 作為庫使用

```python
from src.core.engine import MessageEngine

# 初始化引擎
engine = MessageEngine(db_path="myapp.db")

# 建立佇列
engine.create_queue("tasks", max_retries=5)

# 發布消息
msg_id = engine.publish("tasks", {"action": "process", "data": [1, 2, 3]})

# 消費消息
messages = engine.consume("tasks", batch_size=10)
for msg in messages:
    engine.ack(msg['id'])

engine.close()
```

### 環境相容性

| 環境 | 支援狀態 |
|------|---------|
| Linux (x86_64/ARM64) | ✅ 完全支援 |
| macOS (Intel/Apple Silicon) | ✅ 完全支援 |
| Windows (x86_64) | ✅ 完全支援 |
| Python 3.8+ | ✅ 完全支援 |

---

## 🤝 貢獻指南

歡迎貢獻程式碼！請遵循以下規範：

1. **Fork** 本倉庫
2. 建立特性分支：`git checkout -b feature/amazing-feature`
3. 提交變更：`git commit -m 'feat: add amazing feature'`
4. 推送分支：`git push origin feature/amazing-feature`
5. 提交 **Pull Request**

---

## 📄 開源協議

本專案基於 [MIT License](LICENSE) 開源。

---

<a id="-english"></a>

## 🎉 Introduction

**SQLiteMsg-CLI** is a zero-dependency, pure Python lightweight terminal message queue and pub/sub engine built on SQLite. It provides complete message middleware capabilities for SQLite-first architectures, enabling single-server applications to have full message queue functionality without introducing external dependencies like Redis or RabbitMQ.

### 💡 Inspiration

With the rise of SQLite-first architecture in 2026, more and more projects choose SQLite as their sole data storage solution. However, when these projects need message queuing, pub/sub, or scheduled tasks, they're forced to introduce additional dependencies like Redis, increasing system complexity and operational costs. SQLiteMsg-CLI was born to fill this gap.

### 🌟 Differentiation Highlights

- **🫧 Zero Dependencies**: Pure Python standard library implementation, no third-party packages needed
- **📊 TUI Dashboard**: Built-in real-time interactive terminal monitoring panel
- **⏰ Task Scheduling**: Built-in cron-style scheduled task scheduler
- **📡 Smart Routing**: Wildcard pattern pub/sub topic routing
- **🔄 Auto Retry**: Exponential backoff retry mechanism + dead letter queue
- **📦 Multi-format Export**: JSON / CSV / Markdown / TXT data export

---

## ✨ Core Features

| Feature | Description |
|---------|-------------|
| 🚀 **Priority Queue** | 1-10 priority levels, higher priority messages consumed first |
| ⏳ **Delayed Messages** | Deferred delivery, messages available only after specified time |
| 📡 **Pub/Sub** | Wildcard topic routing with `events.*`, `*.critical` patterns |
| ⏰ **Scheduled Tasks** | Built-in scheduler with `*/5s`, `*/1m`, `*/1h`, `*/1d` expressions |
| 🔄 **Auto Retry** | Exponential backoff + dead letter queue for message reliability |
| 📊 **TUI Dashboard** | Real-time monitoring of queue status, throughput, topic热度 |
| 🔍 **Message Search** | Multi-dimensional search by queue, status, topic |
| 📦 **Data Export** | JSON / CSV / Markdown / TXT multi-format export |
| 🔗 **Correlation Tracking** | Correlation ID + Group ID message tracing |
| 🏷️ **Message Expiry** | TTL support with automatic expired message cleanup |
| 🛡️ **Thread Safety** | Thread-local connection management for concurrent access |
| 📡 **Cross-process Notification** | SQLite WAL-based cross-process message notification |

---

## 🚀 Quick Start

### Requirements

- **Python** 3.8 or higher
- No third-party dependencies required

### Installation

```bash
# Clone the repository
git clone https://github.com/gitstq/SQLiteMsg-CLI.git
cd SQLiteMsg-CLI

# Run directly (zero dependencies)
python3 sqlitemsg.py --help
```

### Basic Usage

```bash
# Create a queue
python3 sqlitemsg.py queue create orders

# Publish a message
python3 sqlitemsg.py pub orders -p '{"order_id": 1001, "item": "Widget"}' -t "orders.created" --priority 2

# Consume messages
python3 sqlitemsg.py consume orders --batch 5

# Acknowledge a message
python3 sqlitemsg.py ack <message_id>

# View statistics
python3 sqlitemsg.py stats

# Launch dashboard
python3 sqlitemsg.py dashboard
```

---

## 📖 Detailed Usage Guide

### Queue Management

```bash
# Create a queue with custom max retries
python3 sqlitemsg.py queue create myqueue --retries 5

# List all queues
python3 sqlitemsg.py queue list

# View queue details
python3 sqlitemsg.py queue stats myqueue

# Purge queue messages
python3 sqlitemsg.py queue purge myqueue

# Delete a queue (force delete with pending messages)
python3 sqlitemsg.py queue delete myqueue --force
```

### Message Publishing

```bash
# Publish JSON message
python3 sqlitemsg.py pub myqueue -p '{"task": "process_data", "args": [1, 2, 3]}'

# Publish with topic and priority
python3 sqlitemsg.py pub myqueue -p '{"alert": "high_cpu"}' -t "monitoring.cpu" --priority 1

# Publish delayed message (available after 30 seconds)
python3 sqlitemsg.py pub myqueue -p '{"reminder": "check_logs"}' --delay 30

# Publish scheduled message (Unix timestamp)
python3 sqlitemsg.py pub myqueue -p '{"report": "daily"}' --scheduled 1717200000

# Publish with custom headers
python3 sqlitemsg.py pub myqueue -p '{"data": "value"}' --header "x-trace-id=abc123"

# Publish with correlation tracking
python3 sqlitemsg.py pub myqueue -p '{"step": "2of3"}' --correlation "workflow-001" --group "pipeline-a"
```

### Message Consumption

```bash
# Consume a single message
python3 sqlitemsg.py consume myqueue

# Batch consume
python3 sqlitemsg.py consume myqueue --batch 10

# JSON output format
python3 sqlitemsg.py consume myqueue --batch 5 --output json

# Watch mode (continuous with auto-ack)
python3 sqlitemsg.py consume myqueue --watch

# Consume by group
python3 sqlitemsg.py consume myqueue --group "pipeline-a"
```

### Message Acknowledgment & Retry

```bash
# Acknowledge message completion
python3 sqlitemsg.py ack <message_id>

# Negative acknowledge (trigger retry)
python3 sqlitemsg.py nack <message_id> --error "Processing failed: timeout"

# Requeue a message
python3 sqlitemsg.py requeue <message_id> --delay 5
```

### Pub/Sub

```bash
# Subscribe to a topic
python3 sqlitemsg.py sub alert-service "alerts.*" notification-queue

# Subscribe to all topics
python3 sqlitemsg.py sub logger "*" log-queue

# List subscriptions
python3 sqlitemsg.py subs --topic "alerts"

# Unsubscribe
python3 sqlitemsg.py unsub alert-service "alerts.*"

# Broadcast to all matching subscribers
python3 sqlitemsg.py broadcast "alerts.critical" -p '{"level": "critical", "msg": "Disk full"}'
```

### Scheduled Tasks

```bash
# Create a scheduled task (every 5 seconds)
python3 sqlitemsg.py schedule health-check tasks -p '{"type": "health"}' --cron "*/5s"

# Create a daily task
python3 sqlitemsg.py schedule daily-report tasks -p '{"type": "report"}' --cron "*/1d"

# List scheduled tasks
python3 sqlitemsg.py schedules

# Remove a scheduled task
python3 sqlitemsg.py unschedule daily-report
```

### Dead Letter Queue

```bash
# List dead letter messages
python3 sqlitemsg.py dead list

# Retry a dead letter message
python3 sqlitemsg.py dead retry <dead_letter_id> --queue myqueue
```

### Data Export

```bash
# Export as JSON
python3 sqlitemsg.py export -f json -o messages.json --queue myqueue

# Export as CSV
python3 sqlitemsg.py export -f csv -o messages.csv --type queues

# Export as Markdown report
python3 sqlitemsg.py export -f markdown -o report.md --type messages
```

### Dashboard

```bash
# Launch interactive TUI dashboard (default 1s refresh)
python3 sqlitemsg.py dashboard

# Custom refresh interval
python3 sqlitemsg.py dashboard --refresh 2
```

### Other Commands

```bash
# Database info
python3 sqlitemsg.py info

# Message details
python3 sqlitemsg.py get <message_id>

# Search messages
python3 sqlitemsg.py search myqueue --status completed --topic "orders.*" --limit 20

# Custom database path
python3 sqlitemsg.py -d /path/to/custom.db stats

# Quiet mode
python3 sqlitemsg.py -q pub myqueue -p '{"data": "value"}'
```

---

## 💡 Design Philosophy & Roadmap

### Design Principles

SQLiteMsg-CLI follows the **"SQLite-first middleware"** philosophy:

1. **Zero External Dependencies**: Only Python standard library + SQLite, no Redis, RabbitMQ, or other external services
2. **Transactional Consistency**: Business data writes and message enqueuing can be atomically committed in the same SQLite transaction
3. **Progressive Enhancement**: Start with simple queues, enable Pub/Sub, scheduled tasks, and other advanced features as needed
4. **Observability**: Built-in TUI dashboard for real-time system monitoring

### Technology Choices

| Component | Choice | Reason |
|-----------|--------|--------|
| Storage Engine | SQLite | Zero-config, embedded, ACID transactions, WAL mode |
| Language | Python | Rich standard library, high development efficiency, cross-platform |
| Concurrency Model | Thread-local connections | SQLite single-writer multi-reader, thread isolation avoids lock contention |
| Notification | WAL + Polling | Cross-process compatible, no additional daemon needed |

### Roadmap

- [ ] 🌐 **Web Dashboard**: Built-in HTTP server-based web management interface
- [ ] 🔌 **Plugin System**: Custom message processors and middleware support
- [ ] 📊 **Metrics Export**: Prometheus-format metrics export
- [ ] 🔄 **Cluster Sync**: Multi-instance synchronization based on SQLite WAL
- [ ] 🐳 **Docker Image**: Pre-built Docker deployment solution
- [ ] 📡 **gRPC Interface**: gRPC protocol access interface

---

## 📦 Packaging & Deployment

### Use as a Library

```python
from src.core.engine import MessageEngine

# Initialize engine
engine = MessageEngine(db_path="myapp.db")

# Create queue
engine.create_queue("tasks", max_retries=5)

# Publish message
msg_id = engine.publish("tasks", {"action": "process", "data": [1, 2, 3]})

# Consume messages
messages = engine.consume("tasks", batch_size=10)
for msg in messages:
    # Process message...
    engine.ack(msg['id'])

# Close connection
engine.close()
```

### Environment Compatibility

| Environment | Status |
|-------------|--------|
| Linux (x86_64/ARM64) | ✅ Fully Supported |
| macOS (Intel/Apple Silicon) | ✅ Fully Supported |
| Windows (x86_64) | ✅ Fully Supported |
| Python 3.8+ | ✅ Fully Supported |

---

## 🤝 Contributing

Contributions are welcome! Please follow these guidelines:

1. **Fork** this repository
2. Create a feature branch: `git checkout -b feature/amazing-feature`
3. Commit your changes: `git commit -m 'feat: add amazing feature'`
4. Push to the branch: `git push origin feature/amazing-feature`
5. Submit a **Pull Request**

### Commit Convention

Follow the Angular commit convention:
- `feat:` New feature
- `fix:` Bug fix
- `docs:` Documentation update
- `refactor:` Code refactoring
- `test:` Test related
- `chore:` Build/tooling related

---

## 📄 License

This project is licensed under the [MIT License](LICENSE).

---

<p align="center">
  Built with ❤️ by <a href="https://github.com/gitstq">gitstq</a>
</p>
