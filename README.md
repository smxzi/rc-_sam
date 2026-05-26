# API 通知系统设计与实现

> 一个内部 Webhook 分发服务，接收业务系统提交的外部 HTTP 通知请求，并可靠地投递到目标地址。

---

## 目录

- [问题理解](#问题理解)
- [系统边界](#系统边界)
- [整体架构](#整体架构)
- [核心设计](#核心设计)
- [可靠性与失败处理](#可靠性与失败处理)
- [取舍与演进](#取舍与演进)
- [快速开始](#快速开始)
- [AI 使用说明](./docs/AI_USAGE.md)

---

## 问题理解

这个需求的本质是：**解耦业务系统与外部 API 调用，并保证投递可靠性**。

业务系统只关心"事件发生了"，不应该：
- 关心外部 API 的格式差异
- 承受外部 API 不可用带来的阻塞
- 自行实现重试、超时、失败处理逻辑

所以这个系统的核心价值是：**异步化 + 可靠投递 + 隔离外部依赖**。

---

## 系统边界

### 我选择解决的问题

| 问题 | 理由 |
|------|------|
| 异步接收并持久化投递任务 | 业务系统不应同步等待外部 API 响应 |
| 支持不同供应商的 Header/Body 格式 | 核心需求，不同供应商差异大 |
| 指数退避重试 | 外部系统可能短暂不可用 |
| 投递失败的死信处理 | 避免无限重试消耗资源，保留失败现场 |
| 任务状态可观测（查询接口） | 业务方需要排查问题 |

### 我明确**不**解决的问题

| 问题 | 理由 |
|------|------|
| 幂等性保证（外部系统侧） | 外部系统是否幂等不在我们控制范围，我们只能做到 at-least-once |
| 通知内容的业务语义校验 | 我们是通用传输层，不应理解业务含义 |
| 外部 API 的认证 token 刷新 | 复杂度高，V1 由业务方在请求体中携带 token |
| 速率限制（Rate Limiting per vendor） | 不同供应商限流策略不同，V1 简化处理 |
| 消息加密存储 | 取决于公司安全策略，不在本系统决策范围内 |

---

## 整体架构

```
业务系统 A ──┐
业务系统 B ──┼──► [接收 API] ──► [任务队列 / DB] ──► [投递 Worker] ──► 外部系统 1
业务系统 C ──┘                                    └──► [投递 Worker] ──► 外部系统 2
                                                   └──► [死信队列]   ──► 告警 / 人工处理
```

### 组件说明

**接收 API（FastAPI）**
- 接受业务系统提交的通知任务
- 做基本参数校验后写入 DB，立即返回 `202 Accepted`
- 不做任何外部 HTTP 调用，保证响应快

**任务队列（SQLite + APScheduler，MVP 版）**
- 用 DB 作为持久化队列，避免引入额外中间件依赖
- 生产环境可替换为 PostgreSQL + Redis 或消息队列

**投递 Worker**
- 轮询待投递任务，发起 HTTP 请求
- 支持自定义 Header、Body 模板渲染
- 失败后按指数退避更新下次重试时间

**死信处理**
- 超过最大重试次数的任务写入死信表
- 预留告警 hook（V1 仅记录，不接入告警）

---

## 核心设计

### 1. 任务数据模型

```python
class NotificationTask:
    id: UUID
    target_url: str          # 目标地址
    method: str              # HTTP 方法，默认 POST
    headers: dict            # 自定义 Header
    body: str                # 请求体（已渲染完成的字符串）
    status: TaskStatus       # PENDING / DELIVERING / SUCCESS / FAILED / DEAD
    attempt_count: int       # 已尝试次数
    max_attempts: int        # 最大重试次数，默认 5
    next_attempt_at: datetime
    created_at: datetime
    last_error: str          # 最后一次错误信息
```

### 2. 重试策略

采用指数退避（Exponential Backoff）：

```
第 1 次失败 → 等待 30s 后重试
第 2 次失败 → 等待 2min
第 3 次失败 → 等待 8min
第 4 次失败 → 等待 30min
第 5 次失败 → 进入死信
```

公式：`wait = min(30 * 2^(attempt-1), 3600)` 秒

### 3. 供应商配置（Vendor Config）

不同供应商的差异通过配置描述，而不是硬编码：

```yaml
vendors:
  ad_system_a:
    base_url: "https://api.vendor-a.com"
    default_headers:
      Content-Type: "application/json"
      X-Api-Key: "${AD_SYSTEM_A_KEY}"
    body_template: |
      {"event": "{{event_type}}", "user_id": "{{user_id}}"}

  crm_system:
    base_url: "https://crm.internal.com"
    default_headers:
      Authorization: "Bearer ${CRM_TOKEN}"
      Content-Type: "application/x-www-form-urlencoded"
```

业务系统提交任务时，**既可以直接指定完整 URL + Headers + Body**（完全透传），也可以引用 vendor 配置做模板渲染，两种模式都支持。

---

## 可靠性与失败处理

### 投递语义：At-Least-Once（至少一次）

**选择理由：**
- Exactly-once 需要外部系统配合（幂等接口），不在我们控制范围
- At-most-once（最多一次）无法满足"稳定可靠送达"的需求
- At-least-once 是这类系统的标准选择

**对业务的影响：**
- 业务系统/外部系统需要做好幂等处理（可通过 task_id 作为幂等键）
- 我们在每次请求中携带 `X-Notification-Id` header，方便外部系统去重

### 外部系统长期不可用的处理

```
不可用时长 < max_retry 覆盖的时间窗口
  → 自动重试，恢复后投递成功

不可用时长超过重试窗口
  → 进入死信队列
  → 记录完整失败信息（url, body, error, timestamp）
  → 预留人工补投接口（POST /tasks/{id}/retry）
  → V2 接入告警系统通知 oncall
```

### 数据持久化保证

任务写入 DB 后才返回 202，Worker 崩溃重启后能从 DB 恢复未完成任务，不会丢失。

---

## 取舍与演进

### AI 建议中我认为"过度"而未采纳的设计

1. **引入 Kafka / RabbitMQ 作为消息队列**
   - AI 第一轮建议立刻上消息队列。对于 V1 MVP，DB 轮询已经足够，引入消息队列增加了运维复杂度，且在团队规模和流量没有证明需要之前是过度设计。
   - **决策**：用 SQLite（开发）/ PostgreSQL（生产）模拟队列，保持零额外依赖。

2. **多 Worker 并发 + 分布式锁**
   - AI 建议用 Redis 做分布式锁防止多 Worker 重复投递。V1 单进程多协程已经满足需求。
   - **决策**：用 asyncio + 单进程，需要时再水平扩展，届时才引入锁机制。

3. **完整的 Vendor SDK 插件化架构**
   - AI 建议设计 Vendor Plugin 系统，每个供应商一个插件类。对于 3-5 个供应商，YAML 配置 + 模板渲染已经足够灵活。
   - **决策**：配置驱动，代码不变，除非出现真正特殊的供应商逻辑才引入插件机制。

### 未来演进路径

| 阶段 | 触发条件 | 演进方向 |
|------|----------|----------|
| V1（当前） | 内部试用，低流量 | SQLite + 单进程 Worker |
| V2 | 日均任务 > 10万 | PostgreSQL + 多 Worker + Redis 去重 |
| V3 | 多地域 / 高可用要求 | 引入消息队列（Kafka/SQS），Worker 无状态化 |
| V4 | 供应商特殊逻辑增多 | 插件化 Vendor Adapter |

---

## 快速开始

```bash
# 安装依赖
pip install -r requirements.txt

# 启动服务（开发模式）
python -m src.main

# API 文档
open http://localhost:8000/docs
```

### 提交通知任务

```bash
curl -X POST http://localhost:8000/tasks \
  -H "Content-Type: application/json" \
  -d '{
    "target_url": "https://api.example.com/webhook",
    "method": "POST",
    "headers": {
      "Authorization": "Bearer token123",
      "Content-Type": "application/json"
    },
    "body": "{\"event\": \"user_registered\", \"user_id\": \"u_001\"}",
    "max_attempts": 5
  }'
```

### 查询任务状态

```bash
curl http://localhost:8000/tasks/{task_id}
```

### 手动重试死信任务

```bash
curl -X POST http://localhost:8000/tasks/{task_id}/retry
```
