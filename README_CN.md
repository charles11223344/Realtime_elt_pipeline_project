# 实时点击流 ELT 特征工程与在线推理流水线 (Realtime ELT Pipeline)

> [English](README.md) | **简体中文** | [13 岁也能听懂的双语原理教程 (EN & 中文)](docs/GUIDE_ELI13_EN_CN.md)

这是一个完整的生产级实时点击流 ELT、滑动窗口特征工程与毫秒级机器学习在线推理项目。云端架构基于 AWS（**Kinesis Data Streams -> Lambda -> DynamoDB -> FastAPI**，配套 **SQS 死信队列 DLQ**、**S3 模型仓库**、**CloudWatch 告警** 与 **AWS CDK 基础设施即代码**），同时内置**零 AWS 依赖的本地全链路模拟器**，不需要云账号也能在自己电脑上一键跑通、压测并可视化体验整套实时系统。

```mermaid
sequenceDiagram
    autonumber
    actor User as 用户 / 控制台 / 压测脚本
    participant Kin as Kinesis 实时数据流
    participant Lam as Lambda 特征聚合工人
    participant DDB as DynamoDB (1分钟时间桶)
    participant SQS as SQS 死信队列 (DLQ)
    participant API as FastAPI 在线推理服务

    Note over User, DDB: 阶段一：实时事件采集与滑动窗口特征更新
    User->>Kin: PutRecords（批量推送点击流事件，按 user_id 分区）
    Kin->>Lam: 批量触发消费（BatchSize=100，最长聚合窗 1 秒）

    alt 数据格式合法（正常路径）
        Lam->>Lam: 校验并按 (user_id, window_min) 在内存中预聚合
        Lam->>DDB: UpdateItem（原子 ADD 累加 + max_seq 幂等防重 + 1小时 TTL）
        DDB-->>Lam: 写入成功（遇到重放时自动走慢路径去重）
    else 格式损坏的毒丸数据（Poison Pill）
        Lam->>SQS: SendMessage（隔离到死信队列，绝不阻塞主链路）
    else DynamoDB 瞬时限流（Throttling）
        Lam-->>Kin: 返回 batchItemFailures（仅精准重试失败的序列号）
    end

    Note over User, API: 阶段二：低延迟在线推理
    User->>API: GET /predict/{user_id}?lookback_minutes=5
    API->>DDB: 查询覆盖最近 5 分钟的时间桶 (window_min >= floor((now - 5m) / 60))
    DDB-->>API: 返回命中的 1 分钟时间桶列表
    API->>API: 合并滑动窗口特征 + 计算特征新鲜度 + 纯 JSON 模型打分
    API-->>User: 返回购买转化概率、特征新鲜度(ms) 和 API 推理延迟(ms)
```

## 项目目录结构

| 路径 | 作用说明 |
| --- | --- |
| `shared/features.py` | **唯一特征真相源**：负责事件校验、按分钟分桶、滑动窗口合并、查询边界计算和模型特征向量化。Lambda、FastAPI 和离线训练共用同一份代码，彻底消除“训练-线上特征不一致（Training-Serving Skew）”。 |
| `shared/model.py` | 零第三方依赖的纯 JSON 逻辑回归打分器（不用 `pickle`，避免反序列化安全漏洞；线上推理不需要装 numpy/sklearn）。 |
| `lambda_fn/lambda_function.py` | Kinesis 消费者：校验数据、按 `(user_id, window_min)` 内存预聚合、用原子 `UpdateItem` + `max_seq` 保证幂等写入、把毒丸隔离进 SQS DLQ、按批次顺序返回 `batchItemFailures`。 |
| `api/app.py` | FastAPI 在线推理服务（`/health`、`/predict/{user_id}`、`/dashboard`、CloudWatch EMF 指标埋点），同时支持 AWS 生产模式与 `LOCAL_MODE=true` 本地模式。 |
| `api/local_backend.py` | 零 AWS 本地全链路模拟器：在内存中完整模拟 Kinesis、DynamoDB（含条件更新和 TTL 过期）和 SQS DLQ，并**直接调用真实的 `lambda_handler`**。 |
| `api/dashboard.html` | 支持**中英文一键切换**的实时交互看板：展示流水线状态、购买概率实时曲线、单条/突发事件发送、毒丸注入与 DLQ 检查器、以及限流重放幂等验证。 |
| `infra/` | AWS CDK (Python) 基础设施代码：一键编排 Kinesis、DynamoDB、SQS DLQ、S3 模型桶、ARM64 Python 3.12 Lambda、最小权限 IAM 及 3 条 CloudWatch 告警。 |
| `scripts/run_local_demo.py` | 一键启动本地全链路演示与看板的入口脚本。 |
| `scripts/train_model.py` | 基于时间切分（防未来信息穿越）的首次购买模型训练脚本，支持模拟数据或真实 `--events events.jsonl`，并可一键上传至 S3。 |
| `scripts/load_test.py` | AWS 阶梯吞吐压测（100/500/1200 eps）、API 延迟与新鲜度探针、以及 99 好数据 + 1 毒丸的线上 DLQ 自动验证脚本。 |
| `tests/` | 全离线自动化测试集：覆盖特征工程、模型数值稳定性、Lambda 消费与防重放、API 接口、本地端到端链路、离线训练和 AWS CDK 模板合规校验。 |
| `docs/GUIDE_ELI13_EN_CN.md` | **中英文双语「13岁也能听懂」深度图解教程**，用生活化比喻讲透每一个工程设计。 |
| `Dockerfile` & `docker-compose.yml` | API 容器化镜像及一键 Docker 启动配置。 |

## 核心数据模型

DynamoDB 特征表设计：
- **分区键 (PK)**：`user_id`（字符串）
- **排序键 (SK)**：`window_min`（数字 = `floor(Unix秒级时间戳 / 60)`）
- **计费模式**：按需计费（`PAY_PER_REQUEST`）
- **自动过期 (TTL)**：`expires_at`（时间桶起点 + 3600 秒，1 小时后自动清理旧桶节省成本）
- **核心字段**：`total_events`、`view_count`、`click_count`、`purchase_count`、`last_event_type`、`last_event_ts`、`updated_at_ms`、`max_seq`

滑动窗口特征（默认最近 5 分钟，可通过 `lookback_minutes` 在 1–60 分钟之间动态调整）：
- `view_count_5m`（浏览数）、`click_count_5m`（点击数）、`purchase_count_5m`（购买数）、`total_events_5m`（总事件数）
- `ctr_5m`（点击率 = `click_count / max(view_count, 1)`，避免除零崩溃）
- `events_per_min_5m`（每分钟活跃频次）
- `recency_sec`（距离最后一次行为的秒数；无行为时按窗口最大值处理）
- `feature_freshness_ms`（最新事件所在桶的 `updated_at_ms - last_event_ts * 1000`，衡量事件从产生到写入特征库的新鲜度延迟）
- **防标签泄露**：`purchase_count_5m` 会返回给前端展示，但**故意不放进模型输入特征 `MODEL_FEATURES`**，防止“拿已知购买结果去预测是否会购买”。

## 六大工程正确性保障

1. **原子累加（Atomic ADD）**：直接下发 `ADD` 指令而不做“先读-再加-再写”，并发分片或多线程写入绝不丢数。
2. **幂等防重放（`max_seq` 水位线）**：每个时间桶记录已处理的最大 Kinesis 序列号（补零对齐以便字符串比较）。正常走快路径一次写入；发生部分失败重放时，条件检查触发慢路径：强一致读取 `max_seq`，过滤掉已经记过账的旧记录，只写入真正的新记录，绝不重复计数。
3. **乱序事件保护（Out-of-Order）**：迟到的历史事件依然会被计入总数，但绝不会把更新的 `last_event_ts` 和 `last_event_type` 覆盖回退。
4. **毒丸隔离（Poison Pill -> SQS DLQ）**：坏 Base64、非法 UTF-8、残缺 JSON 或字段不合法的事件会被立刻送进 SQS 死信队列（保留原始报文、序列号和报错原因）并标记为已处理，绝不卡死整条分片。
5. **部分批次失败（Partial Batch Failure）**：某一个用户桶被限流时，只把该桶对应的序列号按序返回给 Kinesis 重试；同时配合分片二分（Bisect-on-error）、最多 5 次重试、1 小时最大消息寿命及最终 DLQ 兜底。
6. **零训练-线上偏移（Zero Skew）**：离线训练和在线服务复用同一份 `shared/features.py` 与完全一致的时间桶查询边界 `get_query_start_minute`。

## 快速开始（零 AWS 账号，30 秒本地跑通！）

### 1. 安装环境并运行全套测试

```bash
# Windows (PowerShell)
python -m venv .venv
.\.venv\Scripts\Activate.ps1

# Linux / macOS
python -m venv .venv && source .venv/bin/activate

pip install -r requirements-dev.txt
pytest -v
```

### 2. 一键启动本地全链路演示与看板

```bash
python scripts/run_local_demo.py --seed
```

用浏览器打开 **http://127.0.0.1:8000/dashboard**，你可以直接：
- 点击右上角 **中文 / EN** 一键切换双语界面
- 点击 **+1 View / +1 Click / +1 Purchase** 或 **发送 50 条突发行为**，观察购买概率和折线图秒级跳动
- 点击 **注入 1 条毒丸坏数据**，在右侧 **SQS 死信队列检查器** 亲眼看到坏数据被抓进隔离箱，同时好数据丝毫不受影响
- 点击 **测试限流 + 幂等重放**，亲眼验证发生限流重放时依然**零重复计数**

也可以用 Docker 一键启动：

```bash
docker compose up --build
```

### 3. 重新训练机器学习模型

```bash
python scripts/train_model.py                              # 用模拟数据训练 -> models/model.json
python scripts/train_model.py --events events.jsonl        # 用真实点击流 JSONL 训练
python scripts/train_model.py --s3-uri s3://<ModelBucketName>/models/model.json
```

## 部署到 AWS 云端 (CDK)

```bash
npm install -g aws-cdk
cdk bootstrap        # 每个 AWS 账号/区域首次执行一次
cdk deploy           # 自动输出 StreamName、TableName、DlqUrl、ModelBucketName、ConsumerFunctionName
```

> **Windows 提示**：如果系统未配置 `python3` 命令，可使用 `cdk deploy --app "python infra/app.py"`。

### 启动连接 AWS 的推理 API

```bash
export AWS_REGION=us-east-1 TABLE_NAME=<TableName>
# 可选：从 S3 加载模型
# export MODEL_S3_URI=s3://<ModelBucketName>/models/model.json
# 可选：开启演示写入接口（切勿在公网生产环境开启！）
# export ENABLE_DEMO_ENDPOINTS=true STREAM_NAME=<StreamName>
uvicorn api.app:app --host 0.0.0.0 --port 8000
```

### 压测与云端 DLQ 验证

```bash
python scripts/load_test.py --stream <StreamName> --rates 100,500,1200 --duration 30 --api-url http://localhost:8000
python scripts/load_test.py --stream <StreamName> --verify-dlq --table <TableName> --dlq-url <DlqUrl>
```

单个预置 Kinesis 分片上限约 1,000 条/秒，因此 1,200 eps 阶段预期会出现限流，用于展示分片吞吐边界；需要更高吞吐时只需调大 `shard_count` 或改为 On-Demand 模式。

## 可观测性与安全设计

- **3 条 CloudWatch 告警**：Lambda 5 分钟报错 `>= 1`、Kinesis 消费延迟（Iterator Age）`>= 60 秒`、SQS DLQ 可见消息数 `>= 1`。
- **最小权限 IAM**：Lambda 只拥有目标特征表的 `UpdateItem`/`GetItem`、目标 DLQ 的 `SendMessage` 和单条 Kinesis 流的读取权限，**零 `*` 通配符资源**。
- **端到端加密**：Kinesis KMS 加密、SQS 托管加密 + 强制 SSL、S3 托管加密 + 版本控制 + 禁用公开访问 + 强制 SSL。
