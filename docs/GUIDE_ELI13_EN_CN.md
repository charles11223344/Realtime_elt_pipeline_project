# Real-Time ELT Pipeline Explained Like You're 13 (English & 中文双语图解)

> **Goal / 目标**: Understand **every single piece** of this production AWS real-time ELT & ML pipeline — with zero intimidating jargon!  
> **核心比喻 / Master Analogy**: Imagine running the world's fastest **Automated Bubble Tea & Snack Shop (超高速全自动奶茶零食店)** that tries to guess *right this second* whether a customer browsing the menu is about to buy a drink!

---

## 1. What Is a "Real-Time ELT Pipeline"? / 什么是「实时 ELT 流水线」？

### English
Normally, a shop waits until midnight, prints out a giant stack of receipts, and counts them the next morning. That is **Batch Processing** — way too slow if you want to offer a customer a coupon *while they are still looking at the menu*!

A **Real-Time ELT Pipeline** reacts in **milliseconds**:
- **E — Extract (Collect)**: Every time a shopper views an item (`view`), taps on it (`click`), or buys it (`purchase`), their phone immediately drops a tiny ticket onto a high-speed conveyor belt (**Kinesis Data Streams**).
- **L — Load (Store)**: Worker robots (**AWS Lambda**) grab tickets off the belt and update a super-fast scoreboard (**DynamoDB**), while broken tickets go into a quarantine bin (**SQS DLQ**).
- **T — Transform (Shape for AI)**: Those raw clicks are turned into smart clues (called **features**) like *"how many clicks in the last 5 minutes?"* and *"how many seconds ago did they click?"* — and our fast cashier (**FastAPI + ML Model**) predicts their chance of buying in **under 50 milliseconds**!

### 简体中文
普通商店都是等半夜打烊了，把一天的纸质小票堆在一起，第二天早上再慢慢算账——这叫**批处理（Batch）**。但如果你想在顾客**正盯着菜单犹豫的那一秒**就猜出他想不想买，等明天就太晚了！

**实时 ELT 流水线（Real-Time ELT Pipeline）**能在**毫秒级别**完成反应：
- **E — Extract（采集）**：顾客每看一眼商品（`view`）、点一下详情（`click`）或下一次单（`purchase`），手机立刻把一张小票丢到高速传送带上（**Kinesis Data Streams**）。
- **L — Load（加载存储）**：流水线机器人（**AWS Lambda**）从传送带上抓起小票，把数据记到超快记分板上（**DynamoDB**）；遇到乱码坏小票就扔进隔离箱（**SQS DLQ**）。
- **T — Transform（转换加工）**：把零散点击整理成 AI 看得懂的线索（叫做**特征 Features**），比如“最近 5 分钟点了几次？”、“距离上次点击过了几秒？”，然后收银员大脑（**FastAPI + 机器学习模型**）在 **50 毫秒内**算出他马上购买的概率！

```mermaid
flowchart LR
    A["Shopper Phone / 顾客手机<br/>(view, click, purchase)"] --> B["Kinesis Conveyor Belt<br/>高速传送带 (按 user_id 分道)"]
    B --> C["Lambda Robot Worker<br/>机器人打包员 (每批最多100张)"]
    C -->|"Good tickets / 合法小票"| D["DynamoDB Scoreboard<br/>1分钟时间桶记账本 (1小时自动清理)"]
    C -->|"Broken tickets / 毒丸坏票"| E["SQS DLQ Quarantine<br/>坏数据隔离箱 (绝不卡传送带)"]
    D --> F["FastAPI Cashier + AI Brain<br/>合并最近5分钟 + 纯JSON打分 (<50ms)"]
```

---

## 2. The High-Speed Conveyor Belt: Kinesis & Partition Keys / 高速传送带：为什么按 `user_id` 分轨道？

### English
Why not send clicks straight from the phone to the database? Because if 10,000 shoppers click during a flash sale, the database gets crushed! **Kinesis** acts like a shock-absorbing conveyor belt that holds events safely for up to 24 hours.

**Key trick (`PartitionKey = user_id`)**: Imagine a highway with multiple lanes (called **Shards**). If Alex's tickets always go into Lane 1, they arrive **in exact order** with numbered tickets (`sequenceNumber`: `#1`, `#2`, `#3`...). That ordering is the secret superpower that lets us prevent double-counting later!

*Code reference*: `infra/pipeline_stack.py` (`ClickstreamStream`), `api/app.py` (`PartitionKey=user_id`).

### 简体中文
为什么不让手机直接往数据库里写？因为搞大促时一万人同时点，数据库会瞬间被冲垮！**Kinesis** 就像一条巨能扛压的缓冲传送带，能把消息稳稳兜住 24 小时。

**关键技巧（`PartitionKey = user_id`）**：想象高速公路有好多条车道（叫 **Shard 分片**）。只要规定“小明的所有小票永远走 1 号车道”，它们就会严格排着队进来，而且每张票都有递增编号（`sequenceNumber`：`#1`、`#2`、`#3`……）。这个“单人严格有序”的特性，是后面做到**绝不重复记账**的秘密武器！

*对应代码*：`infra/pipeline_stack.py`、`api/app.py`。

---

## 3. The Smart Robot Packer: Lambda In-Memory Pre-Aggregation / 聪明打包机器人：内存预聚合

### English
Suppose Alex taps 50 times in one second. A clumsy robot would run back and forth to the DynamoDB scoreboard **50 separate times** — slow and expensive!

Instead, our **Lambda robot** grabs a batch of up to 100 tickets, groups them in its head by `(user_id, minute)` using `aggregate_batch_by_bucket()`, counts *"Alex had 35 views + 15 clicks in minute 12:05"*, and walks over to DynamoDB **just ONCE**! That cuts database writes by up to **50x–100x**!

*Code reference*: `shared/features.py` (`aggregate_batch_by_bucket`), `lambda_fn/lambda_function.py`.

### 简体中文
假设小明 1 秒内狂点了 50 次。笨机器人会跑去 DynamoDB 记账本写 **50 次**——又慢又花钱！

我们的 **Lambda 聪明机器人**一次抓一把（最多 100 张票），先在自己脑子里按 `(用户, 分钟)` 归好类：“小明在 12:05 这一分钟里共有 35 次浏览 + 15 次点击”，然后只跑一趟记账本，**1 次写入全部搞定**！直接把数据库写入成本和压力砍掉几十倍！

*对应代码*：`shared/features.py` 中的 `aggregate_batch_by_bucket()`、`lambda_fn/lambda_function.py`。

---

## 4. Minute Sticky Notes: DynamoDB 1-Minute Buckets, Sliding Windows & TTL / 分钟便利贴：1 分钟时间桶、滑动窗口与自动销毁

### English
How do you always know *"what did Alex do in the LAST 5 minutes?"* without storing every single click forever?

**The Sticky-Note Trick**:
- Every minute gets one sticky note in DynamoDB, labeled `(user_id, window_min)` where `window_min = floor(timestamp / 60)`.
  - Sticky note `12:01`: 3 views, 1 click
  - Sticky note `12:02`: 5 views, 2 clicks
  - ...
  - Sticky note `12:05`: 4 views, 3 clicks
- When FastAPI asks *"What happened in the last 5 minutes?"* at `12:05:30`, it pulls all sticky notes starting from `12:00` (`get_query_start_minute`), drops any note whose newest event is older than 5 minutes (`cutoff = now - 300s`), and sums the rest in microseconds!
- **Magic Self-Destruct (TTL)**: Each sticky note has an `expires_at` timer set to **1 hour after its minute starts**. DynamoDB automatically throws old sticky notes in the trash for free, so the table never grows infinitely!

*Code reference*: `shared/features.py` (`get_window_minute`, `get_query_start_minute`, `bucket_expires_at`, `build_sliding_window_features`).

### 简体中文
怎么才能随时回答“小明**最近 5 分钟**干了啥”，又不用永久保存每一条原始点击？

**分钟便利贴妙招**：
- 给每一分钟贴一张便利贴，编号是 `(user_id, window_min)`（`window_min = 时间戳 // 60`）：
  - `12:01` 便利贴：浏览 3 次、点击 1 次
  - `12:02` 便利贴：浏览 5 次、点击 2 次
  - ……
  - `12:05` 便利贴：浏览 4 次、点击 3 次
- 当 `12:05:30` 要查“最近 5 分钟”时，FastAPI 只把 `12:00` 到 `12:05` 这几张便利贴抽出来（用 `get_query_start_minute` 精确算起始分钟，不漏掉边缘的 59 秒！），扔掉已经过期的旧贴纸，把剩下的瞬间加在一起！
- **自动消失魔法（TTL）**：每张便利贴都写好了过期时间 `expires_at`（1 小时后）。时间一到，DynamoDB 自动免费把它清理掉，记账本永远轻巧不爆炸！

*对应代码*：`shared/features.py`。

---

## 5. Why "Atomic ADD" Never Loses a Click / 为什么「原子 ADD」绝不会算丢数？

### English
Imagine two robots updating Alex's sticky note at the exact same millisecond:
- **Bad way (Read-Modify-Write)**: Robot A reads `10`, Robot B also reads `10`. Robot A adds 1 and writes `11`. Robot B adds 1 and writes `11`. One click vanished!
- **Our way (`ADD total_events :total`)**: Both robots tell DynamoDB: *"I don't care what's written there — ADD +1 directly inside the vault!"* DynamoDB handles them one by one atomically: `10 -> 11 -> 12`. Zero lost counts!

*Code reference*: `lambda_fn/lambda_function.py` (`_COUNTER_ADD`).

### 简体中文
想象两个机器人在同一毫秒去改小明的记分牌：
- **笨办法（先读-再算-再写）**：机器人 A 读到 `10`，机器人 B 也读到 `10`。A 改成 `11` 写回去，B 也改成 `11` 写回去——凭空丢了一次点击！
- **我们的办法（原子 `ADD` 指令）**：两个机器人都不去覆盖原数字，而是直接喊数据库：“不管里面现在是几，帮我直接 **+1**！”数据库内部会像排队过独木桥一样依次执行：`10 -> 11 -> 12`，永远不会丢数！

*对应代码*：`lambda_fn/lambda_function.py`。

---

## 6. Poison Pills & The Quarantine Box (SQS DLQ) / 毒丸数据与坏数据隔离箱（SQS 死信队列）

### English
What if a buggy phone sends total gibberish like `{"user_id": "u1", BROKEN` onto the conveyor belt? In streaming systems, this is called a **Poison Pill**.

If our robot keeps crashing and retrying that broken ticket forever, the **entire lane freezes** and thousands of healthy shoppers wait behind it!

**Our solution**:
1. The robot inspects every ticket using `validate_event()` (checks valid UTF-8, valid JSON, non-empty `user_id`, valid `event_type`, positive integer `timestamp`).
2. Broken tickets are immediately dropped into the **SQS Dead-Letter Queue (DLQ)** — a labeled quarantine box storing the raw broken message, sequence number, and exact error reason for engineers to inspect later.
3. The robot tells Kinesis *"handled!"* so the conveyor belt **never stops**, and all 99 healthy tickets in the same batch succeed cleanly!

*Code reference*: `lambda_fn/lambda_function.py` (`_send_to_dlq`, `lambda_handler`), `scripts/load_test.py` (`verify_dlq`).

### 简体中文
万一某个出 Bug 的手机往传送带上丢了一张乱码小票，比如 `{"user_id": "u1", BROKEN` 怎么办？这在数据工程里叫**毒丸数据（Poison Pill）**。

如果机器人死磕这张烂票、一遍遍报错重试，**整条传送带就会彻底堵死**，后面几千个正常顾客全得干等！

**我们的解法**：
1. 机器人先用 `validate_event()` 质检（查编码、查 JSON 格式、查用户 ID、查事件类型、查时间戳）。
2. 遇到毒丸，立刻把它放进 **SQS 死信队列（DLQ）** 隔离箱，附带原始脏数据、序列号和报错原因，方便工程师事后排查。
3. 同时告诉传送带“这张票我处理掉了，继续走！”——同一批里另外 99 张正常小票全部正常入库，主链路丝滑不停顿！

*对应代码*：`lambda_fn/lambda_function.py`、`scripts/load_test.py`。

---

## 7. Partial Batch Failure & Zero Double-Counting (`max_seq` Idempotency) / 局部失败重放与「绝不记重账」魔法

### English
This is the smartest engineering trick in the whole project! Watch what happens when **DynamoDB briefly gets busy (throttled)** for ONE user:

Suppose one batch has 3 tickets:
- `#1`: Alex `view` -> **Succeeded!**
- `#2`: Bob `view` -> **FAILED (Bob's row was throttled!)**
- `#3`: Alex `click` -> **Succeeded!**

Our Lambda tells Kinesis: `batchItemFailures: ["#2"]` (*"Only Bob's ticket #2 failed!"*).

**The hidden trap**: Kinesis always rewinds the conveyor belt back to the **lowest failed ticket (`#2`)**. So in the retry batch, Kinesis sends: `[#2 (Bob), #3 (Alex AGAIN!), #4 (Alex new)]`! If you're not careful, Alex's ticket `#3` would be counted **TWICE**!

**How we beat the trap (`max_seq` watermark)**:
1. Every sticky note in DynamoDB remembers `max_seq` — the **highest ticket number** already added to it (for Alex, `max_seq = #3`).
2. **Fast Path (99.9% of the time)**: Lambda sends one conditional write saying *"Only apply this batch if `max_seq < lowest_ticket_in_batch`."*
3. **Slow Path (on replay!)**: For Alex's replay `[#3, #4]`, the lowest ticket is `#3`, which is NOT greater than stored `max_seq = #3`! DynamoDB rejects the fast write (`ConditionalCheckFailedException`). Lambda immediately reads `max_seq = #3`, throws away `#3` (already counted!), keeps ONLY `#4`, and writes `#4` safely with condition `max_seq == #3`!
4. Result: Alex's events `#1, #3, #4` are counted **EXACTLY ONCE**!

You can literally click **"Test Throttle + Replay"** on the local dashboard to watch this happen live!

*Code reference*: `lambda_fn/lambda_function.py` (`_write_bucket`, `pad_seq`).

### 简体中文
这是整个项目里**最硬核、最精妙**的工程设计！看看如果某一个用户碰巧遇到 **DynamoDB 瞬间限流**会发生什么：

假设一批来了 3 张小票：
- `#1`：小明 `view` -> **写入成功！**
- `#2`：小红 `view` -> **写入失败（小红那一行刚好被限流了）**
- `#3`：小明 `click` -> **写入成功！**

Lambda 报告给 Kinesis：`batchItemFailures: ["#2"]`（只重试失败的 `#2`）。

**隐藏陷阱**：Kinesis 重放时，是从**最早失败的那张票（`#2`）开始往后倒带**！所以下一批发过来的是：`[#2 (小红), #3 (小明——又发了一遍！), #4 (小明新票)]`。如果不做防护，小明的 `#3` 就会被**重复记两次账**！

**我们如何破解（`max_seq` 水位线防重放）**：
1. DynamoDB 里每张便利贴都会记下 `max_seq`——已经入账的**最大小票编号**（小明这张贴纸上写着 `max_seq = #3`）。
2. **快路径（99.9% 的正常情况）**：直接发一次带条件的写入：“只有当账本里的 `max_seq < 我手里最小的票号` 时才允许写入”。
3. **慢路径（遇到重放时触发）**：重放批次里小明有 `[#3, #4]`，最小票号 `#3` 并没有大于账本里的 `max_seq = #3`！条件检查立刻拦住写入。Lambda 马上强一致读取 `max_seq = #3`，把已经记过的 `#3` 扔掉，只留下真正新的 `#4`，并带上乐观锁条件 `max_seq == #3` 安全写入！
4. 最终结果：小明的 `#1、#3、#4` 精确只算了 **3 次**，绝不多算一次！

你在本地看板上点一下 **「测试限流 + 幂等重放」** 按钮，就能亲眼看到这一全过程！

*对应代码*：`lambda_fn/lambda_function.py` 中的 `_write_bucket()`。

---

## 8. Out-of-Order Events / 迟到的乱序消息怎么办？

### English
What if Alex clicked at `12:05:50` (arrives first), and an earlier `view` from `12:05:10` got stuck on slow Wi-Fi and arrives second?
- We **DO** still add `+1` to `view_count` and `total_events` (the view really happened!).
- We **DO NOT** overwrite `last_event_ts` (`12:05:50`) with `12:05:10` — our condition checks `last_event_ts <= :last_ts` so "most recent action" only ever moves forward in time!

### 简体中文
如果小明 `12:05:50` 的点击先到了，而 `12:05:10` 的一次浏览因为手机信号卡顿晚了一步才到怎么办？
- 浏览次数和总次数**照样 +1**（因为这次浏览确实发生过！）。
- 但「最后一次行为时间 `last_event_ts`」和类型**绝不倒退**！代码会严格比较时间戳，确保最新行为记录只往前走、不往回走。

---

## 9. The AI Brain: No Cheating (Leakage Prevention) & Zero Skew / AI 预测大脑：严防「偷看答案」与「训练线上不一致」

### English
Our AI model (**Logistic Regression**) takes **6 numbers** from the last 5 minutes and outputs a purchase probability from `0%` to `100%`:
1. `view_count_5m` — how much they browsed
2. `click_count_5m` — how much they tapped
3. `total_events_5m` — overall activity
4. `ctr_5m` — clicks divided by views (high CTR = strong interest!)
5. `events_per_min_5m` — browsing speed
6. `recency_sec` — how many seconds ago they last touched the screen (negative weight: the longer they've been quiet, the less likely they'll buy right now!)

**Two classic ML bugs this project avoids**:
1. **No Label Leakage ("No peeking at the answer key!")**: Even though we count `purchase_count_5m` for reporting, we **refuse to feed it into the model** (`MODEL_FEATURES`). Why? Because the model predicts *first-time purchase* — feeding "they already purchased" into the quiz is cheating! Also, training uses a **time-based split** (train on the past, test on the future), never random shuffling across time.
2. **Zero Training-Serving Skew & Ultra-Fast JSON Serving**: Both `scripts/train_model.py` and `api/app.py` import the **exact same `shared/features.py`** recipe. And instead of saving a risky Python `pickle` file that requires heavy `scikit-learn`, we export only the 6 tiny numbers into `models/model.json` and score them with plain Python `math.exp()` in **< 0.1 milliseconds**!

*Code reference*: `shared/features.py` (`MODEL_FEATURES`), `shared/model.py`, `scripts/train_model.py`.

### 简体中文
我们的 AI 模型（**逻辑回归 Logistic Regression**）只看最近 5 分钟的 **6 个线索**，就能算出 `0% ~ 100%` 的购买概率：
1. `view_count_5m`：看了多少次
2. `click_count_5m`：点了多少次
3. `total_events_5m`：总活跃次数
4. `ctr_5m`：点击率（点了除以看了，越高说明越心动！）
5. `events_per_min_5m`：每分钟操作频率
6. `recency_sec`：距离上次操作过了几秒（权重是负数：越久没动静，越可能已经走神不想买了！）

**这个项目巧妙避开了机器学习里最容易踩的两个大坑**：
1. **严防标签泄露（考试不许偷看答案！）**：虽然我们统计了 `purchase_count_5m` 方便展示，但**故意不把它输入模型**——预测“首次会不会买”时，如果把“已经买了”告诉模型，就等于作弊！而且训练/测试集是严格**按时间切分**的（用过去训练、用未来测试），绝不拿未来数据剧透过去。
2. **零训练-线上偏移 + 纯 JSON 极速打分**：离线训练 `scripts/train_model.py` 和线上服务 `api/app.py` 复用同一套 `shared/features.py` 算法；模型导出为纯文本 `models/model.json`（只有几个浮点数，不用不安全的 `pickle`，线上也无需安装庞大的 `scikit-learn`），纯 Python 算一次概率不到 **0.1 毫秒**！

*对应代码*：`shared/features.py`、`shared/model.py`、`scripts/train_model.py`。

---

## 10. Two Speed Numbers You'll See on the Dashboard / 看板上两个重要延迟指标的区别

| Metric / 指标 | 13-Year-Old Analogy / 一句话大白话 | Where It Comes From / 来源 |
| --- | --- | --- |
| **`inference_latency_ms`** (API 推理延迟) | How fast the cashier looks at the scoreboard and tells you the answer.<br/>收银员看一眼记分板并报出概率花了多久。 | `api/app.py` (DynamoDB Query + Sigmoid math) |
| **`feature_freshness_ms`** (特征新鲜度延迟) | How long it took for your phone's click to travel through the belt and appear on the scoreboard.<br/>顾客点击后，小票经过传送带和机器人写上记分板花了多久。 | `updated_at_ms - last_event_ts * 1000` |

---

## 11. Try Every Concept Yourself in 1 Minute! / 1 分钟亲手验证全部原理！

```bash
python scripts/run_local_demo.py --seed
```

Open **http://127.0.0.1:8000/dashboard**:
1. Click **+1 Click** several times -> watch **CTR** and **Purchase Probability** climb instantly!
2. Wait 10 seconds without clicking -> watch **Recency** grow and **Purchase Probability** gently cool down!
3. Click **Inject poison pill** -> watch it land in the **SQS DLQ Inspector** while healthy events keep flowing!
4. Click **Test Throttle + Replay** -> watch `"double_count_prevented": true` prove `max_seq` idempotency right before your eyes!
