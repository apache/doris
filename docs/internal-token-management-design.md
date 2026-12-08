# Doris 内部 Token 管理方案

本文描述 FE、BE 内部 token 的统一管理、轮转、持久化和滚动升级方案。管理、持久化、心跳兼容部分随本变更实现。签名接口的具体业务接入仍按第 7.2 节单独实施。

整理日期：2026-12-08。实现基于 Doris master `f54166de14b59582ed81c94bad0fc059f8b67a53`。
## 当前TokenManager 机制存在的问题

- 轮转后，FE 已经使用新 token，BE 尚未收到，BE 到FE 一些请求会失败，如果用于签名的验证，也会失败；
- 各 BE 心跳更新时间不同，BE → BE 请求也可能失败。
- 切主后，新 Master 没有旧 Master 的有效 token 队列。

## 1. 设计结论与范围

Master FE 统一生成和管理 token，使用现有 Edit Log 在 FE 之间复制状态，通过现有 heartbeat 向 BE 分发完整快照。

核心状态只有：

```text
tokens: [
    { tokenId, token }
]
activeSigningTokenId
```

这是同一套 token，同时服务现有直接携带 token 的请求，以及后续需要签名的请求：

```text
auth_token = tokens 中 activeSigningTokenId 对应的 token 值
```

```mermaid
flowchart LR
    M["Master FE：统一 token 状态"] -->|"提交 OP_HEARTBEAT"| J["Edit Log / Image"]
    J -->|"恢复 / 回放"| F["其他新版本 FE"]
    M -->|"心跳：完整快照 + auth_token"| B["BE"]
    F -->|"现有业务请求：token 值"| B
    B -->|"现有业务请求：token 值"| F
```

图中的日志和心跳负责状态同步，业务请求使用同步后的 token；业务请求本身不会向接收端安装 token。

本方案采用以下约定：

- Master 主动从列表中淘汰旧 token，接收端通过完整快照同步删除列表项；BE 的 current/last 仍按 `auth_token` 独立维护。同 epoch 的迟到心跳可能暂时带回旧状态，由后续当前快照修正。
- 先将候选 token 加入列表，保持 active 不变。候选列表持久化后，正常路径等待 BE 完成变更后的成功心跳、FE 回放到候选列表的 journal ID，再切换 active；保留默认 60 秒超时兜底，允许短暂不同步。
- 不增加专门的 token ACK；BE 成功返回心跳意味着已安装该心跳携带的有效快照，但不保证之后不会被同 epoch 的迟到快照覆盖。
- FE 不向 BE 发送 journalId。BE 拒绝更小 epoch，同 epoch 内按取得更新锁后的处理顺序安装快照，接受暂时回退。
- FE 的 token 状态只由日志回放更新，不再通过 FE ping 覆盖。
- 不把 token 安装完成加入 FE、BE 的全局 ready 条件。
- 现有 BE 导入、事务调用继续直接发送 token，不改成发送前签名。
- 采用 auth token 的 FE 间 RPC 继续发送 token 值；不要求统一迁移成签名。
- 不新增 Edit Log operation，复用 `OP_HEARTBEAT`。
- 升级前提：先完成全部 BE 的升级，再滚动升级 FE。
- 新版本 Master 接管后可以启用新机制，不以所有 FE 都升级完成作为前提。

**保证范围：新机制已经提交的 token 状态，在满足 Doris 正常元数据复制和选主保证的新版本 Master 之间连续恢复。**

以下场景不在保证范围内：

- 旧版本 FE 接管时恢复完整的持久化 token 队列。BE 可以接收其 `auth_token` 心跳，但旧 FE 不理解新增的持久化状态。
- 人工使用丢失已提交日志的副本恢复集群。
- 承诺所有离线或落后节点始终认证成功。
- 承诺同 epoch 内 BE 的 active 和 token 列表永不回退；异常乱序可能暂时恢复旧 active 或已淘汰的 token，恢复依赖后续有效心跳，没有独立的时间上界。
- 承诺首次从旧机制切换时，恢复旧 Master 从未持久化、也未交接的完整历史 token 队列。

## 2. 当前机制与改造对象

### 2.1 三类 token 的职责

| 类型 | 现有作用 | 本方案处理 |
|---|---|---|
| 固定 cluster token | 集群内部既有身份校验，例如心跳中的 `TMasterInfo.token` | 保持现状，不进入轮转列表 |
| `fe_meta_auth_token` | 配置后用于 FE 元数据 HTTP 接口的额外认证 | 保持现状，不进入轮转列表 |
| TokenManager 生成的 auth token | 内部请求认证、部分 BE HTTP 本地认证 | 改造成统一列表和 active ID 管理 |

特别注意：`TMasterInfo.token` 和 `TMasterInfo.auth_token` 不是同一个字段，不能混用。

### 2.2 BE 缓存并非只用于发送请求

当前 BE 的 `curr_auth_token` 和 `last_auth_token` 有两类用途：

1. Group Commit、WAL、Routine Load 等路径取 `curr_auth_token`，携带到发给 FE 的请求中。
2. BE 的 `HttpHandlerWithAuth` 在启用 `enable_all_http_auth`、且请求携带非空 token 时，通过 `ExecEnv::check_auth_token()` 本地比较 current/last；这个分支不向 FE 发起校验 RPC。

同一 HTTP 处理器中的用户名、密码认证分支才会调用 FE `checkAuth()`。不能把这两条路径混为一谈。

改造前 FE 的 `TokenManager.checkAuthToken()` 行为是：Master 检查本地队列，非 Master 请求 Master 校验。

### 2.3 改造前的问题

| 问题 | 示例 | 改造对应点 |
|---|---|---|
| 新 token 立即启用，BE 尚未收到 | FE 用 T2 请求仍只有 T1 的 BE，认证失败 | 准备、分发后再启用 |
| BE 之间更新进度不同 | BE-A 已用 T2，BE-B 尚无 T2，HTTP 本地认证失败 | 提前分发候选 token |
| FE、BE 保留范围不同 | FE 默认保留 6 个，BE 只保留 2 个，同一个 T3 在两端校验结果不同 | 同步完整列表 |
| 各 FE 独立生成内存队列 | 旧 Master 使用 A2，新 Master 本地只有 B 系列 token | 单一 Master 生成，日志和 Image 恢复 |
| 重启丢失内存状态 | FE 丢历史队列；BE 首次心跳前没有 token | FE 持久化；BE 重启后重新接收快照 |
| 非 Master 校验依赖 Master RPC | token 合法，但校验 RPC 网络失败导致请求失败 | 新 FE 可本地命中，未命中再请求 Master |
| 淘汰不知道任务是否仍持有旧值 | 长任务最终提交使用已淘汰的 T0 | 仍需匹配保留数量与任务生命周期 |
| 并发读写缺乏保护 | FE 队列、BE 字符串被更新线程和业务线程同时访问 | FE 不可变快照、BE 统一锁保护 |

前两项主要影响向 BE 发起、且实际启用相应 token 认证的请求。轮转后 BE 暂时使用旧 T1 请求 FE，若 FE 仍保留 T1，通常可以通过。

## 3. 状态结构与一致性约束

### 3.1 业务状态

示例中的 `T0`、`T1` 是 token ID，`A`、`B` 是 token 值的占位符：

```text
tokens = [
    { tokenId: T0, token: A },
    { tokenId: T1, token: B }
]
activeSigningTokenId = T1

acquireToken() 返回 B
心跳 auth_token = B
```

FE 生成和持久化 token 状态时遵守以下约束：

1. `tokenId` 唯一且不复用；不能在进程重启后从固定小整数重新开始。
2. token 使用适合认证用途的随机值；ID 与 token 值分开生成。
3. 列表按生成顺序排列，同一个 ID 对应的 token 值不可修改。
4. active ID 必须指向列表中的有效项，运行中的有效快照不能是空列表。
5. 列表内所有 token 可用于验证；主动获取凭据或签名使用 active 对应的 token。
6. 同时最多存在一个位于 active 后面的待启用 token。
7. 列表和 active ID 一次性原子发布，不能分别更新。

FE 使用不可变快照发布列表和 active ID。BE 在同一把锁内更新心跳携带的字段：`auth_token` 决定 current/last，`tokens` 决定 ID 列表；不读取或校验 `active_signing_token_id`。

### 3.2 运行时信息

TokenManager 负责列表、active 和轮转决策；HeartbeatMgr 负责心跳观测、日志写入和对应的提交位置。

| 信息 | 所有者与用途 | 是否持久化 |
|---|---|---|
| `tokenChangeTime`、`lastRotationTime` | TokenManager 记录候选发布时间和轮转周期 | 否 |
| 各节点最新心跳请求时间、成功状态 | HeartbeatMgr 判断 BE 是否在候选发布后成功接收快照；失败使旧确认失效 | 否 |
| 各 FE 最近成功 ping 返回的 `replayedJournalId` | HeartbeatMgr 提供 FE 回放进度，不能用 ping 时间代替 | 否 |
| 当前快照首次提交的 journal ID | HeartbeatMgr 将不可变快照与实际提交位置绑定，供 TokenManager 查询 | 否 |
| 当前 Master epoch | 丢弃旧任期响应；切主清空运行时观测 | 使用现有信息 |

Master 本地时间使用单调时钟，不比较不同节点的物理时钟。FE 的 journal ID 来自现有 ping 返回值，不新增同步 RPC 或 ACK 字段，也不发送给 BE。

TokenManager 的持久化快照仍只有列表和 active ID。回放和 Image 不保存运行时等待状态或候选日志位置；新 Master 重新提交恢复的快照，建立本任期的等待起点和 journal 屏障。

## 4. 持久化与 FE 状态复制

### 4.1 复用 OP_HEARTBEAT

`HbPackage` 的 JSON 包含可选的完整快照字段：

```json
{
  "hbr": [],
  "tokens": [
    { "tokenId": "T0", "token": "A" },
    { "tokenId": "T1", "token": "B" }
  ],
  "activeSigningTokenId": "T1"
}
```

HeartbeatMgr 每轮收集节点响应后，调用 TokenManager 推进轮转，再将当前列表和 active 放入同一份 `HbPackage`，统一写一条日志。列表未变化时也随本轮日志记录；准备、启用和淘汰不各自另写日志。切主初始化时额外写一次快照，然后启动心跳线程、开放服务。

回放时两个字段都缺失表示旧日志，不更新 token；同时存在则校验后替换完整状态。部分缺失、active 不在列表内、ID 重复等视为无效状态，不能静默部分应用。回放使用传入的 Env，保证 checkpoint Env 与服务 Env 独立。

### 4.2 候选先持久化，启用随心跳记录

```text
TokenManager 发布包含 T2 的候选列表，active 仍为 T1
    → HeartbeatMgr 将快照加入本轮 OP_HEARTBEAT，等待写入完成
    → 记录该快照首次提交位置 J100
    → 后续轮次确认 BE 心跳时间和 FE 回放位置，或等待超时
    → TokenManager 切换 active 为 T2
    → HeartbeatMgr 将启用状态随本轮心跳日志记录
```

`EditLog.logHeartbeat()` 返回底层 `logEdit()` 的实际 journal ID。直接写入和批量队列两条路径均等待写入完成；不能用入队成功、当前最大日志位置或预计的下一个 ID 代替。HeartbeatMgr 仅在调用正常返回后记录快照对应的位置，同一快照重复写日志时保留第一次提交位置，避免等待目标不断前移。

候选可以先在内存可见、被心跳分发，但提交前不能切换为 active，超时也不能绕过此条件。首次初始化的 active 在 Master 开放服务前完成持久化。

active 切换后业务可以开始使用 T2，无需等待本轮启用日志提交：T2 已在此前的候选日志中持久化。此时故障，新 Master 即使恢复 active=T1，仍有 T2 的验证材料；active 不同不等于 token 不兼容。保留配置仍可能淘汰历史 token，长任务需要足够的保留窗口。

日志写入失败沿用现有 Edit Log 错误处理，不把未完成的写入记录为已持久化，也不尝试反向撤销。恢复以实际提交日志为准。保证依赖 Doris 现有 BDB JE durability、replica ack 和 fencing 配置，不涵盖人工使用丢失提交日志的副本恢复。

### 4.3 FE 只通过日志安装状态

Master 写快照；Follower、Observer 回放安装。FE ping 不携带可覆盖 token 的列表，只返回已有的 `replayedJournalId`。

正常启用条件是目标 FE 最近一次成功 ping 报告的位置达到候选快照的提交位置。该位置在现有顺序回放完成后推进，因此新 FE 到达 J100 表示候选列表已安装；ping 成功但位置落后仍继续等待。超时兜底允许落后 FE 暂时缺少 T2，原始 token 校验未命中时可请求 Master，未来的本地签名验证可能失败直到回放追上。

旧 FE 会忽略新增 JSON 字段，即使报告回放到 J100，也不表示它理解新列表；旧 FE 的原始 token 路径继续请求 Master，不承担新增签名验证。混合版本处理见第 10 节。

### 4.4 Image 不能遗漏

只写 Edit Log 不够：checkpoint 后旧日志会被清理，token 必须进入 Image。

本方案建议复用现有 Image 的 `MasterInfo` JSON 载体，增加可选 `tokens` 和 `activeSigningTokenId`，避免新增旧版本无法识别的 Image 模块。

- 保存时从 checkpoint Env 对应的 TokenManager 取得一致快照。
- 加载时恢复 TokenManager，再回放 checkpoint 后的日志。
- 只有 Image 保存、加载路径使用这两个字段；普通 Master 地址更新不能把 token 清空或覆盖。
- 不将 token 状态的运行时所有权转交给 `MasterInfo`。
- 延续现有序列化边界及校验规则，不能因追加 token 字段而单方面改变旧 reader 计算的 checksum。
- Image 的 checkpoint 日志位置和后续日志回放范围由 FE 现有框架管理，TokenManager 不额外保存或比较日志位置。

新 Master 完成恢复后沿用列表和 active ID，重新提交一次快照，使用返回的位置作为本任期的同步屏障，并重建心跳确认和等待时间。

这是为兼容现有格式选择的实现方式，需要对目标升级版本验证 Gson 字段忽略、Image 读写和 checksum 行为。当前未知 Image 模块默认不一定允许跳过，不能直接新增模块并假定回滚无影响。

## 5. BE 心跳协议与安装规则

### 5.1 同时广播新旧字段

`TMasterInfo` 保留原有字段，并增加可选字段。以下为逻辑结构，Thrift 字段编号沿用 master 分配，并核对维护分支未占用：

```text
原有字段：
    network_address
    cluster_id
    epoch
    token                  // 固定 cluster token
    auth_token             // 当前 active token 的值

新增可选字段：
    tokens
    activeSigningTokenId
```

`auth_token`、列表和 active ID 从同一不可变快照生成；候选列表可以先分发，但启用前必须持久化：

```text
tokens = [(T0, A), (T1, B), (T2, C)]
activeSigningTokenId = T1
auth_token = B
```

即使列表已经包含 C，只要尚未启用 T2，旧字段仍广播 B。

### 5.2 新旧接收路径

| 收到的字段 | 新 BE 行为 |
|---|---|
| 只有 `auth_token` | 值变化时 current 移到 last，再更新 current；已有 ID 列表保持不变 |
| 同时携带 `auth_token` 和 `tokens` | 在同一把锁内更新 current/last 并替换列表，两者独立维护 |
| 只有 `tokens` | 替换 ID 列表，不修改 current/last；显式空列表清空 ID 列表 |
| 未携带 `auth_token`、`tokens` | 保持原状；BE 不解释 `active_signing_token_id` |
| 同 epoch、同内容 | 重复安装，幂等成功 |
| 同 epoch、不同的有效快照 | 按处理顺序完整替换，允许暂时回退 |
| 更小 epoch，包括同一 Master 地址 | 拒绝，保留已有 token 状态 |

BE 的发送路径通过线程安全 getter 获取 current，即最后收到的 `auth_token`。原始 token 校验接受 current、last 或 ID 列表中的任意值；ID 查询只读取列表。

BE 不保存“是否已进入快照模式”的标志，也不重复检查 FE 的 active 选择、列表顺序或 ID 复用。重复的 `auth_token` 不推进 last；未携带的字段保持原状。列表淘汰不清除 current/last，因此被移出列表的值若仍是 current 或 last，仍可用于原始 token 校验。只有 `auth_token` 的旧 Master 心跳不会刷新此前的 ID 列表，列表保留到后续显式列表更新。

### 5.3 快照顺序与 Master 检查

接收端在同一个受保护的更新流程中完成：

1. 沿用心跳现有的集群 token、请求参数和 Master 信息检查；不因携带 token 快照而额外要求集群 token 字段必须存在且非空。
2. 校验 epoch：低于已接受 epoch 的请求不能修改 token，包括 Master 地址相同的情况。
3. 按字段是否存在，分别更新 current/last 和 token ID 列表；FE 负责下发内容的有效性。
4. 安装快照后，才返回成功。

心跳中的旧 epoch 检查位于 Master 地址切换、同地址重启的判断之后，且在 HTTP 端口、心跳标志和 token 等后续状态更新之前。保留此前集群信息、backend IP 的处理顺序，不承诺被拒绝的心跳对这些前置步骤没有副作用。

Master epoch 仅由外层 `HeartbeatServer` 保存和检查。`ClusterInfo` 的 token 操作不保存、不读取 epoch，只按收到的 token 字段更新本地状态。

同 epoch 下，BE 不比较快照版本，按取得更新锁后的处理顺序安装有效快照。正常成功路径中，FE 等本轮心跳任务结束后才启动下一轮；超时重连后，旧请求可能仍在 BE 端等待处理。若旧请求晚于新请求执行，active 可以回退，已淘汰的 token 也可以暂时重新出现。后续携带 Master 当前字段的心跳修正 current 和列表；不合并新旧列表，但 last 按 current 的变化独立保留。

更高 epoch 表示新 Master，BE 接受其有效快照并记录新 epoch。之后更小 epoch 的请求一律拒绝，包括地址相同的旧任期请求。新 Master 的状态恢复完整性由 FE 的元数据复制、回放和服务开放顺序保证，BE 不再通过 FE 日志位置检查它。

这是明确接受的可用性取舍：同 epoch 回退期间可能发生认证失败，或暂时接受已淘汰的 token。后续心跳修正依赖通信和请求处理恢复，不承诺固定时间内收敛；更小 epoch 拒绝检查并不能阻止同 epoch 内的回退。Master 本地时间比较仍只决定是否推进轮转。

已有 epoch 不能单独提供密码学身份认证；请求还需通过现有集群认证。掌握共享 token 也不等于拥有 Master 身份。

## 6. 轮转流程

### 6.1 准备新 token

初始 `[T0,T1]`、active=T1。TokenManager 生成 T2 并发布 `[T0,T1,T2]`，active 保持 T1，记录 `tokenChangeTime`。HeartbeatMgr 随本轮响应将该快照提交为 J100，并记住对应位置。

准备阶段不提前淘汰 T0，也不同时生成 T3。FE 通过日志回放得到 T2，BE 通过后续心跳得到 T2。

### 6.2 按 BE 心跳时间、FE 回放位置判断同步

HeartbeatMgr 为当前目标节点维护观测，TokenManager 通过两个最小值查询判断同步是否完成：

```text
minSuccessfulBackendHeartbeatRequestTime > tokenChangeTime
minFrontendReplayedJournalId >= candidateJournalId
```

BE 请求先记录 Master 本地单调时钟，再读取快照，防止旧快照使用较新的时间戳。收到成功响应后记录请求起始时间，不使用响应完成时间；恰好相等时等待下一轮。全部 BE 已升级，因此成功响应表示该请求携带的完整列表已安装，但不能排除之后的重启或同 epoch 迟到请求覆盖。

FE ping 保存实际返回的 replayedJournalId，不能用时间较新的成功 ping 替代日志回放。重启后较新的响应可以报告较小的回放位置，不能沿用旧进程的最大值。

处理响应时，HeartbeatMgr 拒绝旧任期、已移除节点或请求时间不新的观测。最新请求失败时旧确认失效。每轮开始登记当前节点集合，新节点初始为未确认，移除节点不再等待；Master 自身不参与 Follower 回放等待。没有某类目标节点时，该类条件直接满足。

轮转仍由现有 Master 心跳线程每轮调用一次 `advance()`，不增加定时线程。TokenManager 不接收每个节点的回调，不负责 RPC 字段组装或日志写入；HeartbeatMgr 不决定 token 的生成、启用和淘汰策略。

### 6.3 启用及超时

候选列表已持久化后，全部目标满足上述条件，或者自候选发布起达到 `token_rotation_wait_timeout_second`，即可切换 active=T2。默认超时为 60 秒，FE 回放落后或 BE 不可达都允许超时启用，接受它们追上前短暂认证失败。候选未持久化时，即使超时也继续等待。

切换后 Master 的获取接口立即返回 T2；后续 BE 心跳携带 `auth_token=T2`，其他 FE 通过日志更新 active。HeartbeatMgr 将切换状态与本轮节点响应一起提交，例如 J101。无需所有节点同时切换 active，只需正常路径中提前具备 T2 的验证材料。

### 6.4 淘汰旧 token

生成周期沿用 `token_generate_period_hour`，保留数量沿用 `token_queue_size`。准备阶段允许多保留一个候选 token；启用后按容量裁剪最旧项，随本轮心跳日志记录、后续心跳分发。不能删除 active 或尚未启用的候选。

例如容量为 3：稳定 `[T0,T1,T2]`、active=T2，准备为 `[T0,T1,T2,T3]`、active=T2，启用及裁剪后为 `[T1,T2,T3]`、active=T3。

淘汰不承诺即时全局生效；崩溃可能恢复尚未记录的淘汰之前的列表，离线节点也要等待同步。token 没有独立的过期时间。

## 7. 请求获取和验证

### 7.1 保留现有 API 与业务协议

保留 `acquireToken()`、`checkAuthToken(String)` 等现有接口。调用方式无需知道 tokenId。

| 路径 | 处理方式 |
|---|---|
| Master `acquireToken()` | 从同一快照取 active 对应的 token 值 |
| 非 Master FE 的既有 `acquireToken()` | 可以保持当前向 Master 获取的行为，避免强制改变业务路径 |
| Master 验证原始 token | 检查 token 是否属于当前保留列表 |
| 新非 Master FE 验证原始 token | 可本地命中即通过；未命中保留向 Master 校验的路径 |
| 旧 FE 验证原始 token | 保持原有向 Master 校验的行为 |
| 新 BE 验证原始 token | 接受 current、last 或列表中的值；列表与 current/last 分别更新，未携带的字段保持原状 |
| BE 既有发送路径 | 从 getter 获取 active token 值，继续写原来的请求字段 |

向 Master 校验的结果只用于当前认证决策，不把请求携带的 token 自动写入 FE 列表。列表仍由日志决定。

原始 token 在落后 FE 上本地命中，可能延迟感知 Master 的淘汰。这属于最终同步语义；若某接口要求立即撤销，应继续由 Master 权威校验，不能宣称本地命中已经提供即时撤销。

Group Commit、WAL、Routine Load、事务提交等不改为逐请求签名。必要的修改限于线程安全 getter、底层存储和统一校验入口。

### 7.2 签名调用的接入边界

后续确实需要签名的接口发送 `tokenId + signature`，按 ID 取 token 验证。可采用 HMAC-SHA256；参与签名的字节序列应明确覆盖协议版本、目标服务/方法、关键请求字段和请求体摘要，避免同一签名被挪到不同操作使用。

具体接口的规范化编码、重试和防重放规则需随接口定义。本轮管理方案不把 token 轮转当成防重放：一个仍有效 token 的签名请求，可能被原样重放。

- 只有明确支持签名的接收端才使用签名请求。
- 请求声明使用签名后，签名失败直接拒绝，不能再尝试原始 token 认证。
- 未知 tokenId 明确返回认证错误，不因网络落后而跳过验证。
- 不为新 BE 增加“验签失败后自动从请求方学习 token”的路径。

同一 token 仍可通过旧接口作为 bearer 凭据发送，因此新增签名并不意味着 token 从此不再传输，也不意味着所有调用方都能被区分身份。token 传输和元数据存储需要继续沿用相应保护，日志、诊断和指标中不得输出 token 值。

## 8. Master 切换和重启恢复

### 8.1 新版本 Master 之间切换

沿用现有切主时的 fencing、日志回放和服务开放顺序：先从 Image、日志恢复 token，再允许 Master token 获取、轮转和心跳发布使用它。

不从其他 FE、BE 临时搜集 token，也不在每次切主时重新生成一套 token。

| 旧 Master 故障点 | 新 Master 的恢复结果 |
|---|---|
| T2 准备日志未提交 | T2 未启用，继续使用 T1；可能已分发的候选不被业务作为 active 使用 |
| T2 准备日志已提交，启用日志未提交 | `[T0,T1,T2]`，active=T1 |
| T2 启用日志已提交 | `[T0,T1,T2]`，active=T2 |
| 淘汰 T0 的日志已提交 | 恢复不包含 T0 的列表 |

Follower 在切主前内存落后不代表提交日志不存在；成为可服务 Master 前必须回放恢复。切主连续性的保证从新机制提交记录开始成立。

### 8.2 候选 token 和等待状态恢复

如果列表尾部存在位于 active 后面的 T2，说明准备完成但尚未启用：

- 继续使用原 active。
- 不生成 T3，不删除 T2。
- 重新记录本地等待起点、重新分发和等待。
- HeartbeatMgr 重新提交恢复的快照，FE 等待回放到新的 journal ID；BE 等待本任期、起点之后的成功心跳。
- 不恢复旧 Master 的单调时钟数值或节点确认缓存。

如果启用已经提交，则直接恢复 active，不重新轮转。

### 8.3 新集群或首次升级初始化

如果 Image 和日志中存在新状态，必须恢复，不初始化覆盖。

如果不存在新状态，新版本 Master 创建初始列表，并在启动心跳和开放服务前持久化。无需额外设计“全部升级后接管旧 token”的流程。

当前进程若确实持有有效的旧队列，可以在初始化时保留其 token 值并分配 ID；但不能假设新进程拥有已退出旧 Master 的完整队列，也不以恢复这部分历史作为保证。

## 9. 节点启动、超时与并发

### 9.1 不增加全局 ready 依赖

FE 通过 Image、日志获取状态，不依赖 token ping 才能 ready。BE 的 heartbeat 安装依赖现有集群认证，不要求事先持有待安装的轮转 token。

BE 刚重启、尚未收到 token 时，正常心跳仍可执行；需要 token 的业务认证可以失败或由调用方按已有策略重试。不能因为列表为空而放行，也不把整个 BE 全局 ready 绑定到 token。

### 9.2 超时的确切含义

超时只允许 Master 继续启用，不表示所有节点可立即验证新 token。

即使没有超时、所有节点都满足时间条件，FE 仍可能因日志回放落后而暂时没有新 token。时间判断不是 FE 回放完成的证明。

同样，已成功安装的节点也可能在确认后立刻重启。心跳等待降低正常轮转失败概率，不提供节点永不丢失内存状态的保证。

日志提交成功和分发成功不同：前者保证新 Master 能恢复，后者决定接收节点当时能否认证。

### 9.3 写日志失败与 Master 降级

写日志失败时继续保留上一个已发布状态，不将失败候选用于发请求或心跳。

Master 角色变化后，原任期的定时任务、心跳回调不得继续触发 token 变更或推进确认。BE 拒绝已经过期的 epoch，但在尚未观察到新 epoch 前，仍可能接收旧 epoch 请求；共享 token 机制本身不能替代集群 fencing。

## 10. 滚动升级和回滚边界

### 10.1 必须遵守的升级顺序

```text
逐台升级全部 BE，完成后
    → 逐台升级 FE
    → 新版本 Master 接管并使用新机制
    → 后续继续升级剩余 FE
```

不要求新增“所有 FE 升级完成才打开 token 管理”的强制开关；需要保护的是各接口的协议能力，而不是让所有旧请求同时改成签名。

### 10.2 版本组合

| Master / 接收端 | 行为与限制 |
|---|---|
| 旧 Master、新 BE | 新 BE 只收到 `auth_token`，走 legacy current/last 路径 |
| 旧 Master、新非 Master FE | 现有 token 获取、校验继续请求旧 Master，不让本地新结构成为权威 |
| 新 Master、新 BE | 完整快照和 `auth_token` 同时广播，BE 原子安装 |
| 新 Master、旧 FE | 旧 FE 忽略新 JSON 字段；其已有获取、校验 RPC 继续请求新 Master |
| 新 Master、旧 BE | 不属于支持的升级组合；必须先完成全部 BE 升级 |
| 新机制启用后旧 FE 再当选 Master | BE 接收其 `auth_token` 并继续 current/last 轮转；不保证旧 FE 恢复完整历史队列 |

必须先升级全部 BE，因为旧 BE 无法接收准备阶段的新 token。例如准备 T2 时 `auth_token` 仍是 T1，旧 BE 即使心跳成功也只有 T1。实现依赖这一升级前提，不增加能力协商或版本判断。

所有目标 FE 都按 ping 返回的 `replayedJournalId` 等待；对旧 FE，这只能证明日志位置追上，不能证明安装了完整列表。它仍通过既有 Master RPC 使用原始 token，不承担新增签名验证。

### 10.3 不需要第二套 auth token

FE 只维护一份 token 列表和 active。BE 保留兼容的 current/last，同时维护收到的 ID 列表；发送值由 `auth_token` 决定，不从列表或 active ID 重新选择。

旧协议兼容不要求 FE 间 RPC 迁移为签名，也不要求现有导入、事务调用改造。

### 10.4 格式兼容不等于无损回滚

复用 opcode 和增加可选 JSON 字段，是为了避免新增 operation 或 Image 模块造成的读取不兼容。具体目标版本仍需验证实际反序列化行为。

旧程序能读文件，不意味着它理解新状态。旧 Master 可能忽略状态、生成自己的 token，或在重新生成 Image 时丢弃新字段。因此本方案不承诺启用后回滚到旧 Master 的 token 连续性。

## 11. 边界案例

以下时间和 journalId 都是示意值，A、B、C 为 token 值占位符。J100 等编号仅用于说明 FE 日志与快照的对应关系，不随心跳发送给 BE。

### Case 1：正常轮转，节点切换时间不同

初始 `[T0,T1]`、active=T1。Master 提交 J100 加入 T2，所有新节点安装 `[T0,T1,T2]`，active 仍为 T1。Master 随后启用 T2，并随本轮心跳提交 J101。

BE-A 已收到 J101，开始发送 T2；BE-B 尚未收到 J101，仍发送 T1。

**结果：** FE 列表同时保留 T1、T2，两种请求都可验证。BE-B 也已安装 T2，可验证对它发出的 T2 请求。无需所有节点同时切换 active。

### Case 2：旧心跳晚返回

```text
10:00:00  Master 取得旧快照 [T0,T1]，发送 H1
10:00:01  准备 T2 提交并发布，记录 tokenChangeTime
10:00:02  H1 成功返回
```

**结果：** H1 对应的请求快照时间早于变更时间，不能确认 T2 已安装。若使用响应时间判断，就会误判。

下一次 H2 在变更之后获取 `[T0,T1,T2]` 并成功返回，才记为完成。

### Case 3：时间值恰好相等

准备发布与请求获取快照落在相同的时钟读数，均为 100。

**结果：** BE 使用严格大于判断，本轮不满足条件，等待下一次心跳。时间相等不会被当成变更后的请求；FE 独立比较回放位置。

### Case 4：FE ping 成功但日志回放落后

候选 T2 的日志为 J100，FE-A 的成功 ping 返回 J99。

**结果：** 即使 ping 时间较新，也不能正常启用；继续等待 FE-A 返回 J100 或更大位置。若最终按超时兜底启用，FE-A 可暂时落后，原始 token 本地未命中时请求 Master 校验，未来的本地签名验证可能失败直到回放追上。同一候选重复记录为 J101、J102 时，等待目标仍是首次提交的 J100。

### Case 5：某个 BE 超时，仍启用

BE-A 已安装 T2，BE-B 网络不通，只有 `[T0,T1]`。等待超时，Master 提交启用 T2。

**结果：** BE-B 无法验证到达它的 T2 请求，返回认证错误。BE-B 若仍用 T1 请求 FE，只要 T1 未淘汰，FE 仍可接受。网络恢复后完整心跳使 BE-B 追上。

**边界：** 日志保证 T2 不因切主消失，并不能让断网 BE 自动拥有 T2。

### Case 6：同一 Master 的心跳乱序

BE 已安装 J101，active=T2。此前携带 J100、active=T1 的心跳由于排队随后才处理。

**结果：** 若两个心跳属于同一 epoch，BE 安装 J100 对应的快照，active 暂时回退到 T1。后续携带当前快照的心跳将 active 恢复为 T2。这个窗口内可能发生认证失败，属于接受的策略；不声称通过 epoch 避免了同任期乱序。

### Case 7：延迟心跳重新带回被淘汰的 token

BE 已安装 J120：`[T1,T2,T3]`。随后收到 J110：`[T0,T1,T2]`。

**结果：** 若两个心跳属于同一 epoch，J110 对应的快照会完整替换列表：暂时恢复 T0，同时丢失 T3。后续当前快照恢复 `[T1,T2,T3]`，再次删除 T0。期间可能接受已淘汰的 T0，或拒绝 T3 请求；这属于接受的边界。仍不能合并所有收到的 token，否则后续完整快照无法完成淘汰。

### Case 8：Master 地址相同，但 epoch 已变化

同一 FE 地址重启接任，epoch 从 8 增至 9。BE 已接受 epoch=9，随后收到同地址 epoch=8 的旧心跳。

**结果：** 拒绝旧 epoch 的 token 更新。只检查地址是否变化不够。

### Case 9：准备日志未提交，Master 故障

Master 在内存里生成了 T2，但 J100 尚未成功提交就退出。

**结果：** T2 可能已进入内存或被 BE 收到，但从未成为 active。新 Master 继续使用已提交的 T1；不会有业务通过 active 获取未提交的 T2。

### Case 10：准备已提交，启用未提交

J100 已提交并完成同步（或超时），Master 已在内存启用 T2，但 J101 尚未提交便故障。

**结果：** 新 Master 恢复 `[T0,T1,T2]`、active=T1，仍能验证旧 Master 已发出的 T2 请求。重新等待同步后继续启用 T2，不生成 T3，也不因为 active 恢复成 T1 删除 T2。

### Case 11：Follower 内存缺少已启用的 T2

Master 已提交 J101 并使用 T2。Follower 内存仅回放到 J99，看起来只有 `[T0,T1]`，随后它参与切主。

**结果：** 在正常复制、选主保证下，新 Master 先回放提交日志到 J101，再开放相关服务，因此恢复 T2 和 active=T2。不能在回放前直接使用旧内存开始服务。

如果人为强制使用缺失提交日志的副本恢复，则不属于上述保证。

### Case 12：启用日志已提交，Master 随即退出

Master 内存已启用 T2，J101 也已提交，随后发生切主。

**结果：** 新 Master 以日志为准恢复 active=T2，不因部分节点尚未收到新 active 而撤销已提交状态。

### Case 13：提交返回结果不确定

候选日志提交结果不确定时，HeartbeatMgr 不记录其 journal ID，TokenManager 不启用候选。启用日志结果不确定时，T2 的候选记录已经提交。

**结果：** 沿用现有日志错误处理与恢复流程，不立即写反向状态撤销。恢复到 active=T1 或 T2 时均保有 T2 的候选材料；超时和保留策略的边界不变。

### Case 14：BE 安装后响应丢失

BE 已安装 J100，但响应因网络中断丢失，Master 未记录成功。

**结果：** 下一轮重复 J100 幂等安装并返回成功。Master 多等一轮；不需要接收端额外 ACK。即使最终按超时启用，这个 BE 实际上已经具备 T2。

### Case 15：BE 确认安装后重启

BE-A 确认安装 T2 后重启，内存快照丢失。Master 尚未发现重启就启用 T2。

**结果：** 重启后的 BE-A 在下一次有效心跳前可能认证失败；成功确认不能排除随后发生的故障。失败心跳使旧确认失效，下一次成功的完整心跳重新安装状态并替换观测。

不新增 BE 本地 token 持久化，也不把 token 加入全局 ready 条件。

### Case 16：FE 重启后从 Image 恢复，旧日志已清理

Image checkpoint 位于 J200，已经包含 active=T2；J200 之前的日志已清理。

**结果：** 从 Image 恢复 T2，再回放 J200 之后的记录。若 Image 未保存 token，这种情况会丢状态，因此 Image 扩展是必需项。

若另一个 FE 从较老 Image 恢复并接任 Master，HeartbeatMgr 重新记录恢复的快照，用新的提交位置等待其他 FE 回放。BE 不接收或比较这些日志位置。

### Case 17：checkpoint 过程中服务 Master 又轮转了

checkpoint Env 已回放到 J200，服务 Master 已推进到 J210、active=T3。

**结果：** J200 的 Image 必须保存 checkpoint Env 的 token，不能偷取服务 Master 的 T3。否则 Image 声称只包含 J200，却携带了未来状态。

### Case 18：新 FE 落后，但收到携带新 token 的旧格式请求

Master 已启用 T2。FE-A 本地没有 T2，BE 请求仍按旧格式只携带 T2 对应的值 C。

**结果：** 新 FE-A 本地未命中后请求 Master 校验；Master 接受 C，则当前请求可继续。FE-A 不把 C 加入自己的列表，仍等待日志同步。旧 FE 原有校验路径也会请求 Master。

Master 不可达时不能因此放行。签名请求也不能自动套用这个只检查原始 token 的 RPC，因为其验证输入不同。

### Case 19：长任务仍持有已淘汰 token

任务开始时取得 T0，经过多轮轮转后 Master 已淘汰 T0；任务最后提交仍携带 T0。

**结果：** 认证失败。这不是切主丢状态，而是保留策略与任务生命周期不匹配。需要配置足够的保留窗口，或以后单独设计业务刷新机制，本轮不擅自修改事务调用流程。

### Case 20：离线 BE 长时间不接收淘汰

Master 已删除 T0，离线于心跳链路的 BE 仍保存 T0，并且可能仍能收到其他业务连接。

**结果：** 它可能继续接受 T0，直到列表更新且 T0 不再是 current 或 last。没有 token 过期时间，就没有独立于同步的自动撤销上界。若要求强制即时撤销，需要额外隔离或认证策略，本方案不承诺。

### Case 21：违反升级顺序时的新 Master 与旧 BE

准备阶段心跳为 `tokens=[T0,T1,T2]`、active=T1、`auth_token=B`。旧 BE 忽略列表，只看到 B。

**结果：** 旧 BE 没有 T2，但实现不会区分它的能力，变更后的成功心跳仍会满足等待条件。启用后它首次收到 `auth_token=C` 才能安装 C，期间可能认证失败。因此该组合不在支持范围内，必须先完成全部 BE 升级。

### Case 22：混合 FE 版本，新 Master 工作正常

FE-A 已升级并成为 Master，FE-B 仍是旧版 Follower。FE-A 提交新 token 列表，FE-B 忽略新增字段。

**结果：** FE-B 既有 `acquireToken()`、`checkAuthToken()` 仍请求 FE-A，可继续使用原始 token。FE-B 不承担签名验证，也不被当作新列表同步成功的节点。

若 FE-B 再次当选 Master，BE 继续接收其 `auth_token`；旧 FE 不保证恢复新机制持久化的完整历史队列。

### Case 23：首次由旧 Master 切换到新 Master

旧 Master 只在内存持有 `[A,B,C]`，新 Master 没有该完整队列，也没有新的持久化记录。

**结果：** 新 Master 初始化并提交自己的初始列表，再通过心跳分发。无法保证仍持有 A、B、C 的所有旧请求成功；保留 `auth_token` 字段解决的是协议格式兼容，不是凭空恢复旧内存。

不增加单独的队列导出、接管阶段；这项边界按旧机制首次迁移风险处理。

### Case 24：同一个心跳的新旧字段不一致

心跳列表中 T2 对应 C、active=T2，但 `auth_token=B`。

**结果：** BE 使用 B 更新 current/last，使用收到的列表更新 ID 映射，不读取 active ID 或检查两者的一致性。Master 负责从同一快照构造字段。

### Case 25：没有新字段与空列表不是一回事

旧 Master 心跳只携带 B；另一条新协议心跳携带空 `tokens` 并指定 active=T2。

**结果：** 前者只更新 current/last，保留 ID 列表；后者显式清空 ID 列表，未携带 `auth_token` 时 current/last 保持不变。active ID 不参与 BE 更新。

### Case 26：新节点在等待期间加入

正在等待 T2 同步，新增 BE-C。C 尚未收到任何 token。

**结果：** C 加入相关同步集合，收到完整快照后确认；原有超时截止点不无限延长。若到期仍未安装，按超时规则启用，C 在追上前可能失败。签名调用不能因为 C 注册成功就假定它已经支持并安装签名状态。

### Case 27：签名错误不能降级放行

请求同时声明 tokenId=T2、携带错误签名，并附带原始 token C。

**结果：** 按签名请求处理并拒绝，不能签名失败后改用 C 放行。另一个明确使用旧协议的请求仍按旧认证规则处理；接口是否允许旧协议由接口策略决定。

### Case 28：原始 token 被复制使用

调用方持有 C，既可发送旧格式请求，也有能力计算基于 C 的签名。

**结果：** 同一共享 token 不区分调用方身份；即使签名正确，也不能只凭签名认定发送者是 Master。Master 专属操作仍需角色、epoch 和通信认证约束。

## 12. 与 HDFS 的对应关系

对照 Hadoop 3.4.2，Block Token 的 NameNode 管理器使用按 NameNode 索引划分的 key ID 范围；DataNode 接收的 key 会加入已有集合并清理过期项。本方案借鉴提前准备、多 token 共存和按 ID 验证，但使用单一 Master 权威列表、主动淘汰和完整覆盖。[BlockTokenSecretManager 源码](https://github.com/apache/hadoop/blob/rel/release-3.4.2/hadoop-hdfs-project/hadoop-hdfs/src/main/java/org/apache/hadoop/hdfs/security/token/block/BlockTokenSecretManager.java)

DataNode 可以处理来自 Active、Standby NameNode 的 `DNA_ACCESSKEYUPDATE`。这与 Doris 只由当前 Master 通过心跳发布完整权威列表不同，不能照搬成“新 Master 不需要恢复旧 token”。[BPOfferService 源码](https://github.com/apache/hadoop/blob/rel/release-3.4.2/hadoop-hdfs-project/hadoop-hdfs/src/main/java/org/apache/hadoop/hdfs/server/datanode/BPOfferService.java)

HDFS Delegation Token 的 master key 更新走 Edit Log，并执行 `logSync()`。本方案为 FE 认证状态选择持久化恢复，是针对 Doris 接收端角色作出的设计判断，与这种保证切主后状态连续的路径更接近。[FSNamesystem.logUpdateMasterKey 源码](https://github.com/apache/hadoop/blob/rel/release-3.4.2/hadoop-hdfs-project/hadoop-hdfs/src/main/java/org/apache/hadoop/hdfs/server/namenode/FSNamesystem.java#L6463-L6472)

| 维度 | HDFS Block Token 思路 | 本方案 |
|---|---|---|
| 验证材料分发 | DN 接受来自各 NN 的 key 更新 | FE 走日志，BE 接受 Master 心跳 |
| 接收端集合维护 | 合并 key、按有效期清理 | 接受完整列表、按 Master 决定删除 |
| 切主连续性依据 | 多 NN key 分发与 DN 持有 key 的模型 | 已提交元数据状态回放 |
| token 生命周期 | 有效期参与管理 | 不引入 token 时间字段 |
| 旧调用兼容 | 与其客户端协议相关 | 原始 auth token 和签名共享同一列表 |

## 13. 实现改动位置

| 位置 | 计划修改 |
|---|---|
| `TokenManager` | 列表、active ID、Master 串行轮转、获取和验证、恢复入口；不让每个新 FE 独立轮转权威状态 |
| `HbPackage` | 增加可选完整 token 快照字段 |
| `EditLog.logHeartbeat()` | 保留 opcode，返回完成写入后的实际 journal ID，供 FE 同步判断 |
| `HeartbeatMgr` | 保存节点心跳时间和 FE 回放进度，组装 BE 请求；每轮记录 token 快照及响应，并保存快照首次提交位置 |
| `Env` 的切主和 Image 路径 | 先恢复再服务，checkpoint 状态一致性 |
| `MasterInfo` Image JSON | 作为可选 token 状态载体，不改变运行时 token 所有权 |
| `HeartbeatService.thrift` | 保留旧字段编号；新增可选列表、active ID；不发送 token 日志位置 |
| BE `heartbeat_server.cpp` | 集群信息和 epoch 检查，随后更新 `ClusterInfo` 中收到的 token 字段 |
| BE `ClusterInfo` / `ExecEnv` | 线程安全存储、active getter、完整列表本地验证 |
| BE 原始 token 读取点 | 必要时改用 getter，不改导入或事务协议 |

新签名接口的业务接入单独实施，不把它混入现有调用的机械替换。

实际 Thrift 字段使用 `tokens`（16）、`active_signing_token_id`（17），兼容字段仍为 `auth_token`（13）。BE heartbeat 和 FE ping 响应不再携带 token 列表能力字段。`TBackendInfo` 的 13 号字段按 master 的分配保留给 `supports_lance_approx_mode`，不用于 token。BE 的线程安全状态封装在 `runtime/cluster_info.h/.cpp` 中。

## 14. 实现后的验证清单

以下为验证清单，不代表本次已经执行。已增加 FE `catalog/TokenManagerTest`、`system/HeartbeatTokenProgressTest` 和 BE `runtime/cluster_info_test.cpp`，并适配既有 token、心跳和 Routine Load 测试；当前未执行任何构建或测试。

- JSON 新字段缺失、完整、部分缺失、无效 active 的读写行为。
- 目标旧版本读取新增 `HbPackage`、Image 可选字段的行为。
- 候选日志提交前不能启用，超时也不能绕过；首次 active 在服务开放前完成持久化。
- 准备、启用、淘汰三个位置的故障注入与切主恢复。
- Image 保存后清理旧日志，再重启恢复。
- checkpoint 与服务 Master 并发轮转时的状态对应关系。
- BE 同 epoch 迟到快照导致 active 回退、恢复已淘汰 token，以及后续当前快照修正状态；重复、响应丢失、旧 epoch 和同地址重启。
- FE 回放落后、新旧 FE 混合运行及原始 token 校验路径。
- BE 请求先记录时间再读取快照，相等时间、旧请求晚返回不能误确认。
- FE ping 成功但回放位置仍落后时正常等待；同一快照首次 journal 屏障不随重复日志前移；超时允许短暂不同步。
- 节点重启、加入、移除以及超时启用后的预期失败和恢复。
- 先升级 BE、再升级 FE 的实际版本组合。
- Group Commit、WAL、Routine Load、事务提交等旧格式请求保持可用。
- BE HTTP 本地认证仍遵守现有配置，完整列表验证生效。
- current/last 与列表更新、读取均受同一把锁保护；未携带的字段保持原状。
- 日志、错误信息、调试输出不泄露 token 值。

可观测信息限于 active ID、Master epoch、token 数量、等待节点、超时启用次数和认证失败类别，不记录 token 值；journal ID 仅作为 HeartbeatMgr 的 FE 同步运行时信息，不加入 token 的持久化快照或 BE 协议。

## 15. 本地代码参考

- [TokenManager](../fe/fe-core/src/main/java/org/apache/doris/catalog/TokenManager.java)
- [HeartbeatMgr](../fe/fe-core/src/main/java/org/apache/doris/system/HeartbeatMgr.java)
- [HbPackage](../fe/fe-core/src/main/java/org/apache/doris/persist/HbPackage.java)
- [EditLog](../fe/fe-core/src/main/java/org/apache/doris/persist/EditLog.java)
- [OperationType](../fe/fe-core/src/main/java/org/apache/doris/persist/OperationType.java)
- [Env](../fe/fe-core/src/main/java/org/apache/doris/catalog/Env.java)
- [MasterInfo](../fe/fe-core/src/main/java/org/apache/doris/ha/MasterInfo.java)
- [HeartbeatService.thrift](../gensrc/thrift/HeartbeatService.thrift)
- [FrontendService.thrift](../gensrc/thrift/FrontendService.thrift)
- [BE heartbeat_server.cpp](../be/src/agent/heartbeat_server.cpp)
- [BE cluster_info.h](../be/src/runtime/cluster_info.h)
- [BE exec_env.cpp](../be/src/runtime/exec_env.cpp)
- [BE http_handler_with_auth.cpp](../be/src/service/http/http_handler_with_auth.cpp)
