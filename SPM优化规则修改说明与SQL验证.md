# SPM 优化规则修改说明与 SQL 验证

SPM 把创建时选出的 JOIN 顺序和分发方式写入可重新绑定的 SQL。调用者换掉常量后，优化器仍要按本次的值、类型和会话设置生成执行计划。这里逐项解释 Nereids 的 52 个处理场景，包含分析器、辅助类和物理实现，按它们要解决的问题分组。

最容易混淆的是**本次执行中不随行改变**和**以后每次执行都不变**。例如 `WHERE k>0 AND k>1` 在创建时只需要下界 1，但第一次调用就可能把 0 换成 2。估算这一轮的行数可以用 1，保存查询必须保留两项。类似的区别也适用于 NULL、窗口偏移、类型转换和分区选择。

| 阶段 | 需要回答的问题 | 可以做什么 |
|---|---|---|
| 分析与合法性检查 | 这个位置是否允许本次实参 | 在副本里读出实参，原树留下占位符 |
| 冻结捕获 | 改写后换参还能否保持语义 | 保留影响列值、类型、行数和 JOIN 输入的结构，只用对允许的调用都成立的推导 |
| 统计估算 | 创建值会筛掉多少行 | 在临时表达式上做常量折叠、移项和范围合并 |
| 反编译与回放 | 需要交给调用方重新决定什么 | 保存计划 SQL，代入原值后重新绑定，恢复调用方的类型与会话语义 |

### 哪些规则可以直接使用 `isConstant()`

| 动作 | 判断依据 | 例子 |
|---|---|---|
| 原样移动表达式，或确定表达式是否依赖输入行 | `isConstant()`。移动后保留占位符 | [单行子查询内联](#r08)、[COUNT 改写后的投影拆分](#r23)、[MARK JOIN 两端的键](#r35) |
| 获取可供绑定或检查的值 | [先判断恒定再尝试求值](fe/fe-core/src/main/java/org/apache/doris/nereids/util/ExpressionUtils.java#L1609)。折叠器遵循 `foldable()`，只采纳字面量结果 | `ABS(1)` 可以计算，`ABS(_spm_const_var(1))` 保留原表达式 |
| 判断执行时的列表或导入投影是否恒定 | [IN 和 NOT IN 翻译](fe/fe-core/src/main/java/org/apache/doris/nereids/glue/translator/ExpressionTranslator.java#L319)使用已代入的实参。[导入投影](fe/fe-core/src/main/java/org/apache/doris/nereids/trees/plans/logical/LogicalLoadProject.java#L250)不参与 SELECT 基线捕获 | `k IN (1,2)` 的选项都恒定，`k NOT IN (g,2)` 有一项依赖列 |
| 删除参数位置、登记已知值或对未还原的表达式估算 | 仍用 [isUnparameterizedConstant](fe/fe-core/src/main/java/org/apache/doris/nereids/util/ExpressionUtils.java#L1605) 区分普通常量和含占位符的表达式 | `ORDER BY ABS(1),k` 在捕获时保留首个键，避免丢失占位符。普通 SQL 中 `ELEMENT_AT(MAP(1,2),NULL)` 虽不能在 FE 折叠，仍然是可以消除的恒定排序键 |

## 阅读与复现

**验证范围。** 52 个主例中，51 个创建成功、冻结成功，原 SQL 和调用 SQL 的 EXPLAIN 都命中各自创建的 ID。其中包括[第 35 项的常量 IN 子查询](#r35)。第 2 项只验证表流和规则名。28 个补例中，26 个冻结并命中。另两个在创建时被拒绝，见[第 4 项的 VARIANT 检索](#r04)和[第 8 项的嵌套单行投影](#r08)。成功示例中，调用 SQL 关闭 SPM 直接执行与开启 SPM 执行的行值、列名和客户端列类型信息一致。相同 SQL 只展示一次调用。

**怎样看对照。** “如果不处理”依据代码推演省略保护或优化的影响。“对照 SQL”是在同一环境关闭 SPM 后执行的手工改写，用于单独验证某个语义差别。它不代表旧版本一定生成过该 SQL。日期转整数、TIME 转整数、CONCAT 换参和固定下标跨日的补例均在修改前后的 FE 执行过。对于只影响估算、改写机会或代码组织的改动，单独说明影响范围。最终计划能显示保留了什么，不能单凭它判断中间每条规则是否触发。

**怎样看结果。** `[]` 表示零行，`[(NULL)]` 表示一行一列且值为空。字符串带单引号，布尔结果显示为 1、0 或 NULL。每个成功示例的折叠区给出实际 `PLAN_SQL`，只调整空白方便换行。`_spm_const_var` 和 `_spm_const_list` 的第一个参数是占位符 ID。可选的第二个参数是无损转换检查的目标，替换时仍代入调用值。冻结文本中的辅助表名、列名和摘要以本次环境为准。

### 公共数据

以下示例共用一个空测试库。表 a、b、c 和 t 拥有相同的列与三行数据。k 为 NULL 的行用于区分未匹配、补空与三值逻辑。第 2 和第 4 项的专用表单列在对应小节。

```sql
CREATE DATABASE spm_rule_examples_1230;
USE spm_rule_examples_1230;

CREATE TABLE t (k INT, g INT, v INT, s STRING, ts DATETIME, vec ARRAY<FLOAT>)
DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES("replication_num"="1");
INSERT INTO t VALUES
  (1,1,4,'01','2024-01-01 01:00:00',[1.0,2.0]),
  (2,2,NULL,'xyz','2024-01-02 00:00:00',[3.0,2.0]),
  (NULL,1,1,'ab','2024-01-02 00:00:00',[2.0,3.0]);
CREATE TABLE a LIKE t;
CREATE TABLE b LIKE t;
CREATE TABLE c LIKE t;
INSERT INTO a SELECT * FROM t;
INSERT INTO b SELECT * FROM t;
INSERT INTO c SELECT * FROM t;

CREATE TABLE narrow (k TINYINT NOT NULL, v TINYINT NULL)
DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES("replication_num"="1");
INSERT INTO narrow VALUES (1,2),(2,NULL),(3,3);

CREATE TABLE pt (k INT) DUPLICATE KEY(k)
PARTITION BY RANGE(k) (PARTITION p1 VALUES LESS THAN (10), PARTITION p2 VALUES LESS THAN (20))
DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES("replication_num"="1");
INSERT INTO pt VALUES (1),(11);
```

### 基线与调用

每个示例使用独立的 SESSION，避免同一查询的候选互相影响。以下公共设置只列一次。

```sql
USE spm_rule_examples_1230;
SET enable_strict_cast=false;
SET spm_rewrite_timeout_ms=10000;
SET enable_spm_rewrite=true;
```

创建前关闭 SPM 执行基线里的 SELECT，得到“创建值直跑”。对调用 SQL 也先关闭 SPM 执行，再开启 SPM 创建基线。CREATE 本身不取查询结果。创建成功后，用返回的 ID 查询冻结文本，分别对原 SQL 和调用 SQL 执行 EXPLAIN，核对 `SPM baseline hit` 的 ID，再实际取数。以第 1 项为例，ID 随环境变化。

```sql
SHOW BASELINE PLANS WHERE id=4611686018427387904;
EXPLAIN SELECT k,SUM(v) AS total FROM t WHERE g>1 GROUP BY k ORDER BY k;
```

### 按源码文件查找

| 主题 | 规则与辅助类 |
|---|---|
| 规则选择与会话设置 | [01 RuleType](#r01) · [02 NormalizeOlapTableStreamScan](#r02) · [03 EliminateLogicalSelectHint](#r03) |
| 绑定、参数检查与子查询 | [04 ExpressionAnalyzer](#r04) · [05 CheckLegalityAfterRewrite](#r05) · [06 EliminateDistinctConstant](#r06) · [07 NormalizeAggregate](#r07) · [08 SubExprAnalyzer](#r08) · [09 WindowFunctionChecker](#r09) |
| 常量折叠与类型来源 | [10 CaseWhenToIf](#r10) · [11 FoldConstantRuleOnFE](#r11) · [12 FoldConstantRuleOnBE](#r12) · [13 SimplifyCastRule](#r13) · [14 SimplifyTimeFieldFromUnixtime](#r14) |
| 统计估算副本中的表达式改写 | [15 SimplifyComparisonPredicate](#r15) · [16 SimplifyArithmeticComparisonRule](#r16) · [17 SimplifyRange](#r17) · [18 AddMinMax](#r18) · [19 DateFunctionRewrite](#r19) · [20 LikeToEqualRewrite](#r20) · [21 SPMFilterStatistics](#r21) |
| 分组、过滤和窗口 | [22 ConstantPropagation](#r22) · [23 CountLiteralRewrite](#r23) · [24 EliminateAggCaseWhen](#r24) · [25 EliminateFilter](#r25) · [26 EliminateNotNull](#r26) · [27 EliminateOrderByConstant](#r27) · [28 ExtractAndNormalizeWindowExpression](#r28) · [29 ReduceAggregateChildOutputRows](#r29) · [30 SimplifyWindowExpression](#r30) · [31 PushDownAggregation](#r31) |
| 子查询、标记连接与 JOIN 顺序 | [32 BindExpression](#r32) · [33 CollectJoinConstraint](#r33) · [34 ExistsApplyToJoin](#r34) · [35 FindHashConditionForJoin](#r35) · [36 InApplyToJoin](#r36) · [37 LogicalJoinToNestedLoopJoin](#r37) · [38 PushDownFilterThroughJoin](#r38) · [39 PushFilterInsideJoin](#r39) · [40 PushDownJoinOnAssertNumRows](#r40) |
| 非空推导与谓词传播 | [41 EliminateOuterJoin](#r41) · [42 InferJoinNotNull](#r42) · [43 InferPredicateByReplace](#r43) · [44 InferPredicates](#r44) · [45 PullUpPredicates](#r45) · [46 JoinExtractOrFromCaseWhen](#r46) |
| 集合操作、扫描与向量排序 | [47 MergeSetOperations](#r47) · [48 PullUpJoinFromUnionAll](#r48) · [49 PushDownFilterThroughSetOperation](#r49) · [50 PushProjectThroughUnion](#r50) · [51 LogicalOlapScanToPhysicalOlapScan](#r51) · [52 PushDownVectorTopNIntoOlapScan](#r52) |

## 规则选择与会话设置

[SPMOptimizer](fe/fe-core/src/main/java/org/apache/doris/nereids/spm/SPMOptimizer.java) 决定捕获期间能使用的改写。用户指定的规则名称、语句级赋值和优化器临时设置在不同入口生效。

<a id="r01"></a>

### 01. 让冻结 SQL 保留基表依赖

源码 [RuleType.java](fe/fe-core/src/main/java/org/apache/doris/nereids/rules/RuleType.java#L632)

**如果不处理。** 物化视图能加速按 k 汇总，但只在刷新状态、过滤条件和可用对象都满足要求时才能替代基表。如果捕获直接把优化器选中的视图当成查询来源，删除视图就可能让本来只依赖 t 的基线失去可用的访问路径。只列出几个具体改写名还容易漏掉同类规则。

**当前处理。** RuleType 按物化视图规则类别提供统一判断，捕获优化器据此排除这类改写。这里保存的是 t 上的过滤和 SUM。把 g>0 换成 g>1 后只剩 k=2，唯一的 v 为 NULL，故合计也为 NULL。普通回放仍能重新选择适用的访问路径。本例检查冻结依赖，未创建物化视图，也不证明回放使用了视图。

```sql
CREATE SESSION BASELINE PLAN
  "SELECT k,SUM(v) AS total FROM t WHERE g>0 GROUP BY k ORDER BY k";

SELECT k,SUM(v) AS total FROM t WHERE g>0 GROUP BY k ORDER BY k;
SELECT k,SUM(v) AS total FROM t WHERE g>1 GROUP BY k ORDER BY k;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[(NULL, 1), (1, 4), (2, NULL)]`。调用 HIT，返回 `[(2, NULL)]`。

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387904）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:6701fbd6806eeb2 semantics:e44d30cfbb127b45 */
SELECT k, total FROM (SELECT k, sum(v) AS total FROM (SELECT k, v FROM (SELECT *
  FROM internal.spm_rule_examples_1230.t WHERE (g > _spm_const_var(1, 'INT'))) __spm_t_0) __spm_t_1
  GROUP BY k ORDER BY k ASC NULLS FIRST) __spm_t_2 ORDER BY k ASC NULLS FIRST;
```

</details>

<a id="r02"></a>

### 02. 让表流扫描规则能按名称查找

源码 [NormalizeOlapTableStreamScan.java](fe/fe-core/src/main/java/org/apache/doris/nereids/rules/rewrite/NormalizeOlapTableStreamScan.java#L83)

**如果不处理。** 表流快照先要把 changes 解析成可扫描的关系。SESSION 的禁用规则解析会去空格、转成大写，再按枚举名查找。原来枚举中的 `NORMALIZE_OlAP_TABLE_STREAM_SCAN` 混用了大写和小写字母，转成大写后的字符串无法按原拼写匹配，影响的是规则选择。

**当前处理。** 规则枚举和注册点统一使用 NORMALIZE_OLAP_TABLE_STREAM_SCAN。先设置并读回规则名，再清空禁用列表，快照读出源表已有的 (1,1)。枚举匹配依据源码，读回变量只证明赋值成功。扫描和快照取数逻辑不变。

该例需测试环境开启表流和变更日志功能。先写入一行，再建立流。查询快照前恢复规则设置。

```sql
CREATE TABLE st(id BIGINT NOT NULL,v BIGINT) DUPLICATE KEY(id)
DISTRIBUTED BY HASH(id) BUCKETS 1
PROPERTIES("replication_num"="1","changelog.enable"="true","changelog.ttl_seconds"="86400");
INSERT INTO st VALUES (1,1);
CREATE STREAM changes ON TABLE st;
SET disable_nereids_rules='NORMALIZE_OLAP_TABLE_STREAM_SCAN';
SELECT @@disable_nereids_rules; -- NORMALIZE_OLAP_TABLE_STREAM_SCAN
SET disable_nereids_rules='';
SELECT * FROM changes@snapshot(); -- [(1, 1)]
```

<a id="r03"></a>

### 03. 让本次语句的 SET_VAR 生效

源码 [EliminateLogicalSelectHint.java](fe/fe-core/src/main/java/org/apache/doris/nereids/rules/analysis/EliminateLogicalSelectHint.java#L54)

**如果不处理。** 连接时区为 +02:00，基线 SQL 指定 +00:00。如果分析时直接丢弃 HINT，秒数 0 会显示为凌晨 2 点。如果把创建时的赋值写死，调用改为 +08:00 后仍会显示零点。

**当前处理。** 消除 LogicalSelectHint 前通过语句级入口应用赋值，按键尊重捕获期间的临时覆盖。冻结 SELECT 保留 FROM_UNIXTIME 和秒数占位符。回放树使用调用 SQL 的赋值，结果从零点变为 8 点。这条规则负责应用 HINT，哪些 HINT 允许变化由匹配逻辑判断。

```sql
SET time_zone='+02:00';
CREATE SESSION BASELINE PLAN
  "SELECT /*+ SET_VAR(time_zone='+00:00') */ FROM_UNIXTIME(0) AS x";

SELECT /*+ SET_VAR(time_zone='+00:00') */ FROM_UNIXTIME(0) AS x;
SELECT /*+ SET_VAR(time_zone='+08:00') */ FROM_UNIXTIME(0) AS x;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[('1970-01-01 00:00:00')]`。调用 HIT，返回 `[('1970-01-01 08:00:00')]`。

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387905）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:66b2384e04f85029 semantics:e44d30cfbb127b45 */
SELECT from_unixtime(_spm_const_var(1, 'BIGINT')) AS x;
```

</details>

## 绑定、参数检查与子查询

占位符满足 `isConstant()`，但 `foldable()` 和 `isLiteral()` 都为假。检查参数合法性可以临时读取创建值，删除表达式则必须先证明不再需要它。

<a id="r04"></a>

### 04. 在绑定时检查常量参数并保留原表达式

源码 [ExpressionAnalyzer.java](fe/fe-core/src/main/java/org/apache/doris/nereids/rules/analysis/ExpressionAnalyzer.java#L224)

**如果不处理。** NGRAM_SEARCH 要检查分词长度是否合规。占位符在一条语句中保持不变，却不能直接当成整数字面量读取。硬要求节点为 Literal 会拒绝合法的 2，把检查用的 2 写回又会阻止调用改成 3。

**当前处理。** 对需要读取实参的函数用临时副本做合法性检查，绑定树保留两个参数。字符串 ab 与 abc 共享二元片段 ab，三元时没有相同片段，首行分数从约 0.667 变为 0。另一个入口把 AND、OR 中的固定 NULL 通过布尔类型转换路径处理，保留 NULL 的来源。VARIANT 根列的 MATCH 需要具体检索词，仍要求未参数化的常量，不能套用函数检查的放行条件。

```sql
CREATE SESSION BASELINE PLAN
  "SELECT k,NGRAM_SEARCH(s,'abc',2) AS score FROM t ORDER BY k";

SELECT k,NGRAM_SEARCH(s,'abc',2) AS score FROM t ORDER BY k;
SELECT k,NGRAM_SEARCH(s,'abc',3) AS score FROM t ORDER BY k;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[(NULL, 0.6666666666666666), (1, 0.0), (2, 0.0)]`。调用 HIT，返回 `[(NULL, 0.0), (1, 0.0), (2, 0.0)]`。

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387906）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:36c5d21a6dcfeb51 semantics:e44d30cfbb127b45 */
SELECT k, score
  FROM (SELECT k, ngram_search(s, _spm_const_var(1), _spm_const_var(2, 'INT')) AS score
  FROM internal.spm_rule_examples_1230.t ORDER BY k ASC NULLS FIRST) __spm_t_0
  ORDER BY k ASC NULLS FIRST;
```

</details>

#### 布尔运算保留固定 NULL

```sql
CREATE SESSION BASELINE PLAN
  "SELECT k,(k=1 OR NULL) AS p,(k=1 AND NULL) AS q FROM t ORDER BY k";

SELECT k,(k=1 OR NULL) AS p,(k=1 AND NULL) AS q FROM t ORDER BY k;
SELECT k,(k=2 OR NULL) AS p,(k=2 AND NULL) AS q FROM t ORDER BY k;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[(NULL, NULL, NULL), (1, 1, NULL), (2, NULL, 0)]`。调用 HIT，返回 `[(NULL, NULL, NULL), (1, NULL, 0), (2, 1, NULL)]`。

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387954）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:993e83061c8e4598 semantics:e44d30cfbb127b45 */
SELECT k, p, q FROM (SELECT k, ((k = _spm_const_var(1, 'INT'))
  OR _spm_const_var(2)) AS p, ((k = _spm_const_var(3, 'INT')) AND _spm_const_var(4)) AS q
  FROM internal.spm_rule_examples_1230.t ORDER BY k ASC NULLS FIRST) __spm_t_0
  ORDER BY k ASC NULLS FIRST;
```

</details>

#### VARIANT 根列要求具体检索词

```sql
CREATE TABLE docs (
  id INT, doc VARIANT,
  INDEX values_idx(doc) USING INVERTED PROPERTIES("variant_index_scope"="values","parser"="english")
) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
PROPERTIES("replication_num"="1","inverted_index_storage_format"="SNII");
INSERT INTO docs VALUES (1,parse_to_variant('{"s":"red"}'));
```

```sql
CREATE SESSION BASELINE PLAN
  "SELECT id FROM docs WHERE doc MATCH_ANY 'red'";

SET enable_spm_rewrite=false;
SELECT id FROM docs WHERE doc MATCH_ANY 'red';
SELECT id FROM docs WHERE doc MATCH_ANY 'blue';
```

**创建失败，没有基线 ID。** 1105 错误为 `SPM cannot freeze baseline: VARIANT root MATCH requires a constant query expression: _spm_const_var(1, 'red')`。两条普通查询依次返回 `[(1)]` 和 `[]`。

<a id="r05"></a>

### 05. 在改写结束后再次验证窗口偏移

源码 [CheckLegalityAfterRewrite.java](fe/fe-core/src/main/java/org/apache/doris/nereids/rules/expression/CheckLegalityAfterRewrite.java#L30)

**如果不处理。** LAG 的第二个实参在绑定时会对齐为 BIGINT。即使分析阶段通过检查，改写后看到的仍可能是包着占位符的转换表达式。把它当成最终字面量检查会拒绝正常查询，直接把它改成 1 又会锁死行距。

**当前处理。** 在改写后的合法性检查入口还原实参并折叠检查副本。保存的 LAG 仍有 BIGINT 目标。按 k 升序，v 依次为 1、4、NULL。最后一行向前看一行得到 4，向前看两行得到 1，超出窗口的行取默认 NULL。

```sql
CREATE SESSION BASELINE PLAN
  "SELECT k,LAG(v,1) OVER (ORDER BY k) AS prev FROM t ORDER BY k";

SELECT k,LAG(v,1) OVER (ORDER BY k) AS prev FROM t ORDER BY k;
SELECT k,LAG(v,2) OVER (ORDER BY k) AS prev FROM t ORDER BY k;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[(NULL, NULL), (1, 1), (2, 4)]`。调用 HIT，返回 `[(NULL, NULL), (1, NULL), (2, 1)]`。

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387907）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:66b2384e04f85029 semantics:e44d30cfbb127b45 */
SELECT k, prev FROM (SELECT k, prev
  FROM (SELECT k, lag(v, _spm_const_var(1, 'BIGINT'), CAST(NULL AS INT)) OVER (ORDER BY k ASC NULLS FIRST) AS prev
  FROM (SELECT * FROM (SELECT k, v FROM internal.spm_rule_examples_1230.t
  ORDER BY k ASC NULLS FIRST) __spm_t_0 ORDER BY k ASC NULLS FIRST) __spm_t_1) __spm_t_2
  ORDER BY k ASC NULLS FIRST) __spm_t_3 ORDER BY k ASC NULLS FIRST;
```

</details>

<a id="r06"></a>

### 06. DISTINCT 常量投影保留去重语义

源码 [EliminateDistinctConstant.java](fe/fe-core/src/main/java/org/apache/doris/nereids/rules/analysis/EliminateDistinctConstant.java#L43)

**如果不处理。** 非空 t 上 SELECT DISTINCT 1 只返回一行。普通规划可用 LIMIT 1 限制行数。捕获若也补入这个 LIMIT，回放校验会遇到原 SQL 没有的行数限制。如果直接用单行常量替换整条查询，空输入时还会多出一行。

**当前处理。** 遇到带参数的投影时保留去重。本例冻结成先投影占位符 x 再 GROUP BY x。三行输入只产生一行 2。补例把过滤改成 k>2，输入变空后返回零行，说明去重仍依赖输入。

```sql
CREATE SESSION BASELINE PLAN
  "SELECT DISTINCT 1 AS x FROM t";

SELECT DISTINCT 1 AS x FROM t;
SELECT DISTINCT 2 AS x FROM t;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[(1)]`。调用 HIT，返回 `[(2)]`。

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387908）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:66b2384e04f85029 semantics:e44d30cfbb127b45 */
SELECT x FROM (SELECT _spm_const_var(1) AS x FROM internal.spm_rule_examples_1230.t) __spm_t_0
  GROUP BY x;
```

</details>

#### 没有输入行的 DISTINCT

```sql
CREATE SESSION BASELINE PLAN
  "SELECT DISTINCT 1 AS x FROM t WHERE k>0";

SELECT DISTINCT 1 AS x FROM t WHERE k>0;
SELECT DISTINCT 2 AS x FROM t WHERE k>2;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[(1)]`。调用 HIT，返回 `[]`。

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387976）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:90cda562f3bd8020 semantics:e44d30cfbb127b45 */
SELECT x FROM (SELECT _spm_const_var(2) AS x FROM (SELECT * FROM internal.spm_rule_examples_1230.t
  WHERE (k > _spm_const_var(1, 'INT'))) __spm_t_0) __spm_t_1 GROUP BY x;
```

</details>

<a id="r07"></a>

### 07. 分组规范化保留含参数的常量键

源码 [NormalizeAggregate.java](fe/fe-core/src/main/java/org/apache/doris/nereids/rules/analysis/NormalizeAggregate.java#L567)

**如果不处理。** ABS(2) 在每组内恒定，普通分组可以省略。捕获期间仅凭 isConstant 删除这类键，可能让原来由分组键提供的表达式失去绑定位置，尤其在 SELECT 和 GROUP BY 同时引用它时。

**当前处理。** 常量键清理跳过含标量或列表占位符的表达式。这里先在下层计算 ABS，再按 k、x 分组。2 改为 3 后，三组的 x 一起改变，分组行数都仍为 1。与第 22 项不同，这里没有从过滤条件推导出单值列。

```sql
CREATE SESSION BASELINE PLAN
  "SELECT k,ABS(2) AS x,COUNT(*) AS n FROM t GROUP BY k,ABS(2) ORDER BY k";

SELECT k,ABS(2) AS x,COUNT(*) AS n FROM t GROUP BY k,ABS(2) ORDER BY k;
SELECT k,ABS(3) AS x,COUNT(*) AS n FROM t GROUP BY k,ABS(3) ORDER BY k;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[(NULL, 2, 1), (1, 2, 1), (2, 2, 1)]`。调用 HIT，返回 `[(NULL, 3, 1), (1, 3, 1), (2, 3, 1)]`。

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387909）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:558788a26a1e414e semantics:e44d30cfbb127b45 */
SELECT k, x, n FROM (SELECT k, x, count(*) AS n FROM (SELECT k, abs(_spm_const_var(1)) AS x
  FROM internal.spm_rule_examples_1230.t) __spm_t_0 GROUP BY k, x
  ORDER BY k ASC NULLS FIRST) __spm_t_1 ORDER BY k ASC NULLS FIRST;
```

</details>

<a id="r08"></a>

### 08. 保留标量子查询中的参数位置

源码 [SubExprAnalyzer.java](fe/fe-core/src/main/java/org/apache/doris/nereids/rules/analysis/SubExprAnalyzer.java#L188)

**如果不处理。** 对 `k=(SELECT 1)`，如果要求子查询投影完全不含占位符，捕获就要把单行投影变成 `INNER JOIN[BROADCAST]` 的右输入。这个 JOIN 只为提供一个常量。

**当前处理。** 对只有一个别名投影的单行关系，以及单行关系之上的单列投影，检查 `alias.isConstant()`。返回别名下的原表达式，保留占位符，省去上述 JOIN。换参时 `k` 仍与本次调用值比较。一般子查询仍需检查行数，未使用的内层参数也仍需通过占位符完整性校验。

```sql
CREATE SESSION BASELINE PLAN
  "SELECT k FROM t WHERE k=(SELECT 1)";

SELECT k FROM t WHERE k=(SELECT 1);
SELECT k FROM t WHERE k=(SELECT 2);
```

**创建成功，冻结成功。** 原值 HIT，返回 `[(1)]`。调用 HIT，返回 `[(2)]`。

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387913）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:66b2384e04f85029 semantics:e44d30cfbb127b45 */
SELECT k FROM (SELECT * FROM internal.spm_rule_examples_1230.t WHERE (k = _spm_const_var(1, 'INT'))) __spm_t_0;
```

</details>

#### 投影下还有未使用的单行参数

```sql
CREATE SESSION BASELINE PLAN
  "SELECT (SELECT 1 FROM (SELECT 2) s) AS v";

SET enable_spm_rewrite=false;
SELECT (SELECT 1 FROM (SELECT 2) s) AS v;
SELECT (SELECT 3 FROM (SELECT 2) s) AS v;
```

**创建失败，没有基线 ID。** 1105 错误为 `SPM cannot freeze baseline: placeholder substitution failed, remaining=[1], missing=[1], rejected={}`。两条普通查询依次返回 `[(1)]` 和 `[(3)]`。

<a id="r09"></a>

### 09. 窗口函数保留忽略 NULL 的开关和行号

源码 [WindowFunctionChecker.java](fe/fe-core/src/main/java/org/apache/doris/nereids/rules/analysis/WindowFunctionChecker.java#L322)

**如果不处理。** 按 k 降序时第一行 v 是 NULL。FIRST_VALUE 的 FALSE 与省略开关在创建时效果相同。如果按创建值删掉开关，后来即使请求跳过 NULL，也会一直读到第一行的 NULL。提前改写窗口边界也可能使后续行看不到首个非空值。

**当前处理。** 在副本上校验开关。窗口规则只在第二个参数本身等于布尔字面量 FALSE 时才移除它并继续简化窗口。TRUE 和占位符都保留两个参数与原窗口，规则无需识别占位符类。主例保留截止当前行的窗口，TRUE 时后两行都看到 4。LAST_VALUE 同样保留可换开关，NTH_VALUE 在副本检查行号。补例将行号从 1 改为 2，首行还没有第二个值，所以返回 NULL。

```sql
CREATE SESSION BASELINE PLAN
  "SELECT k,FIRST_VALUE(v,FALSE) OVER (ORDER BY k DESC) AS x FROM t ORDER BY k DESC";

SELECT k,FIRST_VALUE(v,FALSE) OVER (ORDER BY k DESC) AS x FROM t ORDER BY k DESC;
SELECT k,FIRST_VALUE(v,TRUE) OVER (ORDER BY k DESC) AS x FROM t ORDER BY k DESC;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[(2, NULL), (1, NULL), (NULL, NULL)]`。调用 HIT，返回 `[(2, NULL), (1, 4), (NULL, 4)]`。

**对照 SQL**

```sql
SET enable_spm_rewrite=false;
SELECT k,FIRST_VALUE(v) OVER (ORDER BY k DESC) AS x FROM t ORDER BY k DESC;
-- 返回 [(2, NULL), (1, NULL), (NULL, NULL)]
```

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387911）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:3909654455f2d32a semantics:e44d30cfbb127b45 */
SELECT k, x FROM (SELECT k, x
  FROM (SELECT k, first_value(v, _spm_const_var(1)) OVER (ORDER BY k DESC NULLS LAST RANGE BETWEEN UNBOUNDED PRECEDING
  AND CURRENT ROW) AS x FROM (SELECT * FROM (SELECT k, v FROM internal.spm_rule_examples_1230.t
  ORDER BY k DESC NULLS LAST) __spm_t_0 ORDER BY k DESC NULLS LAST) __spm_t_1) __spm_t_2
  ORDER BY k DESC NULLS LAST) __spm_t_3 ORDER BY k DESC NULLS LAST;
```

</details>

#### LAST_VALUE 与 NTH_VALUE

```sql
CREATE SESSION BASELINE PLAN
  "SELECT k,LAST_VALUE(v,FALSE) OVER (ORDER BY k) AS x,NTH_VALUE(v,1) OVER (ORDER BY k) AS y FROM t ORDER BY k";

SELECT k,LAST_VALUE(v,FALSE) OVER (ORDER BY k) AS x,NTH_VALUE(v,1) OVER (ORDER BY k) AS y FROM t
  ORDER BY k;
SELECT k,LAST_VALUE(v,TRUE) OVER (ORDER BY k) AS x,NTH_VALUE(v,2) OVER (ORDER BY k) AS y FROM t
  ORDER BY k;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[(NULL, 1, 1), (1, 4, 1), (2, NULL, 1)]`。调用 HIT，返回 `[(NULL, 1, NULL), (1, 4, 4), (2, 4, 4)]`。

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387955）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:b2ae3677e967ef8f semantics:e44d30cfbb127b45 */
SELECT k, x, y FROM (SELECT k, x, y
  FROM (SELECT k, last_value(v, _spm_const_var(1)) OVER (ORDER BY k ASC NULLS FIRST RANGE BETWEEN UNBOUNDED PRECEDING
  AND CURRENT ROW) AS x, nth_value(v, _spm_const_var(2, 'BIGINT')) OVER (ORDER BY k ASC NULLS FIRST RANGE BETWEEN UNBOUNDED PRECEDING
  AND CURRENT ROW) AS y FROM (SELECT * FROM (SELECT k, v FROM internal.spm_rule_examples_1230.t
  ORDER BY k ASC NULLS FIRST) __spm_t_0 ORDER BY k ASC NULLS FIRST) __spm_t_1) __spm_t_2
  ORDER BY k ASC NULLS FIRST) __spm_t_3 ORDER BY k ASC NULLS FIRST;
```

</details>

## 常量折叠与类型来源

显式 CAST 表达用户要求的转换。隐式对齐只服务于本轮绑定，需要保留原操作数供回放重新选择公共类型。两者在冻结 SQL 中的处理不同。

<a id="r10"></a>

### 10. CASE 改成 IF 时保留缺省 ELSE 的来源

源码 [CaseWhenToIf.java](fe/fe-core/src/main/java/org/apache/doris/nereids/rules/expression/rules/CaseWhenToIf.java#L58)

**如果不处理。** 创建时 THEN 1 的类型是 TINYINT。如果把缺省 ELSE 固化为 CAST(NULL AS TINYINT)，换成 0.25 后，IF 需要兼容 TINYINT 的 3 位整数和 DECIMAL 的 2 位小数，得到 DECIMAL(5,2)。尽管显示值都是 0.25，上层表达式接到的类型已经改变。

**当前处理。** 单分支 CASE 改为 IF 时从裸 NULL 构造缺省分支，保留其隐式对齐来源。冻结文本的第三项为 NULL。换参后 NULL 跟随另一个分支，直跑和命中均为 DECIMAL(2,2)。对照 SQL 主动指定类型，得到 DECIMAL(5,2)。两条查询的 `EXPLAIN VERBOSE` 分别显示 `type=decimalv3(2,2)` 和 `type=decimalv3(5,2)`。用户写出的显式 CAST 仍须保留。

```sql
CREATE SESSION BASELINE PLAN
  "SELECT k,CASE WHEN k=1 THEN 1 END AS x FROM t ORDER BY k";

SELECT k,CASE WHEN k=1 THEN 1 END AS x FROM t ORDER BY k;
SELECT k,CASE WHEN k=1 THEN 0.25 END AS x FROM t ORDER BY k;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[(NULL, NULL), (1, 1), (2, NULL)]`。调用 HIT，返回 `[(NULL, NULL), (1, 0.25), (2, NULL)]`。

**对照 SQL**

```sql
SET enable_spm_rewrite=false;
SELECT k,IF(k=1,0.25,CAST(NULL AS TINYINT)) AS x FROM t ORDER BY k;
-- 返回 [(NULL, NULL), (1, 0.25), (2, NULL)]
```

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387912）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:6ff95fa0dc49a1f7 semantics:e44d30cfbb127b45 */
SELECT k, x FROM (SELECT k, if((k = _spm_const_var(1, 'INT')), _spm_const_var(2), NULL) AS x
  FROM internal.spm_rule_examples_1230.t ORDER BY k ASC NULLS FIRST) __spm_t_0
  ORDER BY k ASC NULLS FIRST;
```

</details>

<a id="r11"></a>

### 11. FE 常量折叠保留类型来源、分支和会话信息

源码 [FoldConstantRuleOnFE.java](fe/fe-core/src/main/java/org/apache/doris/nereids/rules/expression/rules/FoldConstantRuleOnFE.java#L391)

**如果不处理。** PI() 转成字符串后长度是 INT 17。创建值 1e40 让比较按 DOUBLE 对齐。如果把右侧连同隐式转换一起折叠，留下 DOUBLE 17，调用值 16.999999999999999999 也会舍入到 17，原本成立的小于比较变为假。

**当前处理。** 允许 LENGTH 求值得到 17，保护其外层隐式对齐。反编译去掉 DOUBLE，用 CAST(17 AS INT) 表达原类型。回放再与精确小数比较，结果为真。另两类保护分别保留条件分支和依赖调用环境的函数，防止改变公共类型、提前求值未选分支或复用另一会话的结果。

```sql
CREATE SESSION BASELINE PLAN
  "SELECT 1e40 < LENGTH(CAST(PI() AS STRING)) AS ok";

SELECT 1e40 < LENGTH(CAST(PI() AS STRING)) AS ok;
SELECT 16.999999999999999999 < LENGTH(CAST(PI() AS STRING)) AS ok;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[(0)]`。调用 HIT，返回 `[(1)]`。

**对照 SQL**

```sql
SET enable_spm_rewrite=false;
SELECT 16.999999999999999999 < CAST(17 AS DOUBLE) AS ok;
-- 返回 [(0)]
```

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387913）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:6701fbd6806eeb2 semantics:e44d30cfbb127b45 */
SELECT (_spm_const_var(1) < CAST(17 AS INT)) AS ok;
```

</details>

#### 固定小数位中的整数转换

SPM 在创建和命中时都排除严格转换模式。固定的数值、布尔值、字符串、JSON、VARIANT 或 TIME 转整数时，转换可能失败这一点本身不会阻止冻结。没有其他类型保护时，FE 可以直接求值，包括把溢出转换成带目标类型的 NULL。输入中的时区依赖仍逐层检查。

```sql
CREATE SESSION BASELINE PLAN
  "SELECT ROUND(1.258,CAST(1.0 AS INT)) AS v";

SELECT ROUND(1.258,CAST(1.0 AS INT)) AS v; -- HIT，1.3
SELECT ROUND(2.456,CAST(1.0 AS INT)) AS v; -- HIT，2.5
SELECT ROUND(1.258,CAST(2.0 AS INT)) AS v; -- MISS，1.26
```

**创建成功，冻结成功。** 实际 `PLAN_SQL` 如下。

```sql
/* SPM_FREEZE_V1 */ /* roles:66b2384e04f85029 semantics:e44d30cfbb127b45 */
SELECT round(_spm_const_var(1), CAST(1 AS INT)) AS v;
```

第一个参数可以换值。第二个参数决定结果的小数位，整棵表达式固定。捕获时 `1.0` 转成整数 1，反编译用 `CAST(1 AS INT)` 保留类型。匹配仍按基线 SQL 的第二个参数检查，改成 `2.0` 就要执行调用方原 SQL。

#### 固定日期转整数

**处理策略。** [原生 CAST 检查](fe/fe-core/src/main/java/org/apache/doris/nereids/trees/expressions/Cast.java#L416)与 [BE 的日期转换](be/src/exprs/function/cast/cast_to_basic_number_common.h#L264)使用相同的类型范围。DATE、DATEV2 的年月日编码最多 8 位，能放进 INT、BIGINT、LARGEINT。DATETIME、DATETIMEV2、TIMESTAMP_NS 的编码到秒为止，最多 14 位，能放进 BIGINT、LARGEINT。SPM 可以让普通规则计算这些转换，仍会检查输入是否依赖时区。

**解决的问题。** ELEMENT_AT 的第二个参数固定，日期不会变成占位符。修改前，DATE 转 LARGEINT 被归入可能失败的转换，下面的 CREATE 报 `capture resolved a session-dependent expression`。这里用日期的日部分做下标，便于看出换参数组和改变下标的区别。

```sql
CREATE SESSION BASELINE PLAN
  "SELECT element_at([11,22],CAST(DATE '2024-01-01' AS LARGEINT) % 100) AS v";
-- 创建成功，冻结成功。实际 PLAN_SQL
/* SPM_FREEZE_V1 */ /* roles:bc061bd4c8c6f8f3 semantics:e44d30cfbb127b45 */
SELECT element_at(_spm_const_var(1), CAST((CAST(20240101 AS LARGEINT) % 100) AS LARGEINT)) AS v;

SELECT element_at([11,22],CAST(DATE '2024-01-01' AS LARGEINT) % 100) AS v; -- HIT，11
SELECT element_at([33,44],CAST(DATE '2024-01-01' AS LARGEINT) % 100) AS v; -- HIT，33
SELECT element_at([11,22],CAST(DATE '2024-01-02' AS LARGEINT) % 100) AS v; -- MISS，22
```

日期已求值为 20240101，冻结 SQL 保留其 LARGEINT 类型和取余运算。换数组时下标仍为 1。修改固定日期后执行原 SQL，下标为 2。这里允许普通折叠，不改变显式 CAST 的类型语义、占位符的无损检查或对时区转换的保护。

#### TIME 转整数与冻结 SQL 的精度

**处理策略。** [BE 将 TIME 转为微秒数](be/src/exprs/function/cast/cast_to_basic_number_common.h#L272)。[FE 的 CAST 判定](fe/fe-core/src/main/java/org/apache/doris/nereids/trees/expressions/Cast.java#L421)允许非空 TIME 安全地转 BIGINT 或 LARGEINT。INT 仍可能溢出，例如一小时有 3,600,000,000 微秒。字符串或整数转 TIME、JSON、VARIANT 也沿用普通求值规则。这里输入是占位符，两个显式 CAST 都留在冻结文本中。

**解决的问题。** 修改前，直接执行得到 1123456，但冻结 SQL 中的内部类型名 `TIMEV2(6)` 无法重新解析，CREATE 失败。[反编译输出 TIME(6)](fe/fe-core/src/main/java/org/apache/doris/nereids/spm/builder/SPMExprSqlBuilder.java#L1015) 后，换参能命中同一基线，六位小数秒仍参与计算。

```sql
CREATE SESSION BASELINE PLAN
  "SELECT CAST(CAST('00:00:01.123456' AS TIME(6)) AS BIGINT) AS v";
-- 创建成功，冻结成功。实际 PLAN_SQL
/* SPM_FREEZE_V1 */ /* roles:4c23f439bfb25bdd semantics:e44d30cfbb127b45 */
SELECT CAST(CAST(_spm_const_var(1) AS TIME(6)) AS BIGINT) AS v;

SELECT CAST(CAST('00:00:01.123456' AS TIME(6)) AS BIGINT) AS v; -- HIT，1123456
SELECT CAST(CAST('00:00:02.123456' AS TIME(6)) AS BIGINT) AS v; -- HIT，2123456
```

#### 固定下标跨日与普通投影换参

**处理策略。** [参数化](fe/fe-core/src/main/java/org/apache/doris/nereids/spm/placeholder/SPMPlaceholderBuilder.java#L674)沿用所在位置的规则。投影中的 CONCAT 参数可以换值，数组下标固定。[FE 和 BE 的折叠保护](fe/fe-core/src/main/java/org/apache/doris/nereids/spm/SPMContextFunctions.java#L487)保留固定输入中跨 TIMESTAMPTZ 边界或从字符串转 DATETIME、DATETIMEV2、TIMESTAMP_NS 的受支持转换。CAST 和 TRY_CAST 分别保留。固定秒数也可来自 `4 DIV 2`、`5%2` 或受支持的 `ABS(1)`，外层时间函数仍在调用时求值。

**普通投影。** 整体固定转换表达式会使修改秒数的查询 MISS。保留 CONCAT 并给两个字符串分配占位符后，修改秒数、切换时区仍可命中。

```sql
SET time_zone='+00:00';
CREATE SESSION BASELINE PLAN
  "SELECT CAST(CAST(CONCAT('2024-01-01',' 00:00:00+00:00') AS TIMESTAMPTZ) AS DATETIME) AS v";
-- 创建成功，冻结成功。实际 PLAN_SQL
/* SPM_FREEZE_V1 */ /* roles:d80bd11f2c697ecb semantics:e44d30cfbb127b45 */ SELECT CAST(CAST(concat(_spm_const_var(1), _spm_const_var(2)) AS TIMESTAMPTZ(0)) AS DATETIMEV2(0)) AS v;

SET time_zone='+01:00';
SELECT CAST(CAST(CONCAT('2024-01-01',' 00:00:01+00:00') AS TIMESTAMPTZ) AS DATETIME) AS v; -- HIT，2024-01-01 01:00:01
```

**固定输入能否折叠，取决于哪一层读取 SESSION。** FE 与 BE 共用 [`shouldPreserve`](fe/fe-core/src/main/java/org/apache/doris/nereids/spm/SPMContextFunctions.java#L487)。带保护标志的 CAST 必须保留到反编译。捕获时还保留依赖时区的转换和已确认的上下文函数。固定的字符串拼接和 UUID 构造可以参与普通折叠，校验时对两边的实参使用同一套 FE 求值逻辑。可换参的投影仍由占位符阻止折叠。

**固定字符串。** `length(concat('a','b'))` 可以直接算出下标 2。数组允许换值，固定下标的输入仍需相同。

```sql
CREATE SESSION BASELINE PLAN "SELECT element_at([11,22],length(concat('a','b'))) AS v";
-- 创建成功，冻结成功。PLAN_SQL
/* SPM_FREEZE_V1 */ /* roles:bc061bd4c8c6f8f3 semantics:e44d30cfbb127b45 */ SELECT element_at(_spm_const_var(1), CAST(CAST(2 AS INT) AS INT)) AS v;

SELECT element_at([33,44],length(concat('a','b'))) AS v;  -- HIT，44
SELECT element_at([11,22],length(concat('a','bb'))) AS v; -- MISS，NULL
```

**本地时间。** `CONCAT('2024-01-01',' 23:00:00')` 与折叠后的字符串都不带偏移量。[核对上下文调用](fe/fe-core/src/main/java/org/apache/doris/nereids/spm/SPMContextFunctions.java#L450)时，两种写法按相同的本地时间文本识别。CAST 和 TRY_CAST 仍保留，避免把拼接前后调用计数的差异误判为转换丢失。

```sql
SET time_zone='+00:00';
CREATE SESSION BASELINE PLAN "SELECT element_at([11,22],day(CAST(concat('2024-01-01',' 23:00:00') as DATETIME))) AS v";
-- 创建成功，冻结成功。PLAN_SQL
/* SPM_FREEZE_V1 */ /* roles:bc061bd4c8c6f8f3 semantics:e44d30cfbb127b45 */ SELECT element_at(_spm_const_var(1), CAST(dayofmonth(CAST('2024-01-01 23:00:00' AS DATETIMEV2(0))) AS TINYINT)) AS v;

SELECT element_at([11,22],day(CAST(concat('2024-01-01',' 23:00:00') as DATETIME))) AS v; -- HIT，11
SET time_zone='+01:00';
SELECT element_at([11,22],day(CAST(concat('2024-01-01',' 23:00:00') as DATETIME))) AS v; -- HIT，11
```

**带偏移量的日期。** 拼接后的文本固定。时区从零时区改到东一区后，当地日期由 1 月 1 日变为 1 月 2 日。

```sql
SET time_zone='+00:00';
CREATE SESSION BASELINE PLAN "SELECT element_at([11,22],day(cast(concat('2024-01-01',' 23:00:00+00:00') as datetime))) AS v";
-- 创建成功，冻结成功。PLAN_SQL
/* SPM_FREEZE_V1 */ /* roles:bc061bd4c8c6f8f3 semantics:e44d30cfbb127b45 */ SELECT element_at(_spm_const_var(1), CAST(dayofmonth(CAST('2024-01-01 23:00:00+00:00' AS DATETIMEV2(0))) AS TINYINT)) AS v;

SELECT element_at([11,22],day(cast(concat('2024-01-01',' 23:00:00+00:00') as datetime))) AS v; -- HIT，11
SET time_zone='+01:00';
SELECT element_at([11,22],day(cast(concat('2024-01-01',' 23:00:00+00:00') as datetime))) AS v; -- HIT，22
```

**UUID。** UUID 本身固定，`uuid_v7_to_datetime` 按调用时区返回当地时间。小时由 0 变为 1，加一后下标由 1 变为 2。

```sql
SET time_zone='+00:00';
CREATE SESSION BASELINE PLAN "SELECT element_at([11,22],hour(uuid_v7_to_datetime(to_uuid_or_zero('00000000-0000-7000-8000-000000000000')))+1) AS v";
-- 创建成功，冻结成功。PLAN_SQL
/* SPM_FREEZE_V1 */ /* roles:bc061bd4c8c6f8f3 semantics:e44d30cfbb127b45 */ SELECT element_at(_spm_const_var(1), CAST((hour(uuid_v7_to_datetime(CAST('00000000-0000-7000-8000-000000000000' AS UUID))) + 1) AS SMALLINT)) AS v;

SELECT element_at([11,22],hour(uuid_v7_to_datetime(to_uuid_or_zero('00000000-0000-7000-8000-000000000000')))+1) AS v; -- HIT，11
SET time_zone='+01:00';
SELECT element_at([11,22],hour(uuid_v7_to_datetime(to_uuid_or_zero('00000000-0000-7000-8000-000000000000')))+1) AS v; -- HIT，22
```

**DECIMAL 数组。** `ARRAY_SUM` 在绑定时拓宽元素类型。通用隐式 CAST 保护保留原数组，反编译时移除累加器使用的转换。调用时重算精度。两次结果都取到 11，检查冻结文本还能确认没有把创建时的 38 位精度写死。

```sql
SET time_zone='+00:00';
SET enable_decimal256=false;
CREATE SESSION BASELINE PLAN "SELECT element_at([11,22],cast(array_sum([1.2]) as int)) AS v";
-- 创建成功，冻结成功。PLAN_SQL
/* SPM_FREEZE_V1 */ /* roles:bc061bd4c8c6f8f3 semantics:e44d30cfbb127b45 */ SELECT element_at(_spm_const_var(1), CAST(array_sum(CAST(array(CAST('1.2' AS DECIMALV3(2, 1))) AS ARRAY<DECIMALV3(2, 1)>)) AS INT)) AS v;

SET enable_decimal256=true;
SELECT element_at([11,22],cast(array_sum([1.2]) as int)) AS v; -- HIT，11
SET enable_decimal256=false;
```

**固定下标中的 TRY_CAST。** 若直接折叠成创建时的日期，东一区会误取第 1 项 11。保留转换后，调用时日期从 1 月 1 日变为 1 月 2 日，正确取到 22。修改固定时间文本则按原 SQL 执行。

```sql
SET time_zone='+00:00';
CREATE SESSION BASELINE PLAN
  "SELECT element_at([11,22],DAY(TRY_CAST('2024-01-01 23:00:00+00:00' AS TIMESTAMP_NS))) AS v";
-- 创建成功，冻结成功。实际 PLAN_SQL
/* SPM_FREEZE_V1 */ /* roles:bc061bd4c8c6f8f3 semantics:e44d30cfbb127b45 */ SELECT element_at(_spm_const_var(1), CAST(dayofmonth(TRY_CAST('2024-01-01 23:00:00+00:00' AS timestamp_ns)) AS TINYINT)) AS v;

SET time_zone='+01:00';
SELECT element_at([11,22],DAY(TRY_CAST('2024-01-01 23:00:00+00:00' AS TIMESTAMP_NS))) AS v; -- HIT，22
SELECT element_at([11,22],DAY(TRY_CAST('2024-01-01 22:00:00+00:00' AS TIMESTAMP_NS))) AS v; -- MISS，11
```

#### IF、COALESCE 与 NVL 的共同类型

```sql
CREATE SESSION BASELINE PLAN
  "SELECT IF(1<2,3,4.50) AS i,COALESCE(1,2.50) AS c,NVL(1,2.50) AS n";

SELECT IF(1<2,3,4.50) AS i,COALESCE(1,2.50) AS c,NVL(1,2.50) AS n;
SELECT IF(2<1,3,4.50) AS i,COALESCE(1,2.50) AS c,NVL(1,2.50) AS n;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[(3.00, 1.00, 1.00)]`。调用 HIT，返回 `[(4.50, 1.00, 1.00)]`。

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387957）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:2f1b9dfe88fc266e semantics:e44d30cfbb127b45 */
SELECT if((_spm_const_var(1) < _spm_const_var(2)), _spm_const_var(3, 'DECIMALV3(5, 2)'), _spm_const_var(4, 'DECIMALV3(5, 2)')) AS i, coalesce(_spm_const_var(5, 'DECIMALV3(3, 2)'), _spm_const_var(6)) AS c, ifnull(_spm_const_var(7, 'DECIMALV3(3, 2)'), _spm_const_var(8)) AS n;
```

</details>

#### 同一日期在两种语言下的名称

```sql
SET lc_time_names='en_US';
CREATE SESSION BASELINE PLAN
  "SELECT DAYNAME(DATE '2024-01-01') AS d";

SET lc_time_names='fr_FR';
SELECT DAYNAME(DATE '2024-01-01') AS d;
```

**创建成功，冻结成功。** 创建环境直跑 `[('Monday')]`。更改 SESSION 后同一 SQL 命中，返回 `[('lundi')]`。

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387958）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:df1e486533755298 semantics:e44d30cfbb127b45 */
SELECT dayname(_spm_const_var(1)) AS d;
```

</details>

同一原则也用于 `CASE` 和短路条件。保留分支时不能抢先计算未选中的表达式。`DATABASE()`、`CURRENT_CATALOG()`、`CURRENT_USER()`、`USER()`、`SESSION_USER()`、`CONNECTION_ID()`、`LAST_QUERY_ID()` 和 `VERSION()` 保留到调用环境求值。涉及时区的时间类型转换也不能提前固定。NULL 传播判断还供第 41 项的拒空推导复用。

<a id="r12"></a>

### 12. BE 折叠同时保护占位符和包含它的子树

源码 [FoldConstantRuleOnBE.java](fe/fe-core/src/main/java/org/apache/doris/nereids/rules/expression/rules/FoldConstantRuleOnBE.java#L185)

**如果不处理。** 只跳过占位符节点仍不够。若把整个 ABS(-2) 送去求值，替换为 2 后就没有位置接收 -3。反过来，若下钻到 IN 列表内部，可能把创建时的两项当成独立常量处理，丢失整个列表能变长的语义。

**当前处理。** 收集待折叠表达式和回填结果时都识别占位符边界，包含参数的父表达式也不能整体替换。受保护的 CAST、条件结构和会话函数同样留待回放。本例开启 BE 折叠后仍保留 ABS 和单个列表占位符，三项列表只命中 k=2，该行 x=3。开关本身不证明有表达式实际发往 BE。

```sql
SET enable_fold_constant_by_be=true;
CREATE SESSION BASELINE PLAN
  "SELECT k,ABS(-2) AS x FROM t WHERE k IN (1,2) ORDER BY k";

SELECT k,ABS(-2) AS x FROM t WHERE k IN (1,2) ORDER BY k;
SELECT k,ABS(-3) AS x FROM t WHERE k IN (2,3,4) ORDER BY k;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[(1, 2), (2, 2)]`。调用 HIT，返回 `[(2, 3)]`。

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387914）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:d479c19cd2061e8 semantics:e44d30cfbb127b45 */
SELECT k, x FROM (SELECT k, abs(_spm_const_var(2)) AS x FROM (SELECT *
  FROM internal.spm_rule_examples_1230.t WHERE k IN (_spm_const_list(1, 'INT'))) __spm_t_0
  ORDER BY k ASC NULLS FIRST) __spm_t_1 ORDER BY k ASC NULLS FIRST;
```

</details>

<a id="r13"></a>

### 13. 保留用户写出的同类型 CAST

源码 [SimplifyCastRule.java](fe/fe-core/src/main/java/org/apache/doris/nereids/rules/expression/rules/SimplifyCastRule.java#L71)

**如果不处理。** 子查询的 1 本身是 TINYINT，外层转换看似多余。若删去 CAST，把 1 改成 128 后直接输出的就是 SMALLINT 128。显式要求的 TINYINT 容纳不了 128，在本例的非严格模式下应得到 NULL。

**当前处理。** 捕获时保留显式转换，即使中间隔着派生列 x。还要保留第 11 项中记录来源的隐式转换，直到反编译再剥离。规则入口的保护也覆盖直接调用化简函数的路径。本例的冻结文本仍有显式 AS TINYINT，返回列类型保持 TINYINT。

```sql
CREATE SESSION BASELINE PLAN
  "SELECT CAST(x AS TINYINT) AS n FROM (SELECT 1 AS x) t";

SELECT CAST(x AS TINYINT) AS n FROM (SELECT 1 AS x) t;
SELECT CAST(x AS TINYINT) AS n FROM (SELECT 128 AS x) t;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[(1)]`。调用 HIT，返回 `[(NULL)]`。

**对照 SQL**

```sql
SET enable_spm_rewrite=false;
SELECT x AS n FROM (SELECT 128 AS x) t;
-- 返回 [(128)]
```

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387915）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:66b2384e04f85029 semantics:e44d30cfbb127b45 */
SELECT CAST(_spm_const_var(1) AS TINYINT) AS n;
```

</details>

<a id="r14"></a>

### 14. 保留 FROM_UNIXTIME 的时区语义

源码 [SimplifyTimeFieldFromUnixtime.java](fe/fe-core/src/main/java/org/apache/doris/nereids/rules/expression/rules/SimplifyTimeFieldFromUnixtime.java#L76)

**如果不处理。** 将 `MINUTE(FROM_UNIXTIME(0))` 写成 `minute_from_unixtime(0)`，会直接从 UTC 秒数求分钟。在 `+05:30`，本地时间是 05:30:00，直接使用专用函数会返回 0，正确值为 30。占位符能阻止常量折叠，仍可能发生函数替换。

**当前处理。** 冻结阶段始终保留取分钟的两层调用。普通规划和回放时，时区从 1970 年起的所有偏移都必须是整小时，才能使用专用函数。这项检查覆盖历史切换和周期性切换。`hour_from_unixtime` 自身按时区取小时，可以保留。补例中固定的秒数仍按调用时区求值。

```sql
SET time_zone='+00:00';
CREATE SESSION BASELINE PLAN
  "SELECT HOUR(FROM_UNIXTIME(0)) AS h,MINUTE(FROM_UNIXTIME(0)) AS m";

SET time_zone='+05:30';
SELECT HOUR(FROM_UNIXTIME(0)) AS h,MINUTE(FROM_UNIXTIME(0)) AS m;
```

**创建成功，冻结成功。** 创建环境直跑 `[(0, 0)]`。更改 SESSION 后同一 SQL 命中，返回 `[(5, 30)]`。

**对照 SQL** 保持同一个 `+05:30` 时区，直接比较两种分钟计算。

```sql
SET enable_spm_rewrite=false;
SELECT MINUTE(FROM_UNIXTIME(0)), minute_from_unixtime(0);
-- 返回 [(30, 0)]
```

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387923）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:9aebf5415b0305c2 semantics:e44d30cfbb127b45 */
SELECT hour_from_unixtime(_spm_const_var(1, 'BIGINT')) AS h, minute(from_unixtime(_spm_const_var(2, 'BIGINT'))) AS m;
```

</details>

#### 固定秒数与调用时区

```sql
SET time_zone='+00:00';
CREATE SESSION BASELINE PLAN
  "SELECT HOUR(FROM_UNIXTIME(LENGTH(CAST(PI() AS STRING)))) AS h";

SET time_zone='+08:00';
SELECT HOUR(FROM_UNIXTIME(LENGTH(CAST(PI() AS STRING)))) AS h;
```

**创建成功，冻结成功。** 创建环境直跑 `[(0)]`。更改 SESSION 后同一 SQL 命中，返回 `[(8)]`。

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387956）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:99914b932bd37a50 semantics:e44d30cfbb127b45 */
SELECT hour(from_unixtime(CAST(17 AS INT))) AS h;
```

</details>

## 统计估算副本中的表达式改写

[SPMFilterStatistics.forEstimation](fe/fe-core/src/main/java/org/apache/doris/nereids/spm/SPMFilterStatistics.java) 在捕获含占位符的过滤表达式时，还原本轮实参并按规则开关化简临时表达式。下面七项说明可以交给估算器的等价条件，以及为什么不能把创建值算出的边界存进冻结 SQL。缺少这些优化会影响估算依据，可能改变 JOIN 代价。示例展示真实返回行和保存的条件，没有把结果行数当作优化器估算值。

<a id="r15"></a>

### 15. 把整数列的小数边界用于估算

源码 [SimplifyComparisonPredicate.java](fe/fe-core/src/main/java/org/apache/doris/nereids/rules/expression/rules/SimplifyComparisonPredicate.java#L102)

**如果不处理。** INT 列满足 k>1.5 等价于 k>1。只把占位符交给估算器，得不到这条便于查列统计的整数边界。若把简化结果存进冻结树，0.5 换入后仍按 k>1 筛选，就会漏掉 k=1。

**当前处理。** 普通化简入口在捕获中保留原比较，包括谓词推导直接调用的路径。估算入口在还原实参后才做整数边界规整。实际占位符目标 DECIMALV3(11,1) 能表示两个小数，换参后按 k>0.5 过滤。下方对照固定旧边界，只有 k=2。

```sql
CREATE SESSION BASELINE PLAN
  "SELECT k FROM t WHERE k>1.5 ORDER BY k";

SELECT k FROM t WHERE k>1.5 ORDER BY k;
SELECT k FROM t WHERE k>0.5 ORDER BY k;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[(2)]`。调用 HIT，返回 `[(1), (2)]`。

**对照 SQL**

```sql
SET enable_spm_rewrite=false;
SELECT k FROM t WHERE k>1 ORDER BY k;
-- 返回 [(2)]
```

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387917）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:6701fbd6806eeb2 semantics:e44d30cfbb127b45 */
SELECT k FROM (SELECT k FROM (SELECT * FROM internal.spm_rule_examples_1230.t
  WHERE (k > _spm_const_var(1, 'DECIMALV3(11, 1)'))) __spm_t_0 ORDER BY k ASC NULLS FIRST) __spm_t_1
  ORDER BY k ASC NULLS FIRST;
```

</details>

<a id="r16"></a>

### 16. 把加减法移到比较的常量侧

源码 [SimplifyArithmeticComparisonRule.java](fe/fe-core/src/main/java/org/apache/doris/nereids/rules/expression/rules/SimplifyArithmeticComparisonRule.java#L96)

**如果不处理。** k+2<4 对创建值可移成 k<2。缺少常量计算时，估算器只能看到算术式和右侧常量，难以直接用 k 的分布。若始终用创建时算出的 2 过滤，换成 k+1<4 时就漏掉 k=2。

**当前处理。** 估算副本复用移项过程，在没有完整规划上下文时局部折叠 4-2。嵌套的常量算术先算偏移，日期加法也要绑定并算出对应的逆运算。主例冻结的加数和右界各有一个 BIGINT 目标，调用后新的整数上界是 3。

```sql
CREATE SESSION BASELINE PLAN
  "SELECT k FROM t WHERE k+2<4 ORDER BY k";

SELECT k FROM t WHERE k+2<4 ORDER BY k;
SELECT k FROM t WHERE k+1<4 ORDER BY k;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[(1)]`。调用 HIT，返回 `[(1), (2)]`。

**对照 SQL**

```sql
SET enable_spm_rewrite=false;
SELECT k FROM t WHERE k<2 ORDER BY k;
-- 返回 [(1)]
```

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387918）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:ba1fcc178b841fae semantics:e44d30cfbb127b45 */
SELECT k FROM (SELECT k FROM (SELECT * FROM internal.spm_rule_examples_1230.t
  WHERE ((k + _spm_const_var(1, 'BIGINT')) < _spm_const_var(2, 'BIGINT'))) __spm_t_0
  ORDER BY k ASC NULLS FIRST) __spm_t_1 ORDER BY k ASC NULLS FIRST;
```

</details>

<a id="r17"></a>

### 17. 只在估算时合并同列范围

源码 [SimplifyRange.java](fe/fe-core/src/main/java/org/apache/doris/nereids/rules/expression/rules/SimplifyRange.java#L215)

**如果不处理。** k>0 与 k>1 取交集，创建时第二项更紧。分开估计可能重复计算选择率。若永久删掉第一项，换成 k>2 后第二项仍会错误地放行 k=2。

**当前处理。** 还原两个实参后，估算副本用范围化简合并下界，必要时在本地折叠产生的条件。保存的 WHERE 仍有两个占位符，调用时取 2 与 1 中较大的下界 2，表里没有符合条件的行。

```sql
CREATE SESSION BASELINE PLAN
  "SELECT k FROM t WHERE k>0 AND k>1 ORDER BY k";

SELECT k FROM t WHERE k>0 AND k>1 ORDER BY k;
SELECT k FROM t WHERE k>2 AND k>1 ORDER BY k;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[(2)]`。调用 HIT，返回 `[]`。

**对照 SQL**

```sql
SET enable_spm_rewrite=false;
SELECT k FROM t WHERE k>1 ORDER BY k;
-- 返回 [(2)]
```

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387919）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:31beb09cda5e9995 semantics:e44d30cfbb127b45 */
SELECT k FROM (SELECT k FROM (SELECT * FROM internal.spm_rule_examples_1230.t
  WHERE ((k > _spm_const_var(1, 'INT')) AND (k > _spm_const_var(2, 'INT')))) __spm_t_0
  ORDER BY k ASC NULLS FIRST) __spm_t_1 ORDER BY k ASC NULLS FIRST;
```

</details>

<a id="r18"></a>

### 18. 给 OR 的估算补充必要范围

源码 [AddMinMax.java](fe/fe-core/src/main/java/org/apache/doris/nereids/rules/expression/rules/AddMinMax.java#L218)

**如果不处理。** 主例的两个分支分别要求 k=1、k=2，能推出 1≤k≤2，但区间包含的行还要满足各自的 v 或 g 条件。缺少共同边界时难以利用 k 的范围统计。若用区间替代原 OR，k 落在区间却不满足分支条件的行也会进入结果。

**当前处理。** 估算副本在适用的复合谓词上按列求最小、最大边界，合并后即使没有规划上下文也可局部折叠。实际冻结保留完整 OR。补例创建时两个分支都是 k=1，若把旧上界 1 也带到回放，第二个分支改成 k=2 后就漏掉该行。

```sql
CREATE SESSION BASELINE PLAN
  "SELECT k FROM t WHERE (k=1 AND v=4) OR (k=2 AND g=2) ORDER BY k";

SELECT k FROM t WHERE (k=1 AND v=4) OR (k=2 AND g=2) ORDER BY k;
SELECT k FROM t WHERE (k=2 AND v=5) OR (k=2 AND g=2) ORDER BY k;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[(1), (2)]`。调用 HIT，返回 `[(2)]`。

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387920）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:30c8c5bb8cc3eb1b semantics:e44d30cfbb127b45 */
SELECT k FROM (SELECT k FROM (SELECT * FROM internal.spm_rule_examples_1230.t
  WHERE (((g = _spm_const_var(4, 'INT')) AND (k = _spm_const_var(3, 'INT')))
  OR ((k = _spm_const_var(1, 'INT')) AND (v = _spm_const_var(2, 'INT'))))) __spm_t_0
  ORDER BY k ASC NULLS FIRST) __spm_t_1 ORDER BY k ASC NULLS FIRST;
```

</details>

#### 两个相同上界在调用时分离

```sql
CREATE SESSION BASELINE PLAN
  "SELECT k FROM t WHERE (k=1 AND v=4) OR (k=1 AND g=2) ORDER BY k";

SELECT k FROM t WHERE (k=1 AND v=4) OR (k=1 AND g=2) ORDER BY k;
SELECT k FROM t WHERE (k=1 AND v=4) OR (k=2 AND g=2) ORDER BY k;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[(1)]`。调用 HIT，返回 `[(1), (2)]`。

**对照 SQL**

```sql
SET enable_spm_rewrite=false;
SELECT k FROM t WHERE ((k=1 AND v=4) OR (k=2 AND g=2)) AND k<=1 ORDER BY k;
-- 返回 [(1)]
```

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387977）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:30c8c5bb8cc3eb1b semantics:e44d30cfbb127b45 */
SELECT k FROM (SELECT k FROM (SELECT * FROM internal.spm_rule_examples_1230.t
  WHERE (((g = _spm_const_var(4, 'INT')) AND (k = _spm_const_var(3, 'INT')))
  OR ((k = _spm_const_var(1, 'INT')) AND (v = _spm_const_var(2, 'INT'))))) __spm_t_0
  ORDER BY k ASC NULLS FIRST) __spm_t_1 ORDER BY k ASC NULLS FIRST;
```

</details>

<a id="r19"></a>

### 19. 把 DATE 等值转换为整天的时间范围

源码 [DateFunctionRewrite.java](fe/fe-core/src/main/java/org/apache/doris/nereids/rules/expression/rules/DateFunctionRewrite.java#L56)

**如果不处理。** DATE(ts) 取出日期，ts 的统计信息却描述具体时刻。把等号简单改成 ts 等于零点会漏掉 1 月 1 日凌晨 1 点。若把计算出的整天边界固定下来，换到 1 月 2 日仍会读前一天。

**当前处理。** 日期等号和不等号共用改写入口。估算等号时从当天零点到该精度可表示的当天末尾取范围。冻结树保留 DATE(ts) 和日期占位符。下方用下一天零点作为开区间右端验证同一含义，1 月 2 日的两行都被选中，其中一行 k 为 NULL。

```sql
CREATE SESSION BASELINE PLAN
  "SELECT k FROM t WHERE DATE(ts)=DATE '2024-01-01' ORDER BY k";

SELECT k FROM t WHERE DATE(ts)=DATE '2024-01-01' ORDER BY k;
SELECT k FROM t WHERE DATE(ts)=DATE '2024-01-02' ORDER BY k;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[(1)]`。调用 HIT，返回 `[(NULL), (2)]`。

**对照 SQL**

```sql
SET enable_spm_rewrite=false;
SELECT k FROM t WHERE ts>='2024-01-02 00:00:00' AND ts<'2024-01-03 00:00:00' ORDER BY k;
-- 返回 [(NULL), (2)]
```

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387921）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:266f3e6c15d06a94 semantics:e44d30cfbb127b45 */
SELECT k FROM (SELECT k FROM (SELECT * FROM internal.spm_rule_examples_1230.t
  WHERE (date(ts) = _spm_const_var(1))) __spm_t_0 ORDER BY k ASC NULLS FIRST) __spm_t_1
  ORDER BY k ASC NULLS FIRST;
```

</details>

<a id="r20"></a>

### 20. 仅对确定的 LIKE 模式使用等值估算

源码 [LikeToEqualRewrite.java](fe/fe-core/src/main/java/org/apache/doris/nereids/rules/expression/rules/LikeToEqualRewrite.java#L48)

**如果不处理。** 创建时 abc 不含通配符，可按字符串等值估算。若把等号写入冻结 SQL，调用值 ab% 就会被看成包含百分号的普通字符串，匹配不到 ab。

**当前处理。** 估算时恢复模式字面量，复用 LIKE 对通配符和转义的检查。只有能化为等号的模式才走等值路径。冻结 SQL 保留 LIKE。换参后 ab 匹配 ab%，对应行 k 为 NULL，所以结果是一行 NULL，和等号的零行不同。

```sql
CREATE SESSION BASELINE PLAN
  "SELECT k FROM t WHERE s LIKE 'abc' ORDER BY k";

SELECT k FROM t WHERE s LIKE 'abc' ORDER BY k;
SELECT k FROM t WHERE s LIKE 'ab%' ORDER BY k;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[]`。调用 HIT，返回 `[(NULL)]`。

**对照 SQL**

```sql
SET enable_spm_rewrite=false;
SELECT k FROM t WHERE s='ab%' ORDER BY k;
-- 返回 []
```

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387922）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:7640ab5a57d8354c semantics:e44d30cfbb127b45 */
SELECT k FROM (SELECT k FROM (SELECT * FROM internal.spm_rule_examples_1230.t
  WHERE s LIKE _spm_const_var(1)) __spm_t_0 ORDER BY k ASC NULLS FIRST) __spm_t_1
  ORDER BY k ASC NULLS FIRST;
```

</details>

<a id="r21"></a>

### 21. 只在过滤语境中展开条件表达式

源码 [SPMFilterStatistics.java](fe/fe-core/src/main/java/org/apache/doris/nereids/spm/SPMFilterStatistics.java#L109)

**如果不处理。** 主例仅在 g=1 时取 v，其余行得到 NULL。WHERE 只留下 TRUE，因此可用 g=1 AND v>2 估算。若把过滤中的等价关系搬到投影上，IF(NULL,TRUE,FALSE) 的 FALSE 就可能变成 NULL。

**当前处理。** 在过滤估算副本中，确认普通比较遇 NULL 返回 NULL、假分支为空、另一侧能还原成字面量，并通过短路与可移动性检查后，直接用 `ExpressionUtils.and` 合并条件和真分支比较。若条件在右边，`2 < IF(g=1,v,NULL)` 生成 `g=1 AND 2<v`，比较方向不变。这样 g 和 v 都能参与选择率估算。冻结文本保留 IF 及其空分支。换成 g=2 时唯一候选的 v 是 NULL，过滤后为空。对照的两列展示 FALSE 与 UNKNOWN 的差别。

```sql
CREATE SESSION BASELINE PLAN
  "SELECT k FROM t WHERE CASE WHEN g=1 THEN v END>2 ORDER BY k";

SELECT k FROM t WHERE CASE WHEN g=1 THEN v END>2 ORDER BY k;
SELECT k FROM t WHERE CASE WHEN g=2 THEN v END>2 ORDER BY k;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[(1)]`。调用 HIT，返回 `[]`。

**对照 SQL**

```sql
SET enable_spm_rewrite=false;
SELECT IF(NULL,TRUE,FALSE) AS x,NULL AND TRUE AS y;
-- 返回 [(0, NULL)]
```

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387923）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:31beb09cda5e9995 semantics:e44d30cfbb127b45 */
SELECT k FROM (SELECT k FROM (SELECT * FROM internal.spm_rule_examples_1230.t
  WHERE (if((g = _spm_const_var(1, 'INT')), v, NULL) > _spm_const_var(2, 'INT'))) __spm_t_0
  ORDER BY k ASC NULLS FIRST) __spm_t_1 ORDER BY k ASC NULLS FIRST;
```

</details>

## 分组、过滤和窗口

同一个常量在过滤、分组、窗口排序和最终投影中承担的作用不同。还要区分“空输入没有任何组”和“空输入仍有一行标量聚合结果”。

<a id="r22"></a>

### 22. 只传播能证明的单值分组键

源码 [ConstantPropagation.java](fe/fe-core/src/main/java/org/apache/doris/nereids/rules/rewrite/ConstantPropagation.java#L113)

**如果不处理。** k=1 使所有通过过滤的行具有相同的 k，分组时可以少用一个键。但若直接输出创建值 1，就会在 k=2 时显示错误的键。若把类型较窄的参数直接作为输出，原本的 INT 列类型也会改变。

**当前处理。** 捕获阶段沿简单投影和内连接查找 INT 分组键上的原始等值过滤。要求参数经隐式转换对齐到该列类型，排除推导产生的等号。下层仍按参数过滤，中间只按 g 分组，最外层复用同一参数并转回 INT，同时维护上层表达式引用。必须留下至少一个分组键，避免空输入变成标量聚合的一行。补例还展示 k=1 AND k=2 不能永久化为空集。

```sql
CREATE SESSION BASELINE PLAN
  "SELECT k,g,SUM(v) AS x FROM t WHERE k=1 GROUP BY k,g ORDER BY g";

SELECT k,g,SUM(v) AS x FROM t WHERE k=1 GROUP BY k,g ORDER BY g;
SELECT k,g,SUM(v) AS x FROM t WHERE k=2 GROUP BY k,g ORDER BY g;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[(1, 1, 4)]`。调用 HIT，返回 `[(2, 2, NULL)]`。

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387924）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:6701fbd6806eeb2 semantics:e44d30cfbb127b45 */
SELECT k, g, x FROM (SELECT CAST(_spm_const_var(1, 'INT') AS INT) AS k, g, x
  FROM (SELECT g, sum(v) AS x FROM (SELECT g, v FROM (SELECT * FROM internal.spm_rule_examples_1230.t
  WHERE (k = _spm_const_var(1, 'INT'))) __spm_t_0) __spm_t_1 GROUP BY g) __spm_t_2
  ORDER BY g ASC NULLS FIRST) __spm_t_3 ORDER BY g ASC NULLS FIRST;
```

</details>

#### 改变单值键后没有输入行

```sql
CREATE SESSION BASELINE PLAN
  "SELECT k,g,SUM(v) AS total FROM t WHERE k=1 GROUP BY k,g ORDER BY g";

SELECT k,g,SUM(v) AS total FROM t WHERE k=1 GROUP BY k,g ORDER BY g;
SELECT k,g,SUM(v) AS total FROM t WHERE k=3 GROUP BY k,g ORDER BY g;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[(1, 1, 4)]`。调用 HIT，返回 `[]`。

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387978）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:6701fbd6806eeb2 semantics:e44d30cfbb127b45 */
SELECT k, g, total FROM (SELECT CAST(_spm_const_var(1, 'INT') AS INT) AS k, g, total
  FROM (SELECT g, sum(v) AS total FROM (SELECT g, v FROM (SELECT *
  FROM internal.spm_rule_examples_1230.t WHERE (k = _spm_const_var(1, 'INT'))) __spm_t_0) __spm_t_1
  GROUP BY g) __spm_t_2 ORDER BY g ASC NULLS FIRST) __spm_t_3 ORDER BY g ASC NULLS FIRST;
```

</details>

#### 两个不同参数可以在调用时相等

```sql
CREATE SESSION BASELINE PLAN
  "SELECT k FROM t WHERE k=1 AND k=2";

SELECT k FROM t WHERE k=1 AND k=2;
SELECT k FROM t WHERE k=1 AND k=1;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[]`。调用 HIT，返回 `[(1)]`。

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387973）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:31beb09cda5e9995 semantics:e44d30cfbb127b45 */
SELECT k FROM (SELECT * FROM internal.spm_rule_examples_1230.t
  WHERE ((k = _spm_const_var(1, 'INT')) AND (k = _spm_const_var(2, 'INT')))) __spm_t_0;
```

</details>

<a id="r23"></a>

### 23. 区分 COUNT 改写产生的固定值和同层参数

源码 [CountLiteralRewrite.java](fe/fe-core/src/main/java/org/apache/doris/nereids/rules/rewrite/CountLiteralRewrite.java#L59)

**如果不处理。** `COUNT(NULL)` 可以返回 0，`COUNT(非空字面量)` 可以计行。若将可换参的实参直接视为非空，调用改为 NULL 后仍会计入所有行。

**当前处理。** 决定是否改写 COUNT 时仍检查实参是否已经是字面量。改写成功后，按 `isConstant()` 将不依赖行的表达式放到上层投影，原样移动即可，无须读出实参。主例中裸 NULL 是固定占位符，COUNT 仍保留，另一项 x 可以从 1 改成 2。不能仅凭最终投影位置判断 COUNT 发生了改写。

```sql
CREATE SESSION BASELINE PLAN
  "SELECT COUNT(NULL) AS n,1 AS x,SUM(v) AS total FROM t";

SELECT COUNT(NULL) AS n,1 AS x,SUM(v) AS total FROM t;
SELECT COUNT(NULL) AS n,2 AS x,SUM(v) AS total FROM t;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[(0, 1, 5)]`。调用 HIT，返回 `[(0, 2, 5)]`。

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387917）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:fceb3babb7213d71 semantics:e44d30cfbb127b45 */
SELECT n, _spm_const_var(2) AS x, total FROM (SELECT count(_spm_const_var(1)) AS n, sum(v) AS total FROM (SELECT v FROM internal.spm_rule_examples_1230.t) __spm_t_0) __spm_t_1;
```

</details>

#### 非空参数的计数

```sql
CREATE SESSION BASELINE PLAN
  "SELECT COUNT(1) AS n,1 AS x,SUM(v) AS total FROM t";

SELECT COUNT(1) AS n,1 AS x,SUM(v) AS total FROM t;
SELECT COUNT(2) AS n,2 AS x,SUM(v) AS total FROM t;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[(3, 1, 5)]`。调用 HIT，返回 `[(3, 2, 5)]`。

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387975）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:26a4badc2f408e59 semantics:e44d30cfbb127b45 */
SELECT n, _spm_const_var(2) AS x, total FROM (SELECT count(_spm_const_var(1)) AS n, sum(v) AS total
  FROM (SELECT v FROM internal.spm_rule_examples_1230.t) __spm_t_0) __spm_t_1;
```

</details>

<a id="r24"></a>

### 24. 把忽略 NULL 的单个条件聚合改成过滤

源码 [EliminateAggCaseWhen.java](fe/fe-core/src/main/java/org/apache/doris/nereids/rules/rewrite/EliminateAggCaseWhen.java#L75)

**如果不处理。** 主例只有一个 SUM，没有分组。假分支不向 SUM 提供值，因此可先过滤。如果捕获只识别最外层的 NULL 字面量，隐式对齐包裹的缺省 ELSE 会挡住优化。反过来，随意剥去用户写的 CAST 又会改变聚合参数类型。

**当前处理。** 只穿过注明来源的隐式对齐，识别到底层 NULL 才提取条件。非确定性或不可移动表达式仍留在原处。主例变成 SUM(v) 配合 WHERE k>参数，k>1 时仅剩一行 NULL，k>0 时还包含 4。补例的显式 BIGINT 转换仍在 IF 内，数值相同也要保留类型约束。

```sql
CREATE SESSION BASELINE PLAN
  "SELECT SUM(CASE WHEN k>1 THEN v END) AS x FROM t";

SELECT SUM(CASE WHEN k>1 THEN v END) AS x FROM t;
SELECT SUM(CASE WHEN k>0 THEN v END) AS x FROM t;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[(NULL)]`。调用 HIT，返回 `[(4)]`。

**对照 SQL**

```sql
SET enable_spm_rewrite=false;
SELECT SUM(v) AS x FROM t WHERE k>0;
-- 返回 [(4)]
```

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387926）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:6701fbd6806eeb2 semantics:e44d30cfbb127b45 */
SELECT sum(v) AS x FROM (SELECT v FROM (SELECT * FROM internal.spm_rule_examples_1230.t
  WHERE (k > _spm_const_var(1, 'INT'))) __spm_t_0) __spm_t_1;
```

</details>

#### 显式指定空分支的类型

```sql
CREATE SESSION BASELINE PLAN
  "SELECT SUM(CASE WHEN k>1 THEN v ELSE CAST(NULL AS BIGINT) END) AS n FROM t";

SELECT SUM(CASE WHEN k>1 THEN v ELSE CAST(NULL AS BIGINT) END) AS n FROM t;
SELECT SUM(CASE WHEN k>0 THEN v ELSE CAST(NULL AS BIGINT) END) AS n FROM t;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[(NULL)]`。调用 HIT，返回 `[(4)]`。

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387961）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:32aa5ba4c2dbcd09 semantics:e44d30cfbb127b45 */
SELECT sum(if((k > _spm_const_var(1, 'INT')), v, CAST(_spm_const_var(2) AS BIGINT))) AS n
  FROM (SELECT k, v FROM internal.spm_rule_examples_1230.t) __spm_t_0;
```

</details>

<a id="r25"></a>

### 25. 过滤没有结果时仍要保留输出类型

源码 [EliminateFilter.java](fe/fe-core/src/main/java/org/apache/doris/nereids/rules/rewrite/EliminateFilter.java#L59)

**如果不处理。** WHERE FALSE 返回零行，但客户端仍接收列 x 的类型。若直接生成带创建类型的空关系，换成 0.25 后仍可能导出 TINYINT。对照也返回零行，显式指定的类型却仍是 TINYINT。

**当前处理。** 捕获时避免把恒假或 NULL 过滤直接变成固定类型的空关系。对单行关系上的过滤仅可直接删掉字面量 TRUE。主例的 FALSE 本身已成为占位符，计划可看到过滤与输出分属两个位置。列 x 从 TINYINT 变为 DECIMAL(2,2)。补例单行输入从 1 改成 3 后能通过 x>2。

```sql
CREATE SESSION BASELINE PLAN
  "SELECT 1 AS x FROM t WHERE FALSE";

SELECT 1 AS x FROM t WHERE FALSE;
SELECT 0.25 AS x FROM t WHERE FALSE;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[]`。调用 HIT，返回 `[]`。

**对照 SQL**

```sql
SET enable_spm_rewrite=false;
SELECT CAST(NULL AS TINYINT) AS x WHERE FALSE;
-- 返回 []
```

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387927）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:7753737b4c161a2a semantics:e44d30cfbb127b45 */
SELECT _spm_const_var(2) AS x FROM (SELECT * FROM internal.spm_rule_examples_1230.t
  WHERE _spm_const_var(1)) __spm_t_0;
```

</details>

#### 过滤单行关系

```sql
CREATE SESSION BASELINE PLAN
  "SELECT x FROM (SELECT 1 AS x) s WHERE x>2";

SELECT x FROM (SELECT 1 AS x) s WHERE x>2;
SELECT x FROM (SELECT 3 AS x) s WHERE x>2;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[]`。调用 HIT，返回 `[(3)]`。

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387960）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:c7bb1edb6891e64d semantics:e44d30cfbb127b45 */
SELECT x FROM (SELECT _spm_const_var(1) AS x) __spm_t_0 WHERE (x > _spm_const_var(2));
```

</details>

<a id="r26"></a>

### 26. 保留换参后仍有作用的 IS NOT NULL

源码 [EliminateNotNull.java](fe/fe-core/src/main/java/org/apache/doris/nereids/rules/rewrite/EliminateNotNull.java#L136)

**如果不处理。** narrow 的 k 非空，v 和 k 都是 TINYINT。创建值 1 能填补第二行缺失的 v，外层 IS NOT NULL 看似多余。换成 200 后，COALESCE 返回 200，非严格模式下转成 TINYINT 得到 NULL。若只凭创建时的不可空性删掉检查，就会多出 (2,NULL)。

**当前处理。** 保留用户的非空过滤，除非其他谓词已能证明该位置拒绝 NULL，例如同一 x 还要求大于 0。这里先取 k 最小的两行，再判断转换结果。回放只剩 (1,2)，第三行不会补进 LIMIT。去掉检查的对照恰好多出一行。

```sql
CREATE SESSION BASELINE PLAN
  "SELECT k,x FROM (SELECT k,CAST(COALESCE(v,1,k) AS TINYINT) AS x FROM narrow ORDER BY k LIMIT 2) s WHERE x IS NOT NULL ORDER BY k";

SELECT k,x FROM (SELECT k,CAST(COALESCE(v,1,k) AS TINYINT) AS x FROM narrow ORDER BY k LIMIT 2) s
  WHERE x IS NOT NULL ORDER BY k;
SELECT k,x FROM (SELECT k,CAST(COALESCE(v,200,k) AS TINYINT) AS x FROM narrow ORDER BY k LIMIT 2) s
  WHERE x IS NOT NULL ORDER BY k;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[(1, 2), (2, 1)]`。调用 HIT，返回 `[(1, 2)]`。

**对照 SQL**

```sql
SET enable_spm_rewrite=false;
SELECT k,CAST(COALESCE(v,200,k) AS TINYINT) AS x FROM narrow ORDER BY k LIMIT 2;
-- 返回 [(1, 2), (2, NULL)]
```

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387928）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:66b2384e04f85029 semantics:e44d30cfbb127b45 */
SELECT k, x FROM (SELECT k, CAST(coalesce(v, _spm_const_var(1), k) AS TINYINT) AS x FROM (SELECT *
  FROM (SELECT * FROM internal.spm_rule_examples_1230.narrow ORDER BY k ASC NULLS FIRST
  LIMIT 2) __spm_t_0
  WHERE (NOT (CAST(coalesce(v, _spm_const_var(1), k) AS TINYINT) IS NULL))) __spm_t_1
  ORDER BY k ASC NULLS FIRST) __spm_t_2 ORDER BY k ASC NULLS FIRST;
```

</details>

<a id="r27"></a>

### 27. 排序中的参数留到回放再消除

源码 [EliminateOrderByConstant.java](fe/fe-core/src/main/java/org/apache/doris/nereids/rules/rewrite/EliminateOrderByConstant.java#L41)

**如果不处理。** 全表的 ABS(2) 相同，删掉它不改变 k 的顺序。但冻结期间删除整个排序项会一起删除记录参数 2 的节点，影响占位符完整性和排序要求校验。

**当前处理。** 只在此处移除不含参数的常量排序项。冻结 SQL 投影出 ABS 的结果并把它和 k 一起用于排序。调用改成 ABS(3) 后仍按 k 排出 NULL、1、2。这里验证的是能否保留参数并复用基线，行序本身看不出差别。

```sql
CREATE SESSION BASELINE PLAN
  "SELECT k FROM t ORDER BY ABS(2),k";

SELECT k FROM t ORDER BY ABS(2),k;
SELECT k FROM t ORDER BY ABS(3),k;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[(NULL), (1), (2)]`。调用 HIT，返回 `[(NULL), (1), (2)]`。

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387929）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:66b2384e04f85029 semantics:e44d30cfbb127b45 */
SELECT k FROM (SELECT * FROM (SELECT k, abs(_spm_const_var(1)) AS __spm_c_1
  FROM internal.spm_rule_examples_1230.t
  ORDER BY __spm_c_1 ASC NULLS FIRST, k ASC NULLS FIRST) __spm_t_0) __spm_t_1
  ORDER BY __spm_c_1 ASC NULLS FIRST, k ASC NULLS FIRST;
```

</details>

<a id="r28"></a>

### 28. 区分窗口键和窗口函数的常量实参

源码 [ExtractAndNormalizeWindowExpression.java](fe/fe-core/src/main/java/org/apache/doris/nereids/rules/rewrite/ExtractAndNormalizeWindowExpression.java#L78)

**如果不处理。** PARTITION BY ABS(3) 和 ORDER BY ABS(4) 都不区分行，LAG 的 1 也不随行改变。全部移除会丢掉窗口键中的参数，全部投影成列又会让 LAG 看到一个列引用，无法按常量偏移校验。

**当前处理。** 把参数化的分区键和排序键计算成下层投影列，让窗口引用它们。偏移仍直接位于 LAG 的参数列表中。换成 ABS(5) 后仍是一个分区，偏移改成 2 后仅第三行能读到第一行的 v=1。第 5 项说明随后怎样验证偏移。

```sql
CREATE SESSION BASELINE PLAN
  "SELECT k,LAG(v,1) OVER (PARTITION BY ABS(3) ORDER BY ABS(4),k) AS x FROM t ORDER BY k";

SELECT k,LAG(v,1) OVER (PARTITION BY ABS(3) ORDER BY ABS(4),k) AS x FROM t ORDER BY k;
SELECT k,LAG(v,2) OVER (PARTITION BY ABS(5) ORDER BY ABS(4),k) AS x FROM t ORDER BY k;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[(NULL, NULL), (1, 1), (2, 4)]`。调用 HIT，返回 `[(NULL, NULL), (1, NULL), (2, 1)]`。

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387930）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:933ed450c189721 semantics:e44d30cfbb127b45 */
SELECT k, x FROM (SELECT k, x
  FROM (SELECT k, lag(v, _spm_const_var(1, 'BIGINT'), CAST(NULL AS INT)) OVER (PARTITION BY __spm_c_1
  ORDER BY __spm_c_2 ASC NULLS FIRST, k ASC NULLS FIRST) AS x
  FROM (SELECT k, v, abs(_spm_const_var(2)) AS __spm_c_1, abs(_spm_const_var(3)) AS __spm_c_2
  FROM internal.spm_rule_examples_1230.t
  ORDER BY __spm_c_1 ASC NULLS LAST, __spm_c_2 ASC NULLS FIRST, k ASC NULLS FIRST) __spm_t_0) __spm_t_1
  ORDER BY k ASC NULLS FIRST) __spm_t_2 ORDER BY k ASC NULLS FIRST;
```

</details>

<a id="r29"></a>

### 29. 限制 LIMIT 1 上的固定聚合参数优化

源码 [ReduceAggregateChildOutputRows.java](fe/fe-core/src/main/java/org/apache/doris/nereids/rules/rewrite/ReduceAggregateChildOutputRows.java#L51)

**如果不处理。** 子查询至多一行，存在一行时 MAX(1) 等于 1。但零行时标量 MAX 仍要返回一行 NULL，简单投影只产生零行。同时，创建值 1 只是本次实参，不能永久用它代替 MAX 的结果。

**当前处理。** 规则要求输入为 LIMIT 1，所有目标聚合都是单参数 MIN 或 MAX，实参也必须是不含参数的常量。主例保留 MAX 和用户的 LIMIT，改为 2 后返回 2。补例收紧过滤让子查询为空，聚合与直接投影的结果分别为一行 NULL 和零行。

```sql
CREATE SESSION BASELINE PLAN
  "SELECT MAX(1) AS m FROM (SELECT k FROM t LIMIT 1) s";

SELECT MAX(1) AS m FROM (SELECT k FROM t LIMIT 1) s;
SELECT MAX(2) AS m FROM (SELECT k FROM t LIMIT 1) s;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[(1)]`。调用 HIT，返回 `[(2)]`。

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387931）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:66b2384e04f85029 semantics:e44d30cfbb127b45 */
SELECT max(_spm_const_var(1)) AS m FROM (SELECT * FROM (SELECT *
  FROM internal.spm_rule_examples_1230.t) __spm_t_0 LIMIT 1) __spm_t_1;
```

</details>

#### 子查询为空时的 MAX

```sql
CREATE SESSION BASELINE PLAN
  "SELECT MAX(1) AS m FROM (SELECT k FROM t WHERE k>0 LIMIT 1) s";

SELECT MAX(1) AS m FROM (SELECT k FROM t WHERE k>0 LIMIT 1) s;
SELECT MAX(2) AS m FROM (SELECT k FROM t WHERE k>2 LIMIT 1) s;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[(1)]`。调用 HIT，返回 `[(NULL)]`。

**对照 SQL**

```sql
SET enable_spm_rewrite=false;
SELECT 2 AS m FROM (SELECT k FROM t WHERE k>2 LIMIT 1) s;
-- 返回 []
```

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387974）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:90cda562f3bd8020 semantics:e44d30cfbb127b45 */
SELECT max(_spm_const_var(2)) AS m FROM (SELECT * FROM (SELECT * FROM (SELECT *
  FROM internal.spm_rule_examples_1230.t WHERE (k > _spm_const_var(1, 'INT'))) __spm_t_0) __spm_t_1
  LIMIT 1) __spm_t_2;
```

</details>

<a id="r30"></a>

### 30. 用分组结构证明排名恒为 1

源码 [SimplifyWindowExpression.java](fe/fe-core/src/main/java/org/apache/doris/nereids/rules/rewrite/SimplifyWindowExpression.java#L88)

**如果不处理。** 如果只依赖创建时过滤条件推导的唯一性，换参后同一窗口分区可能重新出现多行，此时把所有排名写成 1 就会出错。完全禁用化简又会保留实际不需要的窗口和排序。

**当前处理。** 主例先 GROUP BY k，再 PARTITION BY k，每个分区最多一行。捕获在唯一性检查之外追溯分组和简单投影，排除不能由普通分组证明的路径。RANK、DENSE_RANK、ROW_NUMBER 满足条件时可输出 BIGINT 1。换成 g>1 后只剩 k=2，其排名仍为 1。

```sql
CREATE SESSION BASELINE PLAN
  "SELECT k,RANK() OVER (PARTITION BY k ORDER BY SUM(v)) AS r FROM t WHERE g>0 GROUP BY k ORDER BY k";

SELECT k,RANK() OVER (PARTITION BY k ORDER BY SUM(v)) AS r FROM t WHERE g>0 GROUP BY k ORDER BY k;
SELECT k,RANK() OVER (PARTITION BY k ORDER BY SUM(v)) AS r FROM t WHERE g>1 GROUP BY k ORDER BY k;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[(NULL, 1), (1, 1), (2, 1)]`。调用 HIT，返回 `[(2, 1)]`。

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387932）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:6701fbd6806eeb2 semantics:e44d30cfbb127b45 */
SELECT k, r FROM (SELECT k, CAST(1 AS BIGINT) AS r FROM (SELECT k FROM (SELECT k FROM (SELECT *
  FROM internal.spm_rule_examples_1230.t WHERE (g > _spm_const_var(1, 'INT'))) __spm_t_0) __spm_t_1
  GROUP BY k) __spm_t_2 ORDER BY k ASC NULLS FIRST) __spm_t_3 ORDER BY k ASC NULLS FIRST;
```

</details>

<a id="r31"></a>

### 31. 条件聚合下推时识别固定的 NULL 分支

源码 [PushDownAggregation.java](fe/fe-core/src/main/java/org/apache/doris/nereids/rules/rewrite/eageraggregation/PushDownAggregation.java#L175)

**如果不处理。** d.g 决定是否累加 f.v。仅识别 NullLiteral 时，用户写的 ELSE NULL 已是固定 NULL 占位符，可能多构造一项不贡献数值的分支聚合，干扰下推。把 ELSE 0 也当成 NULL 则会改变全不满足条件时的结果。

**当前处理。** 拆分 IF 时将固定 NULL 和字面量 NULL 一同处理。冻结 SQL 先在 b 上按 k 求 SUM(v)，再连接 a，最后按 g 对条件结果求和。改成 d.g=2 后第 1 组走空分支，第 2 组匹配的 v 也为 NULL，两个合计都为空。对比第 24 项，这里按组输出，不能把第 1 组过滤掉。

```sql
CREATE SESSION BASELINE PLAN
  "SELECT d.g,SUM(CASE WHEN d.g=1 THEN f.v ELSE NULL END) AS total FROM a d JOIN b f ON d.k=f.k GROUP BY d.g ORDER BY d.g";

SELECT d.g,SUM(CASE WHEN d.g=1 THEN f.v ELSE NULL END) AS total FROM a d JOIN b f ON d.k=f.k
  GROUP BY d.g ORDER BY d.g;
SELECT d.g,SUM(CASE WHEN d.g=2 THEN f.v ELSE NULL END) AS total FROM a d JOIN b f ON d.k=f.k
  GROUP BY d.g ORDER BY d.g;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[(1, 4), (2, NULL)]`。调用 HIT，返回 `[(1, NULL), (2, NULL)]`。

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387933）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:bf0cb8703c16ddf5 semantics:e44d30cfbb127b45 */
SELECT __spm_c_2 AS g, total
  FROM (SELECT __spm_c_2, sum(if((__spm_c_2 = _spm_const_var(1, 'INT')), __spm_c_1, _spm_const_var(2))) AS total
  FROM (SELECT __spm_c_2, __spm_c_1
  FROM (SELECT __spm_t_0.g AS __spm_c_2, __spm_t_2.__spm_c_1 AS __spm_c_1 FROM (SELECT g, k
  FROM internal.spm_rule_examples_1230.a) __spm_t_0
  INNER JOIN[BROADCAST] (SELECT k, sum(v) AS __spm_c_1 FROM (SELECT k, v
  FROM internal.spm_rule_examples_1230.b) __spm_t_1 GROUP BY k) __spm_t_2
  ON (__spm_t_0.k = __spm_t_2.k)) __spm_t_3) __spm_t_4 GROUP BY __spm_c_2
  ORDER BY __spm_c_2 ASC NULLS FIRST) __spm_t_5 ORDER BY __spm_c_2 ASC NULLS FIRST;
```

</details>

## 子查询、标记连接与 JOIN 顺序

MARK JOIN 需要给保留侧的行产生标记列。普通 ON 确定候选匹配，独立的 MARK_CONDITION 可以保留 IN 的 UNKNOWN。把过滤改成匹配条件，或改变生成标记的输入，都可能改变输出。第 40 项同时对比相同行值下的实际 JOIN 顺序和分发。

<a id="r32"></a>

### 32. 分别绑定 MARK 比较和 ON 条件

源码 [BindExpression.java](fe/fe-core/src/main/java/org/apache/doris/nereids/rules/analysis/BindExpression.java#L972)

**如果不处理。** ON a.g=b.g 限定候选组，MARK_CONDITION(a.k=b.k) 再判断组内是否命中。对 a.k 为 NULL 的行，同组存在 b，但键比较都为 UNKNOWN。重建 JOIN 时若丢失标记比较，只判断有没有同组行就会给出 TRUE。

**当前处理。** 单独分析标记条件，拆开合取项并对齐 BOOLEAN，重建 JOIN 时连同 ON 和标记列一并传递。下方对照去掉标记条件，第一行从 NULL 变为 1。冻结 SQL 中两种条件都存在，命中时保留三值结果。

```sql
CREATE SESSION BASELINE PLAN
  "SELECT a.k,m FROM a LEFT SEMI MARK JOIN b MARK_CONDITION(a.k=b.k) MARK_SLOT m ON a.g=b.g ORDER BY a.k";

SELECT a.k,m FROM a LEFT SEMI MARK JOIN b MARK_CONDITION(a.k=b.k) MARK_SLOT m ON a.g=b.g
  ORDER BY a.k;
```

**创建成功，冻结成功。** 同一 SQL 命中，返回 `[(NULL, NULL), (1, 1), (2, 1)]`。

**对照 SQL**

```sql
SET enable_spm_rewrite=false;
SELECT a.k,m FROM a LEFT SEMI MARK JOIN b MARK_SLOT m ON a.g=b.g ORDER BY a.k;
-- 返回 [(NULL, 1), (1, 1), (2, 1)]
```

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387934）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:99914b932bd37a50 semantics:e44d30cfbb127b45 */
SELECT __spm_c_3 AS k, __spm_c_1 AS m FROM (SELECT __spm_c_3, __spm_c_1
  FROM (SELECT __spm_c_1 AS __spm_c_1, __spm_t_0.k AS __spm_c_3 FROM (SELECT g, k
  FROM internal.spm_rule_examples_1230.a) __spm_t_0 LEFT SEMI MARK JOIN[BROADCAST] (SELECT g, k
  FROM internal.spm_rule_examples_1230.b) __spm_t_1
  MARK_CONDITION((__spm_t_0.k = __spm_t_1.k)) MARK_SLOT __spm_c_1
  ON (__spm_t_0.g = __spm_t_1.g)) __spm_t_2 ORDER BY __spm_c_3 ASC NULLS FIRST) __spm_t_3
  ORDER BY __spm_c_3 ASC NULLS FIRST;
```

</details>

<a id="r33"></a>

### 33. 避免 LEADING 重排丢掉标记列

源码 [CollectJoinConstraint.java](fe/fe-core/src/main/java/org/apache/doris/nereids/rules/analysis/CollectJoinConstraint.java#L56)

**如果不处理。** 普通半连接只决定左行保留与否。带 MARK_SLOT m 的连接还要为每个左行输出判断值。若按普通 LEADING 约束重建连接，可能没有上层 SELECT 依赖的 m，或者干脆把未命中行丢掉。

**当前处理。** 收集 LEADING 约束时遇到不支持的标记连接就停止该重排路径，保留能产生 m 的连接。主例只有普通 ON，NULL 键找不到成立的等式，因此第一行仍在且 m=0。去掉 LEADING 后结果相同。与第 32 项带独立标记比较的 UNKNOWN 有区别。

```sql
CREATE SESSION BASELINE PLAN
  "SELECT /*+ LEADING(a b) */ a.k,m FROM a LEFT SEMI MARK JOIN b MARK_SLOT m ON a.k=b.k ORDER BY a.k";

SELECT /*+ LEADING(a b) */ a.k,m FROM a LEFT SEMI MARK JOIN b MARK_SLOT m ON a.k=b.k ORDER BY a.k;
```

**创建成功，冻结成功。** 同一 SQL 命中，返回 `[(NULL, 0), (1, 1), (2, 1)]`。

**对照 SQL**

```sql
SET enable_spm_rewrite=false;
SELECT a.k,m FROM a LEFT SEMI MARK JOIN b MARK_SLOT m ON a.k=b.k ORDER BY a.k;
-- 返回 [(NULL, 0), (1, 1), (2, 1)]
```

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387935）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:99914b932bd37a50 semantics:e44d30cfbb127b45 */
SELECT __spm_c_3 AS k, __spm_c_1 AS m FROM (SELECT __spm_c_1 AS __spm_c_1, __spm_t_0.k AS __spm_c_3
  FROM (SELECT k FROM internal.spm_rule_examples_1230.a) __spm_t_0
  LEFT SEMI MARK JOIN[BROADCAST] (SELECT k
  FROM internal.spm_rule_examples_1230.b) __spm_t_1 MARK_SLOT __spm_c_1
  ON (__spm_t_0.k = __spm_t_1.k) ORDER BY __spm_c_3 ASC NULLS FIRST) __spm_t_2
  ORDER BY __spm_c_3 ASC NULLS FIRST;
```

</details>

<a id="r34"></a>

### 34. 用半连接表示过滤中的非关联 EXISTS

源码 [ExistsApplyToJoin.java](fe/fe-core/src/main/java/org/apache/doris/nereids/rules/rewrite/ExistsApplyToJoin.java#L84)

**如果不处理。** EXISTS 只关心右边是否至少有一行。普通规划可在非关联子查询上补 LIMIT 1 再连接。捕获时写出这个优化器生成的限制，会让分页校验额外看到一个用户没写的 LIMIT。直接改成普通连接还可能按命中数复制左行。

**当前处理。** 过滤位置使用半连接，NOT EXISTS 对应反连接。关联条件以实际保留下来的过滤为准，避免 OR TRUE 消除过滤后只剩关联列记录。主例冻结为 LEFT SEMI JOIN ... ON true，g>1 时返回全部三行，改为 g>2 后为空。投影里的 EXISTS 还要输出真假，不能沿用这一过滤路径。

```sql
CREATE SESSION BASELINE PLAN
  "SELECT k FROM a WHERE EXISTS (SELECT 1 FROM b WHERE g>1) ORDER BY k";

SELECT k FROM a WHERE EXISTS (SELECT 1 FROM b WHERE g>1) ORDER BY k;
SELECT k FROM a WHERE EXISTS (SELECT 1 FROM b WHERE g>2) ORDER BY k;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[(NULL), (1), (2)]`。调用 HIT，返回 `[]`。

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387936）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:6701fbd6806eeb2 semantics:e44d30cfbb127b45 */
SELECT __spm_c_2 AS k FROM (SELECT __spm_t_0.k AS __spm_c_2 FROM (SELECT k
  FROM internal.spm_rule_examples_1230.a) __spm_t_0 LEFT SEMI JOIN[BROADCAST] (SELECT *
  FROM (SELECT * FROM internal.spm_rule_examples_1230.b
  WHERE (g > _spm_const_var(1, 'INT'))) __spm_t_1) __spm_t_2 ON true
  ORDER BY __spm_c_2 ASC NULLS FIRST) __spm_t_3 ORDER BY __spm_c_2 ASC NULLS FIRST;
```

</details>

<a id="r35"></a>

### 35. 校验只有 MARK 比较的哈希连接

源码 [FindHashConditionForJoin.java](fe/fe-core/src/main/java/org/apache/doris/nereids/rules/rewrite/FindHashConditionForJoin.java#L65)

**如果不处理。** 投影中的 IN 即使没有普通 ON 等值键，也要能决定用什么表达式探测、用什么表达式建表。如果只在新增普通哈希条件时检查，就可能放过不满足执行要求的标记键。NULL-aware 反连接也要求恰好一个哈希比较。

**当前处理。** [按输入方向整理等号](fe/fe-core/src/main/java/org/apache/doris/nereids/rules/rewrite/FindHashConditionForJoin.java#L110)，检查探测端和构建端是否分别依赖合法的输入列。两端都可以是 `isConstant()` 的表达式，继续排除非确定性表达式。要求无参数常量会让下例在创建时被拒绝。现在冻结 SQL 把参数留在 MARK_CONDITION 中，换参后按调用值探测，右表的 NULL 参与三值判断。

```sql
CREATE SESSION BASELINE PLAN
  "SELECT a.k,1 IN (SELECT k FROM b) AS m FROM a ORDER BY a.k";

SELECT a.k,1 IN (SELECT k FROM b) AS m FROM a ORDER BY a.k;
SELECT a.k,3 IN (SELECT k FROM b) AS m FROM a ORDER BY a.k;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[(NULL, 1), (1, 1), (2, 1)]`。换为 3 后仍然 HIT，右表没有 3 但含 NULL，返回 `[(NULL, NULL), (1, NULL), (2, NULL)]`。

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387915）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:66b2384e04f85029 semantics:e44d30cfbb127b45 */
SELECT __spm_c_3 AS k, __spm_c_1 AS m
FROM (SELECT __spm_c_3, __spm_c_1
      FROM (SELECT __spm_c_1 AS __spm_c_1, __spm_t_0.k AS __spm_c_3
            FROM (SELECT k FROM internal.spm_rule_examples_1230.a) __spm_t_0
            LEFT SEMI MARK JOIN[BROADCAST]
                 (SELECT k FROM internal.spm_rule_examples_1230.b) __spm_t_1
            MARK_CONDITION((__spm_t_1.k = _spm_const_var(1, 'INT')))
            MARK_SLOT __spm_c_1 ON true) __spm_t_2
      ORDER BY __spm_c_3 ASC NULLS FIRST) __spm_t_3
ORDER BY __spm_c_3 ASC NULLS FIRST;
```

</details>

#### 探测键来自左表

```sql
CREATE SESSION BASELINE PLAN
  "SELECT a.k,a.k IN (SELECT k FROM b WHERE g>1) AS m FROM a ORDER BY a.k";

SELECT a.k,a.k IN (SELECT k FROM b WHERE g>1) AS m FROM a ORDER BY a.k;
SELECT a.k,a.k IN (SELECT k FROM b WHERE g>0) AS m FROM a ORDER BY a.k;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[(NULL, NULL), (1, 0), (2, 1)]`。调用 HIT，返回 `[(NULL, NULL), (1, 1), (2, 1)]`。

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387962）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:6701fbd6806eeb2 semantics:e44d30cfbb127b45 */
SELECT __spm_c_3 AS k, __spm_c_1 AS m FROM (SELECT __spm_c_3, __spm_c_1
  FROM (SELECT __spm_c_1 AS __spm_c_1, __spm_t_0.k AS __spm_c_3 FROM (SELECT k
  FROM internal.spm_rule_examples_1230.a) __spm_t_0 LEFT SEMI MARK JOIN[BROADCAST] (SELECT k
  FROM (SELECT * FROM internal.spm_rule_examples_1230.b
  WHERE (g > _spm_const_var(1, 'INT'))) __spm_t_1) __spm_t_2
  MARK_CONDITION((__spm_t_0.k = __spm_t_2.k)) MARK_SLOT __spm_c_1 ON true) __spm_t_3
  ORDER BY __spm_c_3 ASC NULLS FIRST) __spm_t_4 ORDER BY __spm_c_3 ASC NULLS FIRST;
```

</details>

<a id="r36"></a>

### 36. NOT IN 保留右侧出现 NULL 时的否决作用

源码 [InApplyToJoin.java](fe/fe-core/src/main/java/org/apache/doris/nereids/rules/rewrite/InApplyToJoin.java#L122)

**如果不处理。** 创建值 1 使子查询输出 4、1、1，外层 k=2 不在其中。改为 200 后，非严格的 TINYINT 转换产生 NULL。此时 2 没有匹配值，但不能证明它不在集合中。普通反连接只检查是否有 TRUE，会错误留下 2 和外层 NULL。

**当前处理。** 非关联过滤保留 LEFT NULL_AWARE ANTI JOIN。关联补例只在同组比较，NOT ((等号) <=> FALSE) 让 TRUE 或 UNKNOWN 都能阻止反连接输出。组内为空时没有行能阻止输出。投影 IN 使用标记表达三值，需多次比较的非确定性探测表达式先按外行计算一次，最后隐藏辅助列。判定相关性也使用实际剩下的过滤条件。

```sql
CREATE SESSION BASELINE PLAN
  "SELECT k FROM a WHERE k NOT IN (SELECT CAST(COALESCE(v,1) AS TINYINT) FROM b) ORDER BY k";

SELECT k FROM a WHERE k NOT IN (SELECT CAST(COALESCE(v,1) AS TINYINT) FROM b) ORDER BY k;
SELECT k FROM a WHERE k NOT IN (SELECT CAST(COALESCE(v,200) AS TINYINT) FROM b) ORDER BY k;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[(2)]`。调用 HIT，返回 `[]`。

**对照 SQL**

```sql
SET enable_spm_rewrite=false;
SELECT a.k FROM a LEFT ANTI JOIN b ON a.k=CAST(COALESCE(b.v,200) AS TINYINT) ORDER BY a.k;
-- 返回 [(NULL), (2)]
```

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387937）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:66b2384e04f85029 semantics:e44d30cfbb127b45 */
SELECT __spm_c_3 AS k FROM (SELECT __spm_t_0.k AS __spm_c_3 FROM (SELECT k
  FROM internal.spm_rule_examples_1230.a) __spm_t_0
  LEFT NULL_AWARE ANTI JOIN[BROADCAST] (SELECT CAST(coalesce(v, _spm_const_var(1, 'INT')) AS TINYINT) AS __spm_c_1
  FROM internal.spm_rule_examples_1230.b) __spm_t_1 ON (__spm_t_0.k = __spm_t_1.__spm_c_1)
  ORDER BY __spm_c_3 ASC NULLS FIRST) __spm_t_2 ORDER BY __spm_c_3 ASC NULLS FIRST;
```

</details>

#### 仅同组 NULL 能阻止相关 NOT IN 输出

```sql
CREATE SESSION BASELINE PLAN
  "SELECT a.k FROM a WHERE a.k NOT IN (SELECT b.v FROM b WHERE b.g=a.g AND b.g>1) ORDER BY a.k";

SELECT a.k FROM a WHERE a.k NOT IN (SELECT b.v FROM b WHERE b.g=a.g AND b.g>1) ORDER BY a.k;
SELECT a.k FROM a WHERE a.k NOT IN (SELECT b.v FROM b WHERE b.g=a.g AND b.g>2) ORDER BY a.k;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[(NULL), (1)]`。调用 HIT，返回 `[(NULL), (1), (2)]`。

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387963）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:6701fbd6806eeb2 semantics:e44d30cfbb127b45 */
SELECT __spm_c_2 AS k FROM (SELECT __spm_c_2 FROM (SELECT __spm_t_0.k AS __spm_c_2
  FROM (SELECT g, k FROM internal.spm_rule_examples_1230.a) __spm_t_0
  LEFT ANTI JOIN[BROADCAST] (SELECT g, v FROM (SELECT * FROM internal.spm_rule_examples_1230.b
  WHERE (g > _spm_const_var(1, 'INT'))) __spm_t_1) __spm_t_2
  ON (NOT (((__spm_t_0.k = __spm_t_2.v) <=> FALSE))) AND (__spm_t_2.g = __spm_t_0.g)) __spm_t_3
  ORDER BY __spm_c_2 ASC NULLS FIRST) __spm_t_4 ORDER BY __spm_c_2 ASC NULLS FIRST;
```

</details>

<a id="r37"></a>

### 37. 把右侧 MARK 探测转为左侧嵌套循环探测

源码 [LogicalJoinToNestedLoopJoin.java](fe/fe-core/src/main/java/org/apache/doris/nereids/rules/implementation/LogicalJoinToNestedLoopJoin.java#L35)

**如果不处理。** `a.k<b.k` 不能用普通等值哈希连接。RIGHT SEMI MARK 要给每个 b 行计算标记。若仍把 b 放在构建侧，嵌套循环的构建端收尾阶段不能为每个 b 行产生正确标记，空探测输入时尤其明显。

**当前处理。** 交换两侧，把 b 作为左侧探测输入，改为 LEFT SEMI MARK，保留原来的小于关系。对 b.k=2 有 a.k=1，标记为 1。对 b.k=1 或 NULL 均无成立的小于关系，标记为 0。可以在冻结 SQL 中直接看到 b 排在 a 前面。

```sql
CREATE SESSION BASELINE PLAN
  "SELECT b.k,m FROM a RIGHT SEMI MARK JOIN b MARK_SLOT m ON a.k<b.k ORDER BY b.k";

SELECT b.k,m FROM a RIGHT SEMI MARK JOIN b MARK_SLOT m ON a.k<b.k ORDER BY b.k;
```

**创建成功，冻结成功。** 同一 SQL 命中，返回 `[(NULL, 0), (1, 0), (2, 1)]`。

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387938）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:99914b932bd37a50 semantics:e44d30cfbb127b45 */
SELECT __spm_c_3 AS k, __spm_c_1 AS m FROM (SELECT __spm_c_1 AS __spm_c_1, __spm_t_0.k AS __spm_c_3
  FROM (SELECT k FROM internal.spm_rule_examples_1230.b) __spm_t_0
  LEFT SEMI MARK JOIN[BROADCAST] (SELECT k
  FROM internal.spm_rule_examples_1230.a) __spm_t_1 MARK_SLOT __spm_c_1
  ON (__spm_t_1.k < __spm_t_0.k) ORDER BY __spm_c_3 ASC NULLS FIRST) __spm_t_2
  ORDER BY __spm_c_3 ASC NULLS FIRST;
```

</details>

<a id="r38"></a>

### 38. 保留 CROSS MARK 上方引用右表的过滤

源码 [PushDownFilterThroughJoin.java](fe/fe-core/src/main/java/org/apache/doris/nereids/rules/rewrite/PushDownFilterThroughJoin.java#L133)

**如果不处理。** b 中没有 k>3 的行。若只把条件下推到 b，构建侧会变空，CROSS MARK 仍能为每个 a 行生成一行，标记为 FALSE。没有上层过滤就会多出三行。

**当前处理。** 检查下推目标时保护右侧引用，保留对连接输出的判断。冻结 SQL 先把 b.k 投影出来，再在外层执行大于比较。主例两次都没有结果。对照把条件只写入右子查询，三个左行全部出现，标记均为 0。

```sql
CREATE SESSION BASELINE PLAN
  "SELECT a.k,m FROM a CROSS MARK JOIN b MARK_SLOT m WHERE b.k>2 ORDER BY a.k";

SELECT a.k,m FROM a CROSS MARK JOIN b MARK_SLOT m WHERE b.k>2 ORDER BY a.k;
SELECT a.k,m FROM a CROSS MARK JOIN b MARK_SLOT m WHERE b.k>3 ORDER BY a.k;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[]`。调用 HIT，返回 `[]`。

**对照 SQL**

```sql
SET enable_spm_rewrite=false;
SELECT a.k,m FROM a CROSS MARK JOIN (SELECT k FROM b WHERE k>3) s MARK_SLOT m ORDER BY a.k;
-- 返回 [(NULL, 0), (1, 0), (2, 0)]
```

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387939）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:6701fbd6806eeb2 semantics:e44d30cfbb127b45 */
SELECT __spm_c_3 AS k, __spm_c_1 AS m FROM (SELECT __spm_c_3, __spm_c_1 FROM (SELECT *
  FROM (SELECT __spm_c_1 AS __spm_c_1, __spm_t_0.k AS __spm_c_3, __spm_t_1.k AS __spm_c_9
  FROM (SELECT k FROM internal.spm_rule_examples_1230.a) __spm_t_0
  CROSS MARK JOIN[BROADCAST] (SELECT k
  FROM internal.spm_rule_examples_1230.b) __spm_t_1 MARK_SLOT __spm_c_1) __spm_t_2
  WHERE (__spm_c_9 > _spm_const_var(1, 'INT'))) __spm_t_3) __spm_t_5
  ORDER BY __spm_c_3 ASC NULLS FIRST;
```

</details>

<a id="r39"></a>

### 39. 避免把 CROSS MARK 上的 WHERE 当成匹配条件

源码 [PushFilterInsideJoin.java](fe/fe-core/src/main/java/org/apache/doris/nereids/rules/rewrite/PushFilterInsideJoin.java#L50)

**如果不处理。** WHERE a.k=b.k 在连接产生行后执行，只有 TRUE 才留下。若把等值关系只用于生成匹配标记，a.k 为 NULL 的行可能仍然输出，附带 FALSE。这里条件同时引用两边，和第 38 项单侧过滤不同。

**当前处理。** 遇到这种标记连接，保留连接外的 WHERE。冻结 SQL 能看到两个键从内层传到外层参与比较，只返回 1、2。对照使用合法的 LEFT SEMI MARK JOIN 展示只计算匹配标记的效果，第一行额外出现。这是语义对照，未把非法 ON 写到 CROSS JOIN 上。

```sql
CREATE SESSION BASELINE PLAN
  "SELECT a.k,m FROM a CROSS MARK JOIN b MARK_SLOT m WHERE a.k=b.k ORDER BY a.k";

SELECT a.k,m FROM a CROSS MARK JOIN b MARK_SLOT m WHERE a.k=b.k ORDER BY a.k;
```

**创建成功，冻结成功。** 同一 SQL 命中，返回 `[(1, 1), (2, 1)]`。

**对照 SQL**

```sql
SET enable_spm_rewrite=false;
SELECT a.k,m FROM a LEFT SEMI MARK JOIN b MARK_SLOT m ON a.k=b.k ORDER BY a.k;
-- 返回 [(NULL, 0), (1, 1), (2, 1)]
```

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387940）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:99914b932bd37a50 semantics:e44d30cfbb127b45 */
SELECT __spm_c_3 AS k, __spm_c_1 AS m FROM (SELECT __spm_c_3, __spm_c_1 FROM (SELECT *
  FROM (SELECT __spm_c_1 AS __spm_c_1, __spm_t_0.k AS __spm_c_3, __spm_t_1.k AS __spm_c_9
  FROM (SELECT k FROM internal.spm_rule_examples_1230.a) __spm_t_0
  CROSS MARK JOIN[BROADCAST] (SELECT k
  FROM internal.spm_rule_examples_1230.b) __spm_t_1 MARK_SLOT __spm_c_1) __spm_t_2
  WHERE (__spm_c_3 = __spm_c_9)) __spm_t_3 ORDER BY __spm_c_3 ASC NULLS FIRST) __spm_t_4
  ORDER BY __spm_c_3 ASC NULLS FIRST;
```

</details>

<a id="r40"></a>

### 40. 让 ASSERT_ROWS 下推尊重 JOIN 的分发要求

源码 [PushDownJoinOnAssertNumRows.java](fe/fe-core/src/main/java/org/apache/doris/nereids/rules/rewrite/PushDownJoinOnAssertNumRows.java#L92)

**如果不处理。** 上层只用 a.g 与单行子查询 u 比较，优化器有机会先连接 a 和 u。如果底层 a、b 已要求 SHUFFLE，把 u 先接入 a 会改变该 HINT 对应的输入。上下层出现标记连接时，换序还会改变计算标记的行集。

**当前处理。** 上下任一层带分发 HINT 或不适合移动的 MARK 语义时跳过这次下推。主例先 a JOIN[SHUFFLE] b，再接 u。补例只去掉 HINT，实测先 a JOIN[BROADCAST] u，再接 b。两种顺序都返回 1、2，差别在输入顺序和分发，不能只用行值判断。这项检查对普通规划也生效。

```sql
CREATE SESSION BASELINE PLAN
  "SELECT a.k FROM a JOIN [shuffle] b ON a.k=b.k JOIN ASSERT_ROWS (SELECT DISTINCT g+3 AS hi FROM c WHERE k=2) u ON a.g<=u.hi ORDER BY a.k";

SELECT a.k FROM a JOIN [shuffle] b ON a.k=b.k JOIN ASSERT_ROWS (SELECT DISTINCT g+3 AS hi FROM c
  WHERE k=2) u ON a.g<=u.hi ORDER BY a.k;
SELECT a.k FROM a JOIN [shuffle] b ON a.k=b.k JOIN ASSERT_ROWS (SELECT DISTINCT g+4 AS hi FROM c
  WHERE k=2) u ON a.g<=u.hi ORDER BY a.k;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[(1), (2)]`。调用 HIT，返回 `[(1), (2)]`。

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387941）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:90cda562f3bd8020 semantics:e44d30cfbb127b45 */
SELECT __spm_c_2 AS k FROM (SELECT __spm_c_2 FROM (SELECT *
  FROM (SELECT __spm_c_2, __spm_c_1 AS __spm_c_13
  FROM (SELECT __spm_t_0.g AS __spm_c_1, __spm_t_0.k AS __spm_c_2 FROM (SELECT g, k
  FROM internal.spm_rule_examples_1230.a) __spm_t_0 INNER JOIN[SHUFFLE] (SELECT k
  FROM internal.spm_rule_examples_1230.b) __spm_t_1
  ON (__spm_t_0.k = __spm_t_1.k)) __spm_t_2) __spm_t_3 INNER JOIN[BROADCAST] ASSERT_ROWS (SELECT hi
  FROM (SELECT (g + _spm_const_var(2, 'BIGINT')) AS hi FROM (SELECT *
  FROM internal.spm_rule_examples_1230.c WHERE (k = _spm_const_var(1, 'INT'))) __spm_t_4) __spm_t_5
  GROUP BY hi) __spm_t_6 ON (__spm_c_13 <= hi)) __spm_t_7
  ORDER BY __spm_c_2 ASC NULLS FIRST) __spm_t_8 ORDER BY __spm_c_2 ASC NULLS FIRST;
```

</details>

#### 去掉分发 HINT 后的实际顺序

```sql
CREATE SESSION BASELINE PLAN
  "SELECT a.k FROM a JOIN b ON a.k=b.k JOIN ASSERT_ROWS (SELECT DISTINCT g+3 AS hi FROM c WHERE k=2) u ON a.g<=u.hi ORDER BY a.k";

SELECT a.k FROM a JOIN b ON a.k=b.k JOIN ASSERT_ROWS (SELECT DISTINCT g+3 AS hi FROM c WHERE k=2) u
  ON a.g<=u.hi ORDER BY a.k;
SELECT a.k FROM a JOIN b ON a.k=b.k JOIN ASSERT_ROWS (SELECT DISTINCT g+4 AS hi FROM c WHERE k=2) u
  ON a.g<=u.hi ORDER BY a.k;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[(1), (2)]`。调用 HIT，返回 `[(1), (2)]`。

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387968）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:90cda562f3bd8020 semantics:e44d30cfbb127b45 */
SELECT __spm_c_4 AS k FROM (SELECT __spm_c_4 FROM (SELECT __spm_t_5.k AS __spm_c_4 FROM (SELECT k
  FROM (SELECT * FROM (SELECT k, g AS __spm_c_1 FROM internal.spm_rule_examples_1230.a) __spm_t_0
  INNER JOIN[BROADCAST] ASSERT_ROWS (SELECT hi FROM (SELECT (g + _spm_const_var(2, 'BIGINT')) AS hi
  FROM (SELECT * FROM internal.spm_rule_examples_1230.c
  WHERE (k = _spm_const_var(1, 'INT'))) __spm_t_1) __spm_t_2 GROUP BY hi) __spm_t_3
  ON (__spm_c_1 <= hi)) __spm_t_4) __spm_t_5 INNER JOIN[BROADCAST] (SELECT k
  FROM internal.spm_rule_examples_1230.b) __spm_t_6 ON (__spm_t_5.k = __spm_t_6.k)) __spm_t_7
  ORDER BY __spm_c_4 ASC NULLS FIRST) __spm_t_8 ORDER BY __spm_c_4 ASC NULLS FIRST;
```

</details>

**命中后的物理计划。** 主例下层为分区哈希连接 `INNER JOIN(PARTITIONED)`，上层为嵌套循环连接。补例下层为嵌套循环连接，上层为广播哈希连接 `INNER JOIN(BROADCAST)`。冻结文本里非等值连接旁的 BROADCAST 不能单独证明执行时使用了哈希连接。

## 非空推导与谓词传播

[SPMCaptureRules](fe/fe-core/src/main/java/org/apache/doris/nereids/spm/SPMCaptureRules.java) 沿列来源检查重新绑定后能否保持类型。占位符的转换目标只用于准入，不会强制把实参转换为该类型。额外添加的条件也必须对每次允许的调用都成立。

<a id="r41"></a>

### 41. 用拒绝补空行的条件判断能否消除外连接

源码 [EliminateOuterJoin.java](fe/fe-core/src/main/java/org/apache/doris/nereids/rules/rewrite/EliminateOuterJoin.java#L53)

**如果不处理。** 如果 b 没有匹配行，COALESCE(b.v,0)>1 为假，改成 COALESCE(b.v,2)>1 就为真。若按创建值把 LEFT JOIN 固定为 INNER JOIN，a.k 为 NULL 的未匹配行已经消失，回放即使重新计算过滤也找不回来。

**当前处理。** 这里沿用 inferNotNullSlots，文件本身仅调整调用排版。主例冻结保留 LEFT OUTER JOIN，改成 2 后得到三行，内连接对照少了 (NULL,NULL)。补例 ABS(b.v)>1 对补空行总为 UNKNOWN，可化为 INNER JOIN。关键在于整个表达式能否拒绝 NULL，仅看其中引用了 b.v 不够。

```sql
CREATE SESSION BASELINE PLAN
  "SELECT a.k,b.v FROM a LEFT JOIN b ON a.k=b.k WHERE COALESCE(b.v,0)>1 ORDER BY a.k";

SELECT a.k,b.v FROM a LEFT JOIN b ON a.k=b.k WHERE COALESCE(b.v,0)>1 ORDER BY a.k;
SELECT a.k,b.v FROM a LEFT JOIN b ON a.k=b.k WHERE COALESCE(b.v,2)>1 ORDER BY a.k;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[(1, 4)]`。调用 HIT，返回 `[(NULL, NULL), (1, 4), (2, NULL)]`。

**对照 SQL**

```sql
SET enable_spm_rewrite=false;
SELECT a.k,b.v FROM a JOIN b ON a.k=b.k WHERE COALESCE(b.v,2)>1 ORDER BY a.k;
-- 返回 [(1, 4), (2, NULL)]
```

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387942）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:ba1fcc178b841fae semantics:e44d30cfbb127b45 */
SELECT __spm_c_2 AS k, __spm_c_11 AS v FROM (SELECT __spm_c_2, __spm_c_11 FROM (SELECT *
  FROM (SELECT __spm_t_0.k AS __spm_c_2, __spm_t_1.v AS __spm_c_11 FROM (SELECT k
  FROM internal.spm_rule_examples_1230.a) __spm_t_0 LEFT OUTER JOIN[BROADCAST] (SELECT k, v
  FROM internal.spm_rule_examples_1230.b) __spm_t_1 ON (__spm_t_0.k = __spm_t_1.k)) __spm_t_2
  WHERE (coalesce(__spm_c_11, _spm_const_var(1, 'INT')) > _spm_const_var(2, 'INT'))) __spm_t_3
  ORDER BY __spm_c_2 ASC NULLS FIRST) __spm_t_4 ORDER BY __spm_c_2 ASC NULLS FIRST;
```

</details>

#### 拒绝所有补空行的 ABS

```sql
CREATE SESSION BASELINE PLAN
  "SELECT a.k FROM a LEFT JOIN b ON a.k=b.k WHERE ABS(b.v)>1 ORDER BY a.k";

SELECT a.k FROM a LEFT JOIN b ON a.k=b.k WHERE ABS(b.v)>1 ORDER BY a.k;
SELECT a.k FROM a LEFT JOIN b ON a.k=b.k WHERE ABS(b.v)>4 ORDER BY a.k;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[(1)]`。调用 HIT，返回 `[]`。

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387966）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:6701fbd6806eeb2 semantics:e44d30cfbb127b45 */
SELECT __spm_c_2 AS k FROM (SELECT __spm_c_2 FROM (SELECT __spm_t_0.k AS __spm_c_2 FROM (SELECT k
  FROM internal.spm_rule_examples_1230.a) __spm_t_0 INNER JOIN[BROADCAST] (SELECT k FROM (SELECT *
  FROM internal.spm_rule_examples_1230.b
  WHERE (abs(v) > _spm_const_var(1, 'BIGINT'))) __spm_t_1) __spm_t_2
  ON (__spm_t_0.k = __spm_t_2.k)) __spm_t_3 ORDER BY __spm_c_2 ASC NULLS FIRST) __spm_t_4
  ORDER BY __spm_c_2 ASC NULLS FIRST;
```

</details>

<a id="r42"></a>

### 42. 从内连接的等号推导输入非空

源码 [InferJoinNotNull.java](fe/fe-core/src/main/java/org/apache/doris/nereids/rules/rewrite/InferJoinNotNull.java#L58)

**如果不处理。** a.k=b.k 成立需要两端都有值。没有提前推导时，NULL 键仍不能通过等号，但可能参与前面的扫描或连接估算。若把这条结论推广到依靠右表 NULL 区分 UNKNOWN 的标记连接，又可能把 UNKNOWN 变成 FALSE。

**当前处理。** 这个文件也只调整了共享推导入口的排版，继续按连接类型和条件推导非空。对照把两侧 IS NOT NULL 明写出来，结果仍为 k=2。推导出来的冗余过滤可能在后续被移除，因此不要求最终文本一定有两个 IS NOT NULL。

```sql
CREATE SESSION BASELINE PLAN
  "SELECT a.k FROM a JOIN b ON a.k=b.k WHERE a.g>0 ORDER BY a.k";

SELECT a.k FROM a JOIN b ON a.k=b.k WHERE a.g>0 ORDER BY a.k;
SELECT a.k FROM a JOIN b ON a.k=b.k WHERE a.g>1 ORDER BY a.k;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[(1), (2)]`。调用 HIT，返回 `[(2)]`。

**对照 SQL**

```sql
SET enable_spm_rewrite=false;
SELECT a.k FROM a JOIN b ON a.k=b.k WHERE a.g>1 AND a.k IS NOT NULL AND b.k IS NOT NULL
  ORDER BY a.k;
-- 返回 [(2)]
```

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387943）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:6701fbd6806eeb2 semantics:e44d30cfbb127b45 */
SELECT __spm_c_2 AS k FROM (SELECT __spm_c_2 FROM (SELECT __spm_t_1.k AS __spm_c_2 FROM (SELECT k
  FROM (SELECT * FROM internal.spm_rule_examples_1230.a
  WHERE (g > _spm_const_var(1, 'INT'))) __spm_t_0) __spm_t_1 INNER JOIN[BROADCAST] (SELECT k
  FROM internal.spm_rule_examples_1230.b) __spm_t_2 ON (__spm_t_1.k = __spm_t_2.k)) __spm_t_3
  ORDER BY __spm_c_2 ASC NULLS FIRST) __spm_t_4 ORDER BY __spm_c_2 ASC NULLS FIRST;
```

</details>

<a id="r43"></a>

### 43. 通过等值键复制带参数的 IN 和 LIKE

源码 [InferPredicateByReplace.java](fe/fe-core/src/main/java/org/apache/doris/nereids/rules/rewrite/InferPredicateByReplace.java#L107)

**如果不处理。** a.k=b.k 时，左侧 IN 可以限制右侧扫描。只接受 Literal 就无法识别列表占位符。若改成复制创建时的两项，回放时右侧仍按旧集合筛选。模式字符串同样可能在调用时改变。

**当前处理。** 替换前确认比较界、模式或 IN 选项不依赖当前行，识别可能包在 CAST 下的列表占位符。把列替换成右表的等值列，整个参数表达式保持原样。主例两侧共享列表 ID 1，一次换成三项。补例两个 s 列共享模式，a% 换为 x% 后结果从 NULL 键行变为 k=2。

```sql
CREATE SESSION BASELINE PLAN
  "SELECT a.k FROM a JOIN b ON a.k=b.k WHERE a.k IN (1,2) ORDER BY a.k";

SELECT a.k FROM a JOIN b ON a.k=b.k WHERE a.k IN (1,2) ORDER BY a.k;
SELECT a.k FROM a JOIN b ON a.k=b.k WHERE a.k IN (2,3,4) ORDER BY a.k;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[(1), (2)]`。调用 HIT，返回 `[(2)]`。

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387944）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:bc6e79d395d3250f semantics:e44d30cfbb127b45 */
SELECT __spm_c_2 AS k FROM (SELECT __spm_c_2 FROM (SELECT __spm_t_1.k AS __spm_c_2 FROM (SELECT k
  FROM (SELECT * FROM internal.spm_rule_examples_1230.a
  WHERE k IN (_spm_const_list(1, 'INT'))) __spm_t_0) __spm_t_1 INNER JOIN[BROADCAST] (SELECT k
  FROM (SELECT * FROM internal.spm_rule_examples_1230.b
  WHERE k IN (_spm_const_list(1, 'INT'))) __spm_t_2) __spm_t_3
  ON (__spm_t_1.k = __spm_t_3.k)) __spm_t_4 ORDER BY __spm_c_2 ASC NULLS FIRST) __spm_t_5
  ORDER BY __spm_c_2 ASC NULLS FIRST;
```

</details>

#### 两侧共享 LIKE 的模式参数

```sql
CREATE SESSION BASELINE PLAN
  "SELECT a.k FROM a JOIN b ON a.s=b.s WHERE a.s LIKE 'a%' ORDER BY a.k";

SELECT a.k FROM a JOIN b ON a.s=b.s WHERE a.s LIKE 'a%' ORDER BY a.k;
SELECT a.k FROM a JOIN b ON a.s=b.s WHERE a.s LIKE 'x%' ORDER BY a.k;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[(NULL)]`。调用 HIT，返回 `[(2)]`。

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387967）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:7640ab5a57d8354c semantics:e44d30cfbb127b45 */
SELECT __spm_c_2 AS k FROM (SELECT __spm_c_2 FROM (SELECT __spm_t_1.k AS __spm_c_2
  FROM (SELECT k, s FROM (SELECT * FROM internal.spm_rule_examples_1230.a
  WHERE s LIKE _spm_const_var(1)) __spm_t_0) __spm_t_1 INNER JOIN[BROADCAST] (SELECT s FROM (SELECT *
  FROM internal.spm_rule_examples_1230.b WHERE s LIKE _spm_const_var(1)) __spm_t_2) __spm_t_3
  ON (__spm_t_1.s = __spm_t_3.s)) __spm_t_4 ORDER BY __spm_c_2 ASC NULLS FIRST) __spm_t_5
  ORDER BY __spm_c_2 ASC NULLS FIRST;
```

</details>

<a id="r44"></a>

### 44. 控制 JOIN 谓词向哪一侧传播

源码 [InferPredicates.java](fe/fe-core/src/main/java/org/apache/doris/nereids/rules/rewrite/InferPredicates.java#L93)

**如果不处理。** 创建时 a.k>1 包含了 a.k>0 的约束，但换成 a.k>2 后第一项更严格。若先合并范围再推导，原始参数就会丢失。若从外连接非保留侧反向过滤保留侧，又会删除本应补空的行。

**当前处理。** 捕获从子树拉取未合并的条件，仅通过类型稳定的同型等值键做替换。把 `1<a.k` 这类条件规范为列在左侧，再按原生 JOIN 方向分发。内连接可以双向，左外连接只向右，右外连接只向左。跳过 MARK、ASOF 和 CROSS。主例两侧都保存同一对下界，换参后没有行通过。对照只保留旧的强条件，错误留下 2。

```sql
CREATE SESSION BASELINE PLAN
  "SELECT a.k FROM a JOIN b ON a.k=b.k WHERE a.k>0 AND a.k>1 ORDER BY a.k";

SELECT a.k FROM a JOIN b ON a.k=b.k WHERE a.k>0 AND a.k>1 ORDER BY a.k;
SELECT a.k FROM a JOIN b ON a.k=b.k WHERE a.k>2 AND a.k>1 ORDER BY a.k;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[(2)]`。调用 HIT，返回 `[]`。

**对照 SQL**

```sql
SET enable_spm_rewrite=false;
SELECT a.k FROM a JOIN b ON a.k=b.k WHERE a.k>1 ORDER BY a.k;
-- 返回 [(2)]
```

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387945）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:31beb09cda5e9995 semantics:e44d30cfbb127b45 */
SELECT __spm_c_2 AS k FROM (SELECT __spm_c_2 FROM (SELECT __spm_t_1.k AS __spm_c_2 FROM (SELECT k
  FROM (SELECT * FROM internal.spm_rule_examples_1230.a WHERE ((k > _spm_const_var(1, 'INT'))
  AND (k > _spm_const_var(2, 'INT')))) __spm_t_0) __spm_t_1 INNER JOIN[BROADCAST] (SELECT k
  FROM (SELECT * FROM internal.spm_rule_examples_1230.b WHERE ((k > _spm_const_var(1, 'INT'))
  AND (k > _spm_const_var(2, 'INT')))) __spm_t_2) __spm_t_3 ON (__spm_t_1.k = __spm_t_3.k)) __spm_t_4
  ORDER BY __spm_c_2 ASC NULLS FIRST) __spm_t_5 ORDER BY __spm_c_2 ASC NULLS FIRST;
```

</details>

<a id="r45"></a>

### 45. 向上提供谓词时保留空输入与 NULL

源码 [PullUpPredicates.java](fe/fe-core/src/main/java/org/apache/doris/nereids/rules/rewrite/PullUpPredicates.java#L86)

**如果不处理。** 所有参与 MAX(k) 的 k 都大于 2，不代表输出 x 必然大于 2。没有 GROUP BY 时，即使输入空也要返回一行 NULL。对照把 x>2 加到外层，原本的一行 NULL 被删掉。

**当前处理。** 标量聚合向上提供的约束要允许 x IS NULL。分组补例中，已有分组的 MAX 可继承相应边界。只对能继承该约束的聚合处理，不能把输入上界任意套到 SUM。对单行投影、普通投影和 UNION 常量行，还要保证表达式可重复、可比较且覆盖所有可能值。可空表达式需使用 NULL 安全等号或保留 IS NULL。捕获传入保留输入谓词的策略，让第 44 项决定后续传播。

```sql
CREATE SESSION BASELINE PLAN
  "SELECT MAX(k) AS x FROM t WHERE k>1";

SELECT MAX(k) AS x FROM t WHERE k>1;
SELECT MAX(k) AS x FROM t WHERE k>2;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[(2)]`。调用 HIT，返回 `[(NULL)]`。

**对照 SQL**

```sql
SET enable_spm_rewrite=false;
SELECT x FROM (SELECT MAX(k) AS x FROM t WHERE k>2) q WHERE x>2;
-- 返回 []
```

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387946）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:6701fbd6806eeb2 semantics:e44d30cfbb127b45 */
SELECT max(k) AS x FROM (SELECT k FROM (SELECT * FROM internal.spm_rule_examples_1230.t
  WHERE (k > _spm_const_var(1, 'INT'))) __spm_t_0) __spm_t_1;
```

</details>

#### 分组 MAX 参与连接

```sql
CREATE SESSION BASELINE PLAN
  "SELECT a.k FROM a JOIN (SELECT MAX(k) AS x FROM b WHERE k>1 GROUP BY g) m ON a.k=m.x ORDER BY a.k";

SELECT a.k FROM a JOIN (SELECT MAX(k) AS x FROM b WHERE k>1 GROUP BY g) m ON a.k=m.x ORDER BY a.k;
SELECT a.k FROM a JOIN (SELECT MAX(k) AS x FROM b WHERE k>0 GROUP BY g) m ON a.k=m.x ORDER BY a.k;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[(2)]`。调用 HIT，返回 `[(1), (2)]`。

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387969）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:6701fbd6806eeb2 semantics:e44d30cfbb127b45 */
SELECT __spm_c_2 AS k FROM (SELECT __spm_c_2 FROM (SELECT __spm_t_1.k AS __spm_c_2 FROM (SELECT k
  FROM (SELECT * FROM internal.spm_rule_examples_1230.a
  WHERE (k > _spm_const_var(1, 'INT'))) __spm_t_0) __spm_t_1 INNER JOIN[BROADCAST] (SELECT x
  FROM (SELECT g, max(k) AS x FROM (SELECT g, k FROM (SELECT * FROM internal.spm_rule_examples_1230.b
  WHERE (k > _spm_const_var(1, 'INT'))) __spm_t_2) __spm_t_3 GROUP BY g) __spm_t_4) __spm_t_5
  ON (__spm_t_1.k = __spm_t_5.x)) __spm_t_6 ORDER BY __spm_c_2 ASC NULLS FIRST) __spm_t_7
  ORDER BY __spm_c_2 ASC NULLS FIRST;
```

</details>

<a id="r46"></a>

### 46. 提取 CASE 的必要条件前先证明分支类型

源码 [JoinExtractOrFromCaseWhen.java](fe/fe-core/src/main/java/org/apache/doris/nereids/rules/rewrite/JoinExtractOrFromCaseWhen.java#L163)

**如果不处理。** 主例的 CASE 把 INT 与字符串对齐为字符值。b.k=2 时选择 a.k=2，字符比较 '2'>'10' 为真。若额外推导出数值比较 a.k>10 或 '0'>'10'，两项都为假。即使原 ON 仍在，预过滤也已删掉 (2,2)。

**当前处理。** 对分支来源做类型稳定性检查，不能证明重新绑定后仍按同样类型比较时，不加额外 OR。补例两个分支分别为 INT 列 a.k 和 a.v，可添加 k=参数 OR v=参数，仍保留 IF 决定本次选哪一列。换成 4 后只有 a.v=4 且 b.k>1 不成立的组合通过。

```sql
CREATE SESSION BASELINE PLAN
  "SELECT a.k,b.k FROM a JOIN b ON CASE WHEN b.k>1 THEN a.k ELSE '0' END>'1' ORDER BY a.k,b.k";

SELECT a.k,b.k FROM a JOIN b ON CASE WHEN b.k>1 THEN a.k ELSE '0' END>'1' ORDER BY a.k,b.k;
SELECT a.k,b.k FROM a JOIN b ON CASE WHEN b.k>1 THEN a.k ELSE '0' END>'10' ORDER BY a.k,b.k;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[(2, 2)]`。调用 HIT，返回 `[(2, 2)]`。

**对照 SQL**

```sql
SET enable_spm_rewrite=false;
SELECT a.k,b.k FROM a JOIN b ON CASE WHEN b.k>1 THEN a.k ELSE '0' END>'10' WHERE a.k>10 OR '0'>'10'
  ORDER BY a.k,b.k;
-- 返回 []
```

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387947）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:1c2c30b0c4d89306 semantics:e44d30cfbb127b45 */
SELECT __spm_c_4 AS k, __spm_c_10 AS k FROM (SELECT __spm_c_4, __spm_c_10
  FROM (SELECT __spm_t_0.k AS __spm_c_4, __spm_t_1.k AS __spm_c_10 FROM (SELECT k, k AS __spm_c_1
  FROM internal.spm_rule_examples_1230.a) __spm_t_0
  INNER JOIN[BROADCAST] (SELECT k, (k > _spm_const_var(1, 'INT')) AS __spm_c_2
  FROM internal.spm_rule_examples_1230.b) __spm_t_1
  ON (if(__spm_t_1.__spm_c_2, __spm_t_0.__spm_c_1, _spm_const_var(2, 'TEXT')) > _spm_const_var(3))) __spm_t_2
  ORDER BY __spm_c_4 ASC NULLS FIRST, __spm_c_10 ASC NULLS FIRST) __spm_t_3
  ORDER BY __spm_c_4 ASC NULLS FIRST, __spm_c_10 ASC NULLS FIRST;
```

</details>

#### 两个分支都是稳定的 INT 列

```sql
CREATE SESSION BASELINE PLAN
  "SELECT a.k,b.k FROM a JOIN b ON CASE WHEN b.k>1 THEN a.k ELSE a.v END=2 ORDER BY a.k,b.k";

SELECT a.k,b.k FROM a JOIN b ON CASE WHEN b.k>1 THEN a.k ELSE a.v END=2 ORDER BY a.k,b.k;
SELECT a.k,b.k FROM a JOIN b ON CASE WHEN b.k>1 THEN a.k ELSE a.v END=4 ORDER BY a.k,b.k;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[(2, 2)]`。调用 HIT，返回 `[(1, NULL), (1, 1)]`。

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387964）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:31beb09cda5e9995 semantics:e44d30cfbb127b45 */
SELECT __spm_c_9 AS k, __spm_c_3 AS k FROM (SELECT __spm_c_9, __spm_c_3
  FROM (SELECT __spm_t_0.k AS __spm_c_3, __spm_t_2.k AS __spm_c_9
  FROM (SELECT k, (k > _spm_const_var(1, 'INT')) AS __spm_c_1
  FROM internal.spm_rule_examples_1230.b) __spm_t_0 INNER JOIN[BROADCAST] (SELECT k, v FROM (SELECT *
  FROM internal.spm_rule_examples_1230.a WHERE ((k = _spm_const_var(2, 'INT'))
  OR (v = _spm_const_var(2, 'INT')))) __spm_t_1) __spm_t_2
  ON (if(__spm_t_0.__spm_c_1, __spm_t_2.k, __spm_t_2.v) = _spm_const_var(2, 'INT'))) __spm_t_3
  ORDER BY __spm_c_9 ASC NULLS FIRST, __spm_c_3 ASC NULLS FIRST) __spm_t_4
  ORDER BY __spm_c_9 ASC NULLS FIRST, __spm_c_3 ASC NULLS FIRST;
```

</details>

## 集合操作、扫描与向量排序

集合的类型对齐、分支内的分发约束和用户指定的扫描范围都要在正确的层级生效。下列对照分别检查集合边界、连接数量、行值和扫描选择。

<a id="r47"></a>

### 47. 保留嵌套集合的合并判定

源码 [MergeSetOperations.java](fe/fe-core/src/main/java/org/apache/doris/nereids/rules/rewrite/MergeSetOperations.java#L69)

**如果不处理。** 主例可合并的是右侧子树 b INTERSECT c。如果只检查左侧 a，就发现不了右侧的集合关系。这种遗漏会少一次扁平化机会，不能据此断定结果行有误。

**当前处理。** 这次把原辅助函数的左右子节点判断直接放到规则匹配条件里，逻辑仍然是任一侧可合并即可。捕获阶段另外禁用集合合并，冻结 SQL 仍有括号内的右侧 INTERSECT。换参后 c 只有 k=2 能通过，三者交集为 2。这里没有引入新的结果差异。

```sql
CREATE SESSION BASELINE PLAN
  "SELECT k FROM a INTERSECT (SELECT k FROM b INTERSECT SELECT k FROM c WHERE g>0) ORDER BY k";

SELECT k FROM a INTERSECT (SELECT k FROM b INTERSECT SELECT k FROM c WHERE g>0) ORDER BY k;
SELECT k FROM a INTERSECT (SELECT k FROM b INTERSECT SELECT k FROM c WHERE g>1) ORDER BY k;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[(NULL), (1), (2)]`。调用 HIT，返回 `[(2)]`。

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387948）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:6701fbd6806eeb2 semantics:e44d30cfbb127b45 */
SELECT k FROM (SELECT * FROM ((SELECT k FROM (SELECT g, k, s, ts, v, vec
  FROM internal.spm_rule_examples_1230.a) __spm_t_0) INTERSECT (SELECT k FROM ((SELECT k
  FROM (SELECT g, k, s, ts, v, vec FROM internal.spm_rule_examples_1230.b) __spm_t_1)
  INTERSECT (SELECT k FROM (SELECT g, k, s, ts, v, vec FROM (SELECT *
  FROM internal.spm_rule_examples_1230.c
  WHERE (g > _spm_const_var(1, 'INT'))) __spm_t_2) __spm_t_3)) __spm_t_4)) __spm_t_5
  ORDER BY k ASC NULLS FIRST) __spm_t_6 ORDER BY k ASC NULLS FIRST;
```

</details>

<a id="r48"></a>

### 48. 防止公共 JOIN 上提改变 HINT 的输入

源码 [PullUpJoinFromUnionAll.java](fe/fe-core/src/main/java/org/apache/doris/nereids/rules/rewrite/PullUpJoinFromUnionAll.java#L515)

**如果不处理。** 两个分支都连接 b，也都写了 BROADCAST。若先合并 a、c 的输入再与 b 连接，原本两处分别指定的分发对象就变成一处，JOIN 数量和作用范围都发生变化。仅比较两个 HINT 的字符串是否相同不足以判断能否合并。

**当前处理。** 捕获禁用这类上提。普通改写也会检查参与合并的连接是否带分发 HINT，避免回放再把它们合在一起。冻结 SQL 含两个 JOIN[BROADCAST]。调用让两个分支都取 g=2，UNION ALL 保留两个 2。重复行验证集合语义，两个 JOIN 要通过计划核对。

```sql
CREATE SESSION BASELINE PLAN
  "SELECT a.k FROM a JOIN [broadcast] b ON a.k=b.k WHERE a.g=1 UNION ALL SELECT c.k FROM c JOIN [broadcast] b ON c.k=b.k WHERE c.g=2 ORDER BY k";

SELECT a.k FROM a JOIN [broadcast] b ON a.k=b.k WHERE a.g=1 UNION ALL SELECT c.k
  FROM c JOIN [broadcast] b ON c.k=b.k WHERE c.g=2 ORDER BY k;
SELECT a.k FROM a JOIN [broadcast] b ON a.k=b.k WHERE a.g=2 UNION ALL SELECT c.k
  FROM c JOIN [broadcast] b ON c.k=b.k WHERE c.g=2 ORDER BY k;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[(1), (2)]`。调用 HIT，返回 `[(2), (2)]`。

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387949）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:31beb09cda5e9995 semantics:e44d30cfbb127b45 */
SELECT k FROM (SELECT * FROM ((SELECT __spm_c_2 AS k
  FROM (SELECT __spm_c_1, __spm_c_2, __spm_c_3, __spm_c_4, __spm_c_5, __spm_c_6, __spm_c_7, __spm_c_8, __spm_c_9, __spm_c_10, __spm_c_11, __spm_c_12
  FROM (SELECT __spm_t_1.g AS __spm_c_1, __spm_t_1.k AS __spm_c_2, __spm_t_1.s AS __spm_c_3, __spm_t_1.ts AS __spm_c_4, __spm_t_1.v AS __spm_c_5, __spm_t_1.vec AS __spm_c_6, __spm_t_2.g AS __spm_c_7, __spm_t_2.k AS __spm_c_8, __spm_t_2.s AS __spm_c_9, __spm_t_2.ts AS __spm_c_10, __spm_t_2.v AS __spm_c_11, __spm_t_2.vec AS __spm_c_12
  FROM (SELECT g, k, s, ts, v, vec FROM (SELECT * FROM internal.spm_rule_examples_1230.a
  WHERE (g = _spm_const_var(1, 'INT'))) __spm_t_0) __spm_t_1
  INNER JOIN[BROADCAST] (SELECT g, k, s, ts, v, vec FROM internal.spm_rule_examples_1230.b) __spm_t_2
  ON (__spm_t_1.k = __spm_t_2.k)) __spm_t_3) __spm_t_4) UNION ALL (SELECT __spm_c_14 AS k
  FROM (SELECT __spm_c_13, __spm_c_14, __spm_c_15, __spm_c_16, __spm_c_17, __spm_c_18, __spm_c_19, __spm_c_20, __spm_c_21, __spm_c_22, __spm_c_23, __spm_c_24
  FROM (SELECT __spm_t_6.g AS __spm_c_13, __spm_t_6.k AS __spm_c_14, __spm_t_6.s AS __spm_c_15, __spm_t_6.ts AS __spm_c_16, __spm_t_6.v AS __spm_c_17, __spm_t_6.vec AS __spm_c_18, __spm_t_7.g AS __spm_c_19, __spm_t_7.k AS __spm_c_20, __spm_t_7.s AS __spm_c_21, __spm_t_7.ts AS __spm_c_22, __spm_t_7.v AS __spm_c_23, __spm_t_7.vec AS __spm_c_24
  FROM (SELECT g, k, s, ts, v, vec FROM (SELECT * FROM internal.spm_rule_examples_1230.c
  WHERE (g = _spm_const_var(2, 'INT'))) __spm_t_5) __spm_t_6
  INNER JOIN[BROADCAST] (SELECT g, k, s, ts, v, vec FROM internal.spm_rule_examples_1230.b) __spm_t_7
  ON (__spm_t_6.k = __spm_t_7.k)) __spm_t_8) __spm_t_9)) __spm_t_10
  ORDER BY k ASC NULLS FIRST) __spm_t_11 ORDER BY k ASC NULLS FIRST;
```

</details>

**命中后的物理计划。** 换参 EXPLAIN 包含两个 `VHASH JOIN`，两处均显示 `INNER JOIN(BROADCAST)`，仍分别位于两个分支。

<a id="r49"></a>

### 49. 过滤穿过集合前检查每个分支的类型

源码 [PushDownFilterThroughSetOperation.java](fe/fe-core/src/main/java/org/apache/doris/nereids/rules/rewrite/PushDownFilterThroughSetOperation.java#L84)

**如果不处理。** UNION ALL 先把 INT 的 1 与字符串列统一为文本。换参后 '1' 与 '01' 不同，只应留下 b.s 的 '01'。若把裸条件直接放到整数分支，1='01' 按数值比较为真，结果多了 '1'。普通规划可以在保留必要转换的前提下下推，风险来自反编译剥离隐式对齐。

**当前处理。** 捕获逐个验证过滤形态、引用列和各支来源，连 UNION ALL 也要检查。主例把 x=参数留在集合上方。补例两侧都是稳定的 INT 基表列，可以分别应用同一比较。适用的比较、由它们组成的 OR 和生成的列非空条件仍需通过结构检查。

```sql
CREATE SESSION BASELINE PLAN
  "SELECT x FROM (SELECT k AS x FROM a UNION ALL SELECT s FROM b) u WHERE x='1'";

SELECT x FROM (SELECT k AS x FROM a UNION ALL SELECT s FROM b) u WHERE x='1';
SELECT x FROM (SELECT k AS x FROM a UNION ALL SELECT s FROM b) u WHERE x='01';
```

**创建成功，冻结成功。** 原值 HIT，返回 `[('1')]`。调用 HIT，返回 `[('01')]`。

**对照 SQL**

```sql
SET enable_spm_rewrite=false;
SELECT k AS x FROM a WHERE k='01' UNION ALL SELECT s FROM b WHERE s='01' ORDER BY x;
-- 返回 [('01'), ('1')]
```

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427388050）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:4c23f439bfb25bdd semantics:e44d30cfbb127b45 */
SELECT x FROM ((SELECT x FROM (SELECT g, k, s, ts, v, vec, k AS x
  FROM internal.spm_rule_examples_1230.a) __spm_t_0) UNION ALL (SELECT s AS x
  FROM (SELECT g, k, s, ts, v, vec FROM internal.spm_rule_examples_1230.b) __spm_t_1)) __spm_t_2
  WHERE (x = _spm_const_var(1));
```

</details>

#### 两侧 INT 列都能接收过滤

```sql
CREATE SESSION BASELINE PLAN
  "SELECT k FROM (SELECT k FROM a UNION ALL SELECT k FROM b) u WHERE k>1 ORDER BY k";

SELECT k FROM (SELECT k FROM a UNION ALL SELECT k FROM b) u WHERE k>1 ORDER BY k;
SELECT k FROM (SELECT k FROM a UNION ALL SELECT k FROM b) u WHERE k>0 ORDER BY k;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[(2), (2)]`。调用 HIT，返回 `[(1), (1), (2), (2)]`。

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387965）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:6701fbd6806eeb2 semantics:e44d30cfbb127b45 */
SELECT k FROM (SELECT * FROM ((SELECT k FROM (SELECT g, k, s, ts, v, vec FROM (SELECT *
  FROM internal.spm_rule_examples_1230.a WHERE (k > _spm_const_var(1, 'INT'))) __spm_t_0) __spm_t_1)
  UNION ALL (SELECT k FROM (SELECT g, k, s, ts, v, vec FROM (SELECT *
  FROM internal.spm_rule_examples_1230.b
  WHERE (k > _spm_const_var(1, 'INT'))) __spm_t_2) __spm_t_3)) __spm_t_4
  ORDER BY k ASC NULLS FIRST) __spm_t_5 ORDER BY k ASC NULLS FIRST;
```

</details>

直接执行 `SELECT '01'='1',1='01','2'>'10',2>'10'` 得到 `(0,1,1,0)`。前两列解释本例，后两列解释第 46 项。

<a id="r50"></a>

### 50. 结果 CAST 放在 UNION 公共类型确定之后

源码 [PushProjectThroughUnion.java](fe/fe-core/src/main/java/org/apache/doris/nereids/rules/rewrite/PushProjectThroughUnion.java#L75)

**如果不处理。** 两行 1 和 2.50 要先选择公共小数类型。把 1 改为 3，经过集合对齐得到 3.00，转文本仍有两位小数。若先在各分支转文本，整数直接得到 '3'，再 UNION 也无法恢复这两位小数。

**当前处理。** 两个投影下推入口共用判断，捕获时不把此类结果 CAST 拆到分支。冻结文本写成外层 CAST(x AS TEXT)，两项的 DECIMALV3(5,2) 目标用于准入。回放先绑定 UNION 再转文本。对照输出列也是字符串，单查最终列类型发现不了内容差异。

```sql
CREATE SESSION BASELINE PLAN
  "SELECT CAST(x AS STRING) AS s FROM (SELECT 1 AS x UNION ALL SELECT 2.50) u ORDER BY s";

SELECT CAST(x AS STRING) AS s FROM (SELECT 1 AS x UNION ALL SELECT 2.50) u ORDER BY s;
SELECT CAST(x AS STRING) AS s FROM (SELECT 3 AS x UNION ALL SELECT 2.50) u ORDER BY s;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[('1.00'), ('2.50')]`。调用 HIT，返回 `[('2.50'), ('3.00')]`。

**对照 SQL**

```sql
SET enable_spm_rewrite=false;
SELECT CAST(3 AS STRING) AS s UNION ALL SELECT CAST(2.50 AS STRING) ORDER BY s;
-- 返回 [('2.50'), ('3')]
```

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387951）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:9aebf5415b0305c2 semantics:e44d30cfbb127b45 */
SELECT s FROM (SELECT CAST(x AS TEXT) AS s FROM (SELECT _spm_const_var(1, 'DECIMALV3(5, 2)') AS x
  UNION ALL SELECT _spm_const_var(2, 'DECIMALV3(5, 2)') AS x) __spm_t_0
  ORDER BY s ASC NULLS FIRST) __spm_t_1 ORDER BY s ASC NULLS FIRST;
```

</details>

<a id="r51"></a>

### 51. 区分用户限定的扫描范围和优化器裁剪结果

源码 [LogicalOlapScanToPhysicalOlapScan.java](fe/fe-core/src/main/java/org/apache/doris/nereids/rules/implementation/LogicalOlapScanToPhysicalOlapScan.java#L76)

**如果不处理。** p1 有 1，p2 有 11。原 SQL 只允许读 p1。若反编译漏写 PARTITION(p1)，改成 k>1 后就会读到 p2 的 11。反方向把优化器按创建值裁剪出来的分区写成用户限制，又可能挡住调用本应读取的分区。

**当前处理。** 逻辑扫描转物理扫描时单独传递手工选择的分区和 Tablet 信息。冻结 SQL 明写 p1，因此新的条件返回空集。用户写出的 TABLET 列表也属于这一类约束。普通谓词产生的裁剪结果应由本次规划计算。

本次 `SHOW TABLETS FROM pt` 查到的一个 Tablet 为 `1798624084675`，执行 `SELECT k FROM pt TABLET(1798624084675) ORDER BY k` 返回 1。该 ID 随建表变化。

```sql
CREATE SESSION BASELINE PLAN
  "SELECT k FROM pt PARTITION(p1) WHERE k>0 ORDER BY k";

SELECT k FROM pt PARTITION(p1) WHERE k>0 ORDER BY k;
SELECT k FROM pt PARTITION(p1) WHERE k>1 ORDER BY k;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[(1)]`。调用 HIT，返回 `[]`。

**对照 SQL**

```sql
SET enable_spm_rewrite=false;
SELECT k FROM pt WHERE k>1 ORDER BY k;
-- 返回 [(11)]
```

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387952）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:6701fbd6806eeb2 semantics:e44d30cfbb127b45 */
SELECT k FROM (SELECT * FROM internal.spm_rule_examples_1230.pt PARTITION(p1)
  WHERE (k > _spm_const_var(1, 'INT')) ORDER BY k ASC NULLS FIRST) __spm_t_0
  ORDER BY k ASC NULLS FIRST;
```

</details>

<a id="r52"></a>

### 52. 向量 TopN 下推需要本次实际查询向量

源码 [PushDownVectorTopNIntoOlapScan.java](fe/fe-core/src/main/java/org/apache/doris/nereids/rules/rewrite/PushDownVectorTopNIntoOlapScan.java#L130)

**如果不处理。** 创建向量 [1,2] 离 k=1 最近，换成 [3,2] 后最近行是 k=2。如果扫描阶段提前用旧向量固定唯一候选，外层再按新向量排序也拿不回已经裁掉的行。仅凭每行使用同一个向量无法证明它跨调用不变。

**当前处理。** 距离函数的索引侧需要直接列引用，探测侧要求未参数化常量。捕获时保留距离表达式、数组占位符和 LIMIT 1。回放拿到具体向量后再判断能否下推。此例用普通数组列验证换参改变首行，表上没有 ANN 索引，未验证索引扫描。

```sql
CREATE SESSION BASELINE PLAN
  "SELECT k FROM t ORDER BY L2_DISTANCE_APPROXIMATE(vec,[1.0,2.0]) LIMIT 1";

SELECT k FROM t ORDER BY L2_DISTANCE_APPROXIMATE(vec,[1.0,2.0]) LIMIT 1;
SELECT k FROM t ORDER BY L2_DISTANCE_APPROXIMATE(vec,[3.0,2.0]) LIMIT 1;
```

**创建成功，冻结成功。** 原值 HIT，返回 `[(1)]`。调用 HIT，返回 `[(2)]`。

<details>
<summary>查看实际 PLAN_SQL（基线 ID 4611686018427387953）</summary>

```sql
/* SPM_FREEZE_V1 */ /* roles:bc061bd4c8c6f8f3 semantics:e44d30cfbb127b45 */
SELECT k
  FROM (SELECT k, l2_distance_approximate(vec, _spm_const_var(1, 'ARRAY<FLOAT>')) AS __spm_c_1
  FROM internal.spm_rule_examples_1230.t) __spm_t_0 ORDER BY __spm_c_1 ASC NULLS FIRST LIMIT 1;
```

</details>
