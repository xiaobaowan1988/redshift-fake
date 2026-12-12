# redshift-fake

一个类 Redshift 的列存 MPP 分析引擎，用 Go 从零实现。设计按 [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) 的 0 → 9 步演进：
先做单机列存与向量化执行的“树干”，再长出分布式 Shuffle、外置元数据、代码生成、MVCC、WLM 和湖仓能力。

同一套执行路径同时服务单进程模式（进程内模拟多个 Worker）和多进程集群模式（Coordinator + Worker，通过 HTTP 下发计划片段、TCP 交换数据）。

## 快速开始

```bash
go build -o rsf ./cmd/rsf

# 生成 100 万行 50 列的 orders 表（DISTKEY customer_id，SORTKEY year,month），同时写出第 0 步的行存文件 orders.tbl
./rsf gen -dir data -rows 1000000

# 交互式 SQL（单进程，4 个模拟 Worker）
./rsf sql -dir data -workers 4
./rsf sql -dir data -e "EXPLAIN ANALYZE SELECT region, sum(amount) FROM orders WHERE year = 2024 GROUP BY region"

# 第 0 步行存 vs 列存 MPP：结果逐行校验，打印耗时和读取字节数
./rsf bench -dir data "SELECT region, count(*), sum(amount) FROM orders WHERE year = 2024 AND month = 3 GROUP BY region"

# 查看表的文件、分桶与 Zone Map
./rsf inspect -dir data -table orders

# 以 PostgreSQL 协议对外服务（psql / JDBC / pgx / psycopg 直接连接）
./rsf serve -dir data -listen 127.0.0.1:5439
psql -h 127.0.0.1 -p 5439 -U admin -d dev
./rsf serve -dir data -auth scram-sha-256 -users admin:secret   # 也支持 password（明文）、md5
```

多进程集群：

```bash
./rsf meta -addr 127.0.0.1:7000 -data meta.json             # 元数据服务（etcd 替身）
./rsf worker -meta 127.0.0.1:7000 -objects objs &            # 启动任意多个 Worker（可加 -cache DIR 启用本地块缓存）
./rsf worker -meta 127.0.0.1:7000 -objects objs &
./rsf coordinator -meta 127.0.0.1:7000 -objects objs         # 无状态 Coordinator，可多活
```

`objs` 目录模拟共享对象存储（S3/OSS）；所有进程看到的是同一份不可变数据文件。

## 实现对照表

| 步骤 | 能力 | 代码 |
|---|---|---|
| 0 | 行存文件、逐行解释执行；同时作为全部测试的正确性基准（oracle） | `internal/rowstore` |
| 1 | `.col` 列存格式：RowGroup、NullBitmap、Offsets+Bytes、Footer/Trailer、Zone Map、SORTKEY | `internal/colfile` |
| 2 | 1024 行向量批、SelectionVector、无分支过滤核、延迟物化、Push-based 流水线 + 线程池 morsel 并行 | `internal/vector` `internal/expr` `internal/exec` |
| 3 | MPP：DISTKEY/EVEN/ALL 分布、按代价选择 co-located / 广播 / 单边或双边 Shuffle 的 Join、两阶段聚合（DISTINCT 聚合在 Worker 端先去重）；Worker 进程 + TCP 数据交换（独占连接池、有界队列反压） | `internal/plan/distribute.go` `internal/exec/exchange.go` `internal/cluster` |
| 4 | 存算分离：不可变对象 + JSON Manifest；etcd 式元数据服务（CAS、TTL Lease）；目录指针 CAS 提交实现多表原子事务；Worker 租约注册，宕机后剔除重算 | `internal/storage` `internal/meta` `internal/catalog` `internal/cluster` |
| 5 | 代码生成：Scan→Filter→Project→内连接探测→Agg 融合为一个 C 循环（GROUP BY 开放寻址哈希表，整数 / 浮点 / 字符串分组键，DISTINCT 聚合的去重集合；连接构建侧由解释器建表，生成代码用与引擎逐位一致的哈希函数直接探测），后台编译、按源码哈希缓存 `.so`，dlopen + cgo 调用 | `internal/codegen` |
| 6 | CBO：ANALYZE（HyperLogLog NDV、等深直方图、空值率）、选择率估计、DP 连接重排；物化视图（含上卷改写）；结果缓存 | `internal/plan/cost.go` `internal/engine/mv.go` `internal/engine/dml.go` |
| 7 | MVCC：删除向量（DELETE）、UPDATE = 打删除标记 + 追加；快照隔离事务（BEGIN/COMMIT/ROLLBACK），追加可 rebase、冲突时先提交者胜；VACUUM 合并重排 + 带宽限期的 GC | `internal/engine/txn.go` `internal/engine/dml.go` `internal/catalog` |
| 8 | 溢写：Grace Hash Join、外排序、分区聚合；WLM 队列（短查询加速、按槽位分配内存）+ 并发扩展（临时集群直接读共享存储） | `internal/exec/spill.go` `internal/engine/wlm.go` |
| 9 | 本地 LRU 块缓存（RMS 式冷热分层）；外部表 Parquet / CSV / Iceberg（Spectrum 式，行组统计参与剪枝）、COPY 入湖；Datashare 跨命名空间零拷贝只读共享 | `internal/storage/cache.go` `internal/format` `internal/catalog` |

## SQL 支持

- 查询：`[WITH cte AS (…), …] SELECT [DISTINCT] … FROM … WHERE … GROUP BY … HAVING … ORDER BY … LIMIT n`；
  连接：`[INNER] JOIN`、`LEFT / RIGHT / FULL [OUTER] JOIN`、`CROSS JOIN`、逗号连接；派生表 `(SELECT …) alias(cols)`。
- 子查询：标量子查询、`[NOT] IN (SELECT …)`、`[NOT] EXISTS (…)`，可以出现在 SELECT / WHERE / HAVING 中，支持相关子查询
  （去相关为分组聚合 + 左连接 / 半连接 / 反连接 / 标记连接，`NOT IN` 按 SQL 三值逻辑处理 NULL）；非相关标量子查询先执行一次再代入。
- 窗口函数：`row_number rank dense_rank percent_rank cume_dist ntile lag lead first_value last_value` 以及
  `count/sum/avg/min/max … OVER (PARTITION BY … ORDER BY … [ROWS|RANGE BETWEEN … AND …])`。
- 表达式：`+ - * / % ||`、比较、`AND/OR/NOT`、`IS [NOT] NULL`、`[NOT] IN`、`[NOT] LIKE`、`BETWEEN`、`CASE`、`CAST`/`::`、
  `count/sum/avg/min/max`（均可带 `DISTINCT`）、`abs round floor ceil sqrt ln exp lower upper trim length substr concat regexp_like coalesce nvl`。
- DDL：`CREATE TABLE … DISTSTYLE EVEN|KEY|ALL DISTKEY(c) SORTKEY(c, …)`、`CREATE TABLE … AS SELECT`、
  `CREATE EXTERNAL TABLE … STORED AS PARQUET|CSV|ICEBERG LOCATION '…' [WITH HEADER]`、`CREATE / REFRESH / DROP MATERIALIZED VIEW`、`DROP TABLE`。
- DML：`INSERT VALUES / SELECT`、`COPY t FROM 'path' [CSV|PARQUET] [IGNOREHEADER] [DELIMITER 'x']`、`DELETE`、`UPDATE`、`VACUUM [t]`、`ANALYZE [t]`。
- 其它：`BEGIN/COMMIT/ROLLBACK`、`EXPLAIN [ANALYZE]`、`SHOW tables|queues|queries|workers|settings`、
  `SET join_reorder|codegen|result_cache|mv_rewrite|wlm_queue|query_memory|threads = …`、
  `CREATE DATASHARE s`、`ALTER DATASHARE s ADD TABLE t`、`CREATE DATABASE d FROM DATASHARE s`（之后用 `d.t` 访问）。

## 五层语法兼容流水线

客户端到执行器之间的前端按五层组织，每层只解决一类兼容问题：

| 层 | 职责 | 代码 |
|---|---|---|
| 1 PG Wire Protocol v3 | 启动包（SSLRequest 回 `N`）、trust / 明文 / MD5 / SCRAM-SHA-256 认证、ParameterStatus（`server_version 8.0.2` 等，`SET` 后增量上报）、BackendKeyData + CancelRequest、Simple Query（一条消息多语句）、Extended Query 全流程（Parse / Bind / Describe / Execute / Sync / Close / Flush，具名语句与 portal、`$n` 参数、参数与结果的二进制格式、`Execute` 行数上限 + PortalSuspended、出错后跳到 Sync）、SQLSTATE 错误码、ReadyForQuery 事务状态 `I/T/E` | `internal/pgwire` |
| 2 Redshift 方言预词法 | 在 libpg_query 的 token 流上剥离 / 记录 `DISTKEY SORTKEY [INTERLEAVED] DISTSTYLE ENCODE IDENTITY BACKUP`、`TOP n`、`LISTAGG(DISTINCT …)`，`COPY` / `UNLOAD` / `CREATE EXTERNAL TABLE` 走专用解析器 | `internal/sql/prelex.go` `internal/sql/parser.go` |
| 3 pg_query_go AST | 真正的 PostgreSQL 17 语法树翻译为引擎 AST：CTE、集合运算、`OFFSET`、`USING`、`NULLS FIRST/LAST`、视图、`SELECT INTO`、`PREPARE / EXECUTE / DEALLOCATE` | `internal/sql/pg.go` |
| 4 Binder | `DATE / TIMESTAMP / SUPER` 类型与隐式转换、约 80 个 Redshift 函数（`GETDATE DATEADD DATEDIFF DATE_TRUNC NVL NVL2 DECODE LISTAGG MEDIAN PERCENTILE_CONT JSON_EXTRACT_PATH_TEXT` …）、`INTERVAL` 运算、SUPER 路径导航、PK / UNIQUE / FK 只记录不强制、`NOT NULL` / `DEFAULT` / `IDENTITY` 生效 | `internal/plan/rsbind.go` `internal/expr/funcs.go` |
| 5 虚拟系统目录 | `pg_catalog.*`（`pg_class pg_attribute pg_type pg_namespace pg_constraint pg_attrdef pg_index pg_collation pg_inherits` …）、`information_schema.*`、`pg_table_def`、`svv_table_info`、`stl_query`、`stl_load_errors`，足以让 psql 的 `\dt` / `\d t` 与 JDBC `getColumns` 正常工作 | `internal/engine/syscat.go` |

协议层把 `$n` 参数按声明类型（未声明时按无类型字符串字面量）代入语句文本后交给同一条解析路径，因此扩展协议与简单协议的语义完全一致；
未加别名的输出列按 PostgreSQL 规则命名（`count`、`sum`、`?column?` …）。

## 测试

```bash
go test ./...          # 加 -race 亦全部通过
```

- `internal/engine`：27 条基础查询（连接、聚合、排序、HAVING、DISTINCT、CASE 等）和约 50 条进阶查询（外连接、相关 / 非相关子查询、CTE、派生表、窗口函数、DISTINCT 聚合），在 1/3/4 个 Worker、有无 ANALYZE、有无连接重排、强制溢写等配置下，逐一与第 0 步逐行解释器比对；另含 DML、事务隔离与冲突、物化视图改写与结果缓存失效、Datashare、WLM 并发扩展、外部表（Parquet / CSV / Iceberg 多快照）与块缓存测试。
- `internal/cluster`：真实 TCP 集群，结果与单进程模式比对；Worker 崩溃（租约未过期）后查询自动剔除并重算，新 Worker 加入即被使用。
- `internal/pgwire`：用 pgx 在五种执行模式（缓存语句 / 缓存 Describe / Describe+Exec / Exec / 简单协议）下跑带类型参数、NULL、LIMIT 参数、DML、错误恢复的查询；四种认证方式（含错误密码 28P01）；事务状态与 ParameterStatus；逐条消息驱动的扩展协议（二进制结果、PortalSuspended、出错跳到 Sync）；CancelRequest；若装有 psql 则直接跑真实 psql 的 `\dt` / `\d`。
- `internal/codegen`：编译内核（GROUP BY、字符串过滤与分组、DISTINCT 聚合、单 / 多表内连接及其残余条件）与向量化解释器结果一致；GC 压力下的 cgo 指针安全；编译缓存命中。

## Iceberg 外部表

`STORED AS ICEBERG LOCATION 'prefix/'` 读取当前快照：`metadata/version-hint.text`（或编号最大的 `*.metadata.json`）→ 当前快照的
manifest list（Avro）→ manifest（Avro，跳过 DELETED 条目）→ Parquet / Avro 数据文件。元数据里的绝对 URI（如 `s3://bucket/wh/t/data/x.parquet`）
按表的 `location` 映射到 LOCATION 前缀之下。

- 行级删除（v2）：位置删除文件与等值删除文件按序列号语义生效（位置删除作用于序列号 ≤ 自身的数据文件，等值删除作用于序列号更小的数据文件），
  在扫描时转换为删除向量。
- 模式演进：按 field-id 映射列（改名、增删列都正确），数据文件没有 field-id 时退回按列名映射。
- 嵌套结构：Parquet / Avro 的 struct 字段展开为点号路径列（`CREATE EXTERNAL TABLE … (s STRUCT<a INT, b VARCHAR>)`，查询 `t.s.a` 或 `s.a`）。

Avro 容器文件由内置的最小编解码器读写（null / deflate 编码）；`format.WriteIcebergTable` 可以为已有的数据文件写出 Iceberg v2 元数据
（含删除文件和多快照），测试即用它构造表。

## 实现边界

以下是仍然存在的限制（使用时会得到明确的错误，或安静地回退到解释执行）：

- 协议层不提供 TLS（SSLRequest 一律回 `N`）、不支持 `COPY FROM STDIN / TO STDOUT` 子协议与函数调用协议；
  未声明类型的参数在 ParameterDescription 中报告为 OID 0（驱动按值类型编码），numeric 的二进制参数格式不支持。

- 代码生成只覆盖以扫描表为探测侧的内连接；外连接、半 / 反连接，字符串上的 `min/max`、字符串 `CASE` 和 `LIKE` 等表达式，以及构建侧可能超出内存预算的连接仍走向量化解释器（结果一致）。
- 外部表不支持 ARRAY / MAP（Parquet 的 repeated 字段）列和 ORC 格式。
- 相关子查询：外层列不能出现在 RIGHT / FULL JOIN 的 ON 子句里；`JOIN … ON` 中不能写子查询。
