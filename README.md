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
| 3 | MPP：DISTKEY/EVEN/ALL 分布、按代价选择 co-located / 广播 / 单边或双边 Shuffle 的 Join、两阶段聚合；Worker 进程 + TCP 数据交换（独占连接池、有界队列反压） | `internal/plan/distribute.go` `internal/exec/exchange.go` `internal/cluster` |
| 4 | 存算分离：不可变对象 + JSON Manifest；etcd 式元数据服务（CAS、TTL Lease）；目录指针 CAS 提交实现多表原子事务；Worker 租约注册，宕机后剔除重算 | `internal/storage` `internal/meta` `internal/catalog` `internal/cluster` |
| 5 | 代码生成：Scan→Filter→Project→Agg（含 GROUP BY 的开放寻址哈希表）融合为一个 C 循环，后台编译、按源码哈希缓存 `.so`，dlopen + cgo 调用 | `internal/codegen` |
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

## 测试

```bash
go test ./...          # 加 -race 亦全部通过
```

- `internal/engine`：27 条基础查询（连接、聚合、排序、HAVING、DISTINCT、CASE 等）和约 50 条进阶查询（外连接、相关 / 非相关子查询、CTE、派生表、窗口函数、DISTINCT 聚合），在 1/3/4 个 Worker、有无 ANALYZE、有无连接重排、强制溢写等配置下，逐一与第 0 步逐行解释器比对；另含 DML、事务隔离与冲突、物化视图改写与结果缓存失效、Datashare、WLM 并发扩展、外部表（Parquet / CSV / Iceberg 多快照）与块缓存测试。
- `internal/cluster`：真实 TCP 集群，结果与单进程模式比对；Worker 崩溃（租约未过期）后查询自动剔除并重算，新 Worker 加入即被使用。
- `internal/codegen`：编译内核（含 GROUP BY）与向量化解释器结果一致；GC 压力下的 cgo 指针安全；编译缓存命中。

## Iceberg 外部表

`STORED AS ICEBERG LOCATION 'prefix/'` 读取当前快照：`metadata/version-hint.text`（或编号最大的 `*.metadata.json`）→ 当前快照的
manifest list（Avro）→ manifest（Avro，跳过 DELETED 条目）→ Parquet 数据文件。元数据里的绝对 URI（如 `s3://bucket/wh/t/data/x.parquet`）
按表的 `location` 映射到 LOCATION 前缀之下。Avro 容器文件由内置的最小解码器读取（null / deflate 编码）；
`format.WriteIcebergTable` 可以为已有的 Parquet 文件写出 Iceberg v2 元数据，测试即用它构造多快照表。

## 实现边界

以下是有意保留的简化，不影响上面列出的功能：

- 代码生成的 GROUP BY 只处理整数 / 布尔分组键；字符串分组键、DISTINCT 聚合和连接查询仍走向量化解释器（两者结果一致）。
- 外部表只读扁平列；Iceberg 只支持 Parquet 数据文件、按列名映射，含行级删除文件（delete files）的快照会报错。
- 相关子查询只支持引用直接外层查询的列，相关条件需出现在子查询的 WHERE 中；`RANGE` 窗口帧不支持带偏移量的边界。
