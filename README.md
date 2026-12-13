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

登录用户：`-users` 列出的用户和内置的 `admin` 是超级用户；其余用户须先用 `CREATE USER name PASSWORD '…'` 建立
（密码至少 8 位，含大小写字母和数字，也可给 `md5…` 哈希或 `PASSWORD DISABLE`），按所选认证方式校验密码，并遵守
`VALID UNTIL`、`CONNECTION LIMIT` 与 `ALTER USER … SET`。未知用户即使在 trust 模式下也会被拒绝（`28000`）。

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
| 5 | 代码生成：Scan→Filter→Project→内连接探测→Agg 融合为一个 C 循环（GROUP BY 开放寻址哈希表，整数 / 浮点 / 字符串分组键，DISTINCT 聚合的去重集合；连接构建侧由解释器建表，生成代码用与引擎逐位一致的哈希函数直接探测），后台编译、按源码哈希缓存 `.so`（一次性命令退出前等编译完成，下次直接加载），dlopen + cgo 调用 | `internal/codegen` |
| 6 | CBO：ANALYZE（HyperLogLog NDV、等深直方图、空值率、最常见值 MCV）、选择率估计、DP 连接重排；物化视图（含上卷改写）；结果缓存 | `internal/plan/cost.go` `internal/engine/mv.go` `internal/engine/dml.go` |
| 7 | MVCC：删除向量（DELETE）、UPDATE = 打删除标记 + 追加；快照隔离事务（BEGIN/COMMIT/ROLLBACK），追加可 rebase、冲突时先提交者胜；VACUUM 按桶阈值（默认 95%，`TO n PERCENT`）合并重排 + 带宽限期的 GC | `internal/engine/txn.go` `internal/engine/dml.go` `internal/catalog` |
| 8 | 溢写：Grace Hash Join、外排序、分区聚合；WLM 队列（短查询加速、按槽位分配内存）+ 并发扩展（临时集群直接读共享存储，进程内的扩展集群共用 `-scaling-mem` 内存池） | `internal/exec/spill.go` `internal/engine/wlm.go` |
| 9 | 本地 LRU 块缓存（RMS 式冷热分层）；外部表 Parquet / CSV / Iceberg（Spectrum 式，行组统计参与剪枝）、COPY 入湖；Datashare 跨命名空间零拷贝只读共享 | `internal/storage/cache.go` `internal/format` `internal/catalog` |

## SQL 支持

- 查询：`[WITH [RECURSIVE] cte AS (…), …] SELECT [TOP n] [DISTINCT] … FROM … WHERE … GROUP BY … HAVING … QUALIFY … ORDER BY … LIMIT n OFFSET m`；
  集合运算 `UNION [ALL] / INTERSECT / EXCEPT / MINUS`。
- 连接：`[INNER] JOIN`、`LEFT / RIGHT / FULL [OUTER] JOIN`、`CROSS JOIN`、`NATURAL JOIN`、`JOIN … USING (…)`、逗号连接、
  Oracle 风格的 `WHERE a.x = b.y(+)` 外连接；派生表 `(SELECT …) alias(cols)`；PartiQL 数组展开 `FROM t, t.doc.items AS it [AT i], it.lines AS l [AT j]`。
- 分组：`GROUP BY ROLLUP (…) / CUBE (…) / GROUPING SETS (…)` 与 `GROUPING(…)`；`PIVOT (agg(x) [AS a], … FOR col IN (v [AS a], …))`、
  `UNPIVOT [INCLUDE|EXCLUDE NULLS] (val FOR name IN (c [AS label], …))`。
- 子查询：标量子查询、`[NOT] IN (SELECT …)`、`[NOT] EXISTS (…)`，可以出现在 SELECT / WHERE / HAVING 以及 UPDATE / DELETE 中，支持相关子查询
  （去相关为分组聚合 + 左连接 / 半连接 / 反连接 / 标记连接，`NOT IN` 按 SQL 三值逻辑处理 NULL）；非相关标量子查询先执行一次再代入。
- 窗口函数：`row_number rank dense_rank percent_rank cume_dist ntile lag lead first_value last_value nth_value`（`IGNORE NULLS`、
  `NTH_VALUE … FROM LAST`），`count/sum/avg/min/max` 以及 `median / listagg … WITHIN GROUP / percentile_cont / percentile_disc … OVER (PARTITION BY … ORDER BY … [ROWS|RANGE BETWEEN … AND …])`。
- 表达式与函数：算术、`^ |/ ||/ @ & | # ~ << >>`、比较、`[NOT] LIKE / ILIKE [ESCAPE]`、`SIMILAR TO`、`~ ~* !~ !~*`、`BETWEEN`、`CASE`、`CAST`/`::`、
  约 180 个 Redshift 函数（日期时间、字符串、正则、数学、哈希 `md5 sha1 sha2 crc32 fnv_hash`、位运算聚合 `bit_and bit_or`、SUPER / JSON、VARBYTE、系统信息）；
  SQL 用户自定义函数（`CREATE [OR REPLACE] FUNCTION f(int, …) RETURNS … AS $$ SELECT … $$ LANGUAGE sql`，在绑定时内联）；
  Python UDF（`LANGUAGE plpythonu`，在常驻的 python3 进程池中执行，NULL ↔ None、DATE / TIMESTAMP ↔ datetime，Python 异常使查询失败）。
- HLLSKETCH：`HLL(x)`、`HLL_CREATE_SKETCH(x)`、`HLL_COMBINE(sketch)`（聚合），`HLL_CARDINALITY`、`HLL_COMBINE_SKETCHES`；
  草图为 2^15 个寄存器的 HyperLogLog，文本形式为 Redshift 的稀疏 JSON（`{"logm":15,"sparse":{…}}`，也能读入 dense 形式）。
- GEOMETRY：值以十六进制 EWKB 保存和显示，函数同时接受 WKT / EWKT / WKB / GeoJSON 文本；构造与转换 `ST_GeomFromText / FromEWKT / FromWKB / FromGeoJSON、
  ST_Point / MakePoint / MakeLine / MakeEnvelope / MakePolygon、ST_SetSRID、ST_AsText / AsEWKT / AsBinary / AsEWKB / AsGeoJSON`，
  访问 `ST_X / Y / SRID / GeometryType / NPoints / NumPoints / NumGeometries / GeometryN / StartPoint / EndPoint / PointN / ExteriorRing / NumInteriorRings /
  XMin / XMax / YMin / YMax / Dimension / IsEmpty / IsClosed / IsValid`，度量 `ST_Area / Length / Perimeter / Centroid / Envelope / Distance / DWithin / DistanceSphere`，
  谓词 `ST_Intersects / Disjoint / Contains / Within / Covers / CoveredBy / Equals / Touches / Crosses / Overlaps / Relate`（精确的 DE-9IM），
  构造新几何 `ST_Union / Intersection / Difference / SymDifference / Buffer / ConvexHull / Boundary / Simplify / PointOnSurface`
  （关系与叠加运算由纯 Go 的 JTS 移植库 simplefeatures 计算）。
- DDL：`CREATE [TEMP] TABLE … DISTSTYLE EVEN|KEY|ALL|AUTO DISTKEY(c) [COMPOUND|INTERLEAVED] SORTKEY(c, …)`、`CREATE TABLE … (LIKE t [INCLUDING DEFAULTS])`、
  `CREATE TABLE … AS SELECT`、`CREATE / DROP SCHEMA [CASCADE]` 与 `search_path`、`ALTER TABLE`（增删改名列、改名表、`ALTER COLUMN … TYPE / SET|DROP DEFAULT / SET|DROP NOT NULL`、
  `ADD / DROP CONSTRAINT`、`ALTER DISTSTYLE / DISTKEY / SORTKEY`（深拷贝重写）、`APPEND FROM … [IGNOREEXTRA|FILLTARGET]`）、`TRUNCATE`、`COMMENT ON TABLE|COLUMN`、
  `CREATE [OR REPLACE] VIEW [WITH NO SCHEMA BINDING]`、`CREATE / REFRESH / DROP MATERIALIZED VIEW`、`CREATE EXTERNAL TABLE … STORED AS PARQUET|CSV|ICEBERG LOCATION '…'`、
  `DROP TABLE|VIEW t1, t2, … [IF EXISTS] [CASCADE]`、`DROP FUNCTION`。
- 存储过程：`CREATE [OR REPLACE] PROCEDURE p(IN|OUT|INOUT …) [NONATOMIC] AS $$ … $$ LANGUAGE plpgsql`、`CALL`、`DROP PROCEDURE`。
  PL/pgSQL 由 PostgreSQL 的 PL/pgSQL 解析器解析、引擎解释执行：`DECLARE`、赋值、`IF / CASE / LOOP / WHILE / FOR i IN a..b / FOR rec IN SELECT / FOR … IN EXECUTE`、
  `EXIT / CONTINUE [label]`、`SELECT … INTO [STRICT]`、任意 SQL（含 DDL）、`EXECUTE … [INTO] [USING]`、`PERFORM`、`GET DIAGNOSTICS ROW_COUNT`、
  `RAISE INFO|NOTICE|WARNING|EXCEPTION`（通知经 PG 协议的 NoticeResponse 送达客户端）、`BEGIN … EXCEPTION WHEN … THEN`（`SQLERRM / SQLSTATE`）、`COMMIT / ROLLBACK`、`RETURN`、嵌套 `CALL`；
  OUT / INOUT 参数作为单行结果返回。
- DML：`INSERT VALUES / SELECT / DEFAULT VALUES`、`UPDATE … [FROM …]`、`DELETE [FROM] … [USING …]`、
  `MERGE INTO … USING … ON … WHEN [NOT] MATCHED [AND 条件] THEN UPDATE|DELETE|INSERT|DO NOTHING …`（多个 WHEN 子句按顺序取第一个成立的，
  另支持 `WHEN NOT MATCHED BY SOURCE`）与 `MERGE … REMOVE DUPLICATES`、
  `UPDATE … SET (a, b) = (x, y)`、`INSERT / UPDATE … DEFAULT`、
  `COPY t [(cols)] FROM 's3://…' [FORMAT] [CSV [QUOTE 'q'] | JSON|AVRO 'auto'|'auto ignorecase'|'s3://jsonpaths' | PARQUET | ORC | FIXEDWIDTH 'label:宽度,…'] [DELIMITER 'x'] [GZIP|BZIP2|LZOP|ZSTD] [IGNOREHEADER n]
  [NULL AS 'x'] [EMPTYASNULL] [BLANKSASNULL] [TRIMBLANKS] [REMOVEQUOTES] [ESCAPE] [FILLRECORD] [IGNOREBLANKLINES] [TRUNCATECOLUMNS] …`
  （默认格式与 Redshift 相同：以 `|` 分隔的文本；路径与 S3 一样按前缀匹配，本地路径也是；压缩格式也按 `.gz / .bz2 / .lzo / .zst` 后缀识别）、
  `UNLOAD ('select …') TO 's3://prefix' [CSV | JSON | PARQUET | FIXEDWIDTH 'label:宽度,…'] [DELIMITER] [HEADER] [GZIP|BZIP2|ZSTD] [PARTITION BY (c)] [PARALLEL OFF] [NULL AS] [ADDQUOTES] [ESCAPE]`
  （文件按 Redshift 的规则命名：`<prefix>0000_part_00[.gz|.bz2|.zst|.parquet]`，`PARALLEL OFF` 时为 `<prefix>000`，分区目录为 `c=v/`）、`VACUUM [FULL|SORT ONLY|DELETE ONLY|REINDEX] [t] [TO n PERCENT]`、
  `ANALYZE [t] [PREDICATE COLUMNS]`、`ANALYZE COMPRESSION`。
- 查询补充：`SELECT * EXCLUDE (c, …)`、`GROUP BY ALL`、`x op ANY|ALL (SELECT …)` 与 `(a, b) IN (SELECT …)`、
  `generate_series(a, b[, step])`（FROM 子句或选择列表）、`pg_get_cols(…)` / `pg_get_late_binding_view_cols()`、`#列名`、`timestamp 'epoch' + n * interval '1 second'`。
- 元数据：`SHOW TABLES FROM SCHEMA db.s`、`SHOW COLUMNS FROM TABLE db.s.t`、`SHOW SCHEMAS FROM DATABASE db`、`SHOW DATABASES`、`SHOW FUNCTIONS FROM SCHEMA db.s`
  （均支持 `LIKE 'p'` 与 `LIMIT n`），`SHOW TABLE t` / `SHOW VIEW v` / `SHOW EXTERNAL TABLE t` / `SHOW PROCEDURE p` 输出 DDL，`SHOW GRANTS ON … | FOR user`；
  `CREATE EXTERNAL SCHEMA … FROM DATA CATALOG|HIVE METASTORE|POSTGRES|REDSHIFT …`、`ALTER SCHEMA s RENAME TO s2`、`ALTER TABLE|VIEW t SET SCHEMA s`、`CREATE / DROP DATABASE`（接受并忽略）。
- 用户与权限：`CREATE / ALTER / DROP USER | GROUP | ROLE`（含 `RENAME`、`SET / RESET` 参数、`CREATEDB / CREATEUSER`、`SYSLOG ACCESS`、
  `ADD / DROP USER`），`GRANT / REVOKE` 表（含列级）、视图、`ALL TABLES IN SCHEMA`、schema、database、函数 / 存储过程、语言、角色和系统权限
  （`WITH GRANT OPTION`、`GRANT OPTION FOR`、`CASCADE`），`ALTER DEFAULT PRIVILEGES [FOR USER u] [IN SCHEMA s]`，
  `ALTER TABLE|VIEW|SCHEMA|FUNCTION|PROCEDURE … OWNER TO`，`SET SESSION AUTHORIZATION`。非超级用户的每条语句都检查权限
  （`permission denied for relation t`）；视图按视图所有者的权限读取底表，`SECURITY DEFINER` 存储过程以所有者身份运行。
  `HAS_TABLE|COLUMN|SCHEMA|DATABASE|FUNCTION|LANGUAGE_PRIVILEGE`（参数可以是常量，也可以是 `pg_class.oid`、`relname`、`nspname` 等列，逐行判断）、`PG_GET_USERBYID`，系统视图 `PG_USER`、`PG_USER_INFO`、`PG_GROUP`、`PG_ROLES`、
  `SVL_USER_INFO`、`SVV_ROLES`、`SVV_USER_GRANTS`、`SVV_ROLE_GRANTS`、`SVV_RELATION|COLUMN|SCHEMA|DATABASE|FUNCTION|LANGUAGE_PRIVILEGES`、
  `SVV_DEFAULT_PRIVILEGES`、`SVV_SYSTEM_PRIVILEGES`，以及 `pg_class.relacl / relowner`、`pg_tables.tableowner` 等所有者与 ACL 列；
  普通用户在 `STL_QUERY` 中只看到自己的查询（`SYSLOG ACCESS UNRESTRICTED` 除外）。
- 会话：`CURRENT_SETTING(name [, missing_ok])` 读当前会话参数，`SET_CONFIG(name, value, is_local)`（参数可为常量或逐行计算的值）在语句成功后修改会话（`is_local` 到事务结束为止）；
  `CURRENT_USER / SESSION_USER / CURRENT_USER_ID / CURRENT_SCHEMA / CURRENT_SCHEMAS(bool)` 反映会话；`SLICE_NUM()` 返回存放该行的 slice
  （与 `STV_TBL_PERM` 一致）；`CURRENT_AWS_ACCOUNT()` 取环境变量 `RSF_AWS_ACCOUNT`。
- 精确数值：`NUMERIC / DECIMAL(p,s)`（p ≤ 38）是 128 位定点数，带小数点的字面量是其位数的 `NUMERIC`（带指数的是 `DOUBLE PRECISION`）；
  `+ - * / %` 按 Redshift 的结果精度与小数位规则计算（`INTEGER / SMALLINT` 列按 `NUMERIC(10,0) / (5,0)` 参与），超出精度报 `Numeric data overflow`；
  转换按"四舍五入、远离零"舍入（`1.5::int` 得 2）；`SUM` 得 `NUMERIC(38,s)`，`AVG` 得 `NUMERIC(38,s)`，整数的 `AVG` 得截断的 `BIGINT`；
  `ROUND / TRUNC / CEIL / FLOOR / ABS / MOD` 保持 numeric 类型。任何数值类型除以零都报 `division by zero`（`CASE WHEN x <> 0 THEN y / x END` 只在条件成立的行上计算）。
  Parquet 的 `DECIMAL` 逻辑类型（UNLOAD 写出、COPY / 外部表读入）、Iceberg 的 `decimal(p, s)`、ORC 的 decimal、JSON UNLOAD 的数值与
  PG 协议的 numeric（文本与二进制，结果与参数）都保持精确。
- 列类型：保存声明的类型（`SMALLINT / INTEGER / BIGINT / REAL / DOUBLE PRECISION / NUMERIC(p,s)`（缺省 (18,0)）/ `VARCHAR(n)`（缺省 256）/ `CHAR(n)` / `TIMESTAMPTZ` …），
  写入时检查整数范围、按 `NUMERIC` 的精度和小数位舍入并检查溢出、`REAL` 按单精度保存、按字节检查字符长度（`value too long for type character varying(5)`；
  COPY 记为 `String length exceeds DDL length` 的加载错误，`TRUNCATECOLUMNS` 时截断）；显式 `CAST` 同样遵守这些类型
  （不带修饰的 `::numeric / ::varchar / ::char` 即 `numeric(18,0) / varchar(256) / char(1)`）。
  `PG_TABLE_DEF`、`information_schema.columns`、`pg_attribute`（`format_type`）、`SVV_COLUMNS`、`SHOW TABLE` 报告声明的类型，
  PG 协议按声明类型返回列（int2 / int4 / float4 / numeric / bpchar / timestamptz，文本与二进制格式）；CTAS、视图与物化视图保留直接引用列的类型。
- 其它：`BEGIN/COMMIT/ROLLBACK/ABORT`、`EXPLAIN [ANALYZE|VERBOSE]`、`PREPARE / EXECUTE / DEALLOCATE`、`SHOW …`、`SET / RESET …`（`query_group` 不匹配队列时走默认队列）、
  `LOCK`（接受并忽略）、
  `CREATE DATASHARE s`、`ALTER DATASHARE s ADD TABLE t`、`CREATE DATABASE d FROM DATASHARE s`（之后用 `d.t` 访问）。

`internal/engine/redshift_syntax_test.go` 是一份约 175 条的 Redshift 语法清单（覆盖以上各类，包括存储过程、Python UDF、HLLSKETCH、GEOMETRY），
`internal/engine/redshift_syntax2_test.go` 是第二份 220 条的清单（COPY / UNLOAD 各选项、SHOW 元数据命令、SVV_ALL_* 系统视图、正则函数的完整参数、SUPER 数组函数、
`OBJECT_TRANSFORM`、`EXCLUDE`、`GROUP BY ALL` 等），两份均逐条执行并要求全部成功；`redshift_values2_test.go` 再逐项核对第二份清单中新增函数与命令的结果。

改写方式：`UPDATE … FROM` / `DELETE … USING` / 带子查询的 DML 先用一条连接查询找出目标行，再按整行内容匹配（内容完全相同的行无法被任何谓词区分，
因此结果与按行号匹配相同）；`MERGE` 在一个事务里先用查询算出每行命中的 WHEN 子句（待插入行、待更新 / 删除的目标行），再一次性改写目标表并插入；`GROUPING SETS` 展开为 `UNION ALL`；
`QUALIFY` 包装为对窗口结果的外层过滤；`WITH RECURSIVE` 迭代物化为会话内的临时虚拟表（最多 10000 轮）；数组展开连接到一个按最大数组长度生成的下标序列。

## 五层语法兼容流水线

客户端到执行器之间的前端按五层组织，每层只解决一类兼容问题：

| 层 | 职责 | 代码 |
|---|---|---|
| 1 PG Wire Protocol v3 | 启动包（SSLRequest 回 `N`）、trust / 明文 / MD5 / SCRAM-SHA-256 认证、ParameterStatus（`server_version 8.0.2` 等，`SET` 后增量上报）、BackendKeyData + CancelRequest、Simple Query（一条消息多语句）、Extended Query 全流程（Parse / Bind / Describe / Execute / Sync / Close / Flush，具名语句与 portal、`$n` 参数、参数与结果的二进制格式、`Execute` 行数上限 + PortalSuspended、出错后跳到 Sync）、SQLSTATE 错误码、ReadyForQuery 事务状态 `I/T/E` | `internal/pgwire` |
| 2 Redshift 方言预词法 | 在 libpg_query 的 token 流上剥离 / 记录 `DISTKEY SORTKEY [INTERLEAVED] DISTSTYLE ENCODE IDENTITY BACKUP`、`TOP n`、`LISTAGG(DISTINCT …)`，`COPY` / `UNLOAD` / `CREATE EXTERNAL TABLE` 走专用解析器 | `internal/sql/prelex.go` `internal/sql/parser.go` |
| 3 pg_query_go AST | 真正的 PostgreSQL 17 语法树翻译为引擎 AST：CTE、集合运算、`OFFSET`、`USING`、`NULLS FIRST/LAST`、视图、`SELECT INTO`、`PREPARE / EXECUTE / DEALLOCATE` | `internal/sql/pg.go` |
| 4 Binder | `DATE / TIMESTAMP / SUPER` 类型与隐式转换、约 80 个 Redshift 函数（`GETDATE DATEADD DATEDIFF DATE_TRUNC NVL NVL2 DECODE LISTAGG MEDIAN PERCENTILE_CONT JSON_EXTRACT_PATH_TEXT` …）、`INTERVAL` 运算、SUPER 路径导航、PK / UNIQUE / FK 只记录不强制、`NOT NULL` / `DEFAULT` / `IDENTITY` 生效 | `internal/plan/rsbind.go` `internal/expr/funcs.go` |
| 5 虚拟系统目录 | `pg_catalog.*`（`pg_class pg_attribute pg_type pg_namespace pg_constraint pg_attrdef pg_index pg_collation pg_inherits` …）、`information_schema.*`、`pg_table_def`、`svv_table_info`、`svv_tables / svv_columns / svv_all_schemas / svv_all_tables / svv_all_columns`、`svv_redshift_schemas / tables / columns / databases`、
`svv_external_schemas / svv_external_tables`、`stv_tbl_perm`、`stv_recents`、`stl_query`、`stl_load_errors`，足以让 psql 的 `\dt` / `\d t` 与 JDBC `getColumns` 正常工作 | `internal/engine/syscat.go` |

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
  未声明类型的参数在 ParameterDescription 中报告为 OID 0（驱动按值类型编码）。

- 代码生成只覆盖以扫描表为探测侧的内连接；外连接、半 / 反连接，字符串上的 `min/max`、字符串 `CASE` 和 `LIKE` 等表达式，以及构建侧可能超出内存预算的连接仍走向量化解释器（结果一致）。
- 外部表不支持 ARRAY / MAP（Parquet 的 repeated 字段）列；ORC 的嵌套 list / map 以 JSON 文本读入。
- 相关子查询：外层列不能出现在 RIGHT / FULL JOIN 的 ON 子句里；`JOIN … ON` 中不能写子查询。
- SQL UDF 只能是单个 `SELECT 表达式`。存储过程不支持游标（`OPEN / FETCH / CLOSE`、refcursor）与 `GET DIAGNOSTICS` 中 `ROW_COUNT` 以外的项；
  非原子与原子模式的执行方式相同（`COMMIT` 时提交，结束时提交，出错时回滚）。
- Python UDF 运行在本机的 Python 3（`$RSF_PYTHON` 或 PATH 上的 `python3`）而不是 Redshift 的 Python 2.7，不支持 `CREATE LIBRARY`；
  函数体按 `def f(参数名): 函数体` 编译，每个 Python 进程缓存编译结果。
- `TIME / TIMETZ` 以文本保存，`VARBYTE` 以十六进制文本保存，`HLLSKETCH` 以 JSON 文本保存，`GEOMETRY / GEOGRAPHY` 以十六进制 EWKB 文本保存
  （系统目录里显示为 varchar；`'POINT(1 2)'::geometry` 保留原文本，各 ST_ 函数都能读入）。HLL 的哈希函数 Redshift 未公开，因此同一数据得到的草图与 Redshift 不逐位相同（基数估计的精度相同），
  Redshift 导出的草图之间可以照常合并和求基数，但不要与本引擎生成的草图混合合并；草图总以稀疏 JSON 输出，不转换为 dense 形式（其二进制布局同样未公开）。
- 参数为计算值的 `SET_CONFIG`（如 `select set_config(k, v, false) from t`）通过进程内回调修改会话，只能在会话所在进程执行；
  多行调用时最后一次生效，而并行扫描下"最后一行"的次序不确定。`AVG(numeric)` 截断到参数的小数位（Redshift 文档未说明截断还是四舍五入）。
- GEOMETRY 只支持二维平面几何；GEOGRAPHY 的球面度量只有 `ST_DistanceSphere`。
- `WITH RECURSIVE` 只能出现在查询 / CTAS / INSERT SELECT 中。
- `ALTER COLUMN … TYPE` 只改 VARCHAR 长度（与 Redshift 一致）；`ANALYZE COMPRESSION` 返回的编码建议是启发式的。
