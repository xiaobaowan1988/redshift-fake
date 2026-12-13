# 从零推导类 Redshift 列存 OLAP 引擎架构（0 → 9 步演进全指南）

设计类 Redshift 分析型数据库的工程路径遵循**“先长树干，再长树枝”**的演进逻辑：先在单机上打磨出极致的列式存储与向量化执行引擎（第 0～2 步），再根据实际遭遇的容量、算力、并发与企业级生产瓶颈，向外生长出分布式 Shuffle、外置共识与云原生扩展能力（第 3～9 步）。

> 实现状态：第 0～9 步均已在本仓库实现，各步对应的代码位置见根目录 `README.md` 的“实现对照表”。本文描述的是本仓库的实现；
> 它是“类 Redshift”的推导，并非 Redshift 本身的内部结构（例如 Redshift 是 Leader Node + Compute Node、按 1 MB 块存储，元数据也不在 etcd 中）。
> 第 0～9 步之外，第五～七章分别说明 SQL 前端、PostgreSQL 协议层与类型系统。

---

## 一、 单机核心“树干”阶段（第 0 ～ 2 步）

### 第 0 步（树种）：最原始的单机行存程序
* **形态**：将表存为单个本地文件，逐行读取并解析所有字段，在内存中完成过滤与聚合（如 `SELECT SUM(amount) FROM orders WHERE year = 2026`）。
* **暴露瓶颈**：**磁盘 I/O 严重浪费**。查询仅涉及 2 个字段，却被迫将整行 50 个字段全部从磁盘读入内存，超过 95% 的磁盘带宽被无效数据占用。

### 第 1 步（树干雏形）：按列存储 + Zone Map 块级剪枝
* **解决瓶颈**：消除无关列和无关行带来的无效磁盘读取。
* **核心设计**：
  1. **水平切块 + 垂直列存（`.col` 格式）**：每攒满 `65,536` 行划分为一个 `RowGroup`；块内将各列数据连续存放（变长字符串拆为 `Offsets` 数组 + `Bytes` 字节池；空值使用紧凑 `NullBitmap`）。文件末尾集中存放 `Footer` 元数据及固定 8 字节 `Trailer`（`FooterLength + Magic`），查询时仅需读取相关列的字节区间。
  2. **块级索引（Zone Map）**：写入刷盘时顺带统计每个 `RowGroup` 内各列的 `[MinVal, MaxVal, NullCount]` 写入 `Footer`。查询时先扫描几 KB 的 `Footer`，若过滤条件与某块的极值区间无交集，直接整块跳过磁盘读取。
  3. **物理排序键（`SORTKEY`）**：数据写入前按 `SORTKEY` 局部排序，使相同区间的值物理聚集在连续块中，最大化 Zone Map 的跳过率。

### 第 2 步（树干长粗）：向量化执行与延迟物化
* **解决瓶颈**：磁盘 I/O 压榨到极致后，逐行函数调用与分支预测失败成为 **CPU 瓶颈**。
* **核心设计**：
  1. **批处理（`VectorBatch`）**：算子每次处理 `1,024` 行数据（恰好驻留 CPU L1/L2 高速缓存），将列数组紧凑排列以发挥 CPU 缓存局部性。
  2. **选择向量与延迟物化（`SelectionVector`）**：过滤 `year = 2026` 时不拷贝原始列数据，仅将命中行号写入紧凑下标数组 `Sel`；后续仅按 `Sel` 下标延迟读取投影列并执行无分支聚合循环。
  3. **Push-based Pipeline**：以阻塞算子（`HashAgg`、`HashJoin` Build 端、`Sort`）为边界切分流水线，单条流水线内算子串联为直接函数调用链，由固定线程池并行驱动。

---

## 二、 分布式基础“树枝”阶段（第 3 ～ 4 步）

### 第 3 步（第一根树枝）：MPP 多机并行与网络 Shuffle
* **解决瓶颈**：单机磁盘装不下 TB/PB 级数据，单机算力无法在秒级完成全表分析。
* **核心设计**：
  1. **Coordinator + Worker 架构**：Coordinator 负责解析 SQL、生成分布式计划，并按分桶把扫描任务拆给各 Worker；N 个 Worker 并行扫描各自的分桶，
     读取每个 `.col` 文件的 `Footer` 做 Zone Map 剪枝后执行本地向量化计算。Coordinator 不读数据文件，也不做文件级剪枝。
  2. **分布键（`DISTKEY`）与分桶**：每张表固定分为 `16` 个桶（`catalog.Buckets`），行的桶号为 `hash(dist_key) % 16`，桶 `b` 由第 `b % N` 个 Worker 处理。
     数据文件按桶存放，Worker 数变化时只需改变桶到 Worker 的映射，不必重新分布数据。另有 `DISTSTYLE EVEN`（轮转分桶）与 `ALL`（每个 Worker 都能读全表）。
     若两张表按相同 `DISTKEY` 做等值 `JOIN`，同号桶落在同一 Worker 上，在本地即可完成关联，实现零网络传输。
  3. **跨节点数据重分布（Shuffle Exchange）**：当 `GROUP BY` 或 `JOIN` 键与 `DISTKEY` 不一致时，在边界插入 `ExchangeSink` 与 `ExchangeSource` 算子对，支持三种分发策略：
     * `HashPartition`：按 `(hash(key) % 16) % N` 打包重分布（与 `DISTKEY` 分桶使用同一个函数，因此重分布后可与按该键分布的表本地关联），用于大表对大表关联与高基数分组。
     * `Broadcast`：将小表完整广播至所有 Worker，免去大表全网 Shuffle。
     * `Gather`：各 Worker 将局部聚合结果汇总回 Coordinator 完成最终收敛。
  4. **零拷贝二进制帧与背压控制**：Worker 间复用 TCP 长连接直接传输原始列字节流；每个接收端维护容量为 16 批的有界队列（`exec.Queue`，相当于环形缓冲区），队列满时暂停读 Socket，利用 TCP 滑动窗口自动将背压传导至上游磁盘扫描算子，防止内存溢出。

### 第 4 步（第二根树枝）：共识外置与不可变快照隔离
* **解决瓶颈**：多用户并发读写冲突、多网关协调与计算节点宕机容错（集群内部**不运行**嵌入式 Raft/Paxos 选主，完整借鉴 Kubernetes 控制面无状态化架构）。
* **核心设计**：
  1. **不可变数据文件（Immutable Files）**：所有 `.col` 文件一旦写入对象存储（S3/OSS）便永远只读不改；批量导入时先并行上传新文件（带唯一 UUID），中途失败不会污染现有数据。
  2. **外置元数据与 CAS 原子提交**：元数据服务是仓库自带的 etcd 式键值服务（`internal/meta`：全局单调递增的 revision、按 `ModRev` 的 Compare-And-Swap、TTL Lease；
     内存实现，可持久化为 JSON 文件，经 HTTP 供多进程共享），并非真正的 etcd。每张表的每个版本是对象存储中一个不可变的 `Manifest`（Schema + 文件清单 + 删除向量），
     元数据服务中**每个命名空间只有一个**小键 `/<ns>/catalog`，记录“表名 → Manifest 对象键”。每次提交（导入、DML、DDL、VACUUM）都先上传新对象，再以 CAS 替换这个目录指针：
     它的 revision 就是全局快照版本号，一次 CAS 可同时切换多张表，因此多表事务原子提交；读者固定一个快照，读写互不阻塞。
  3. **租约保活与静态快照调度**：Worker 启动后向 `etcd` 注册带 TTL 的 `Lease` 心跳；Coordinator 完全无状态可多活部署，查询开始时冻结当时的 `Manifest` 与健康 `Worker` 列表为静态执行快照；若查询中途某 Worker 宕机，直接中止该查询、剔除坏节点后整体重算。

---

## 三、 工业级进阶“树枝”阶段（第 5 ～ 9 步）

### 第 5 步（第三根树枝）：代码生成（Codegen）与组合执行
* **解决瓶颈**：复杂 SQL（多层 `CASE WHEN`、正则、嵌套算术表达式）下，解释型向量化循环的类型分支判断与中间结果内存往返开销过大。
* **核心设计**：
  1. **原生 C 代码生成**：将 Scan → Filter → Project → 内连接探测 → Agg 融合为一个 C 函数（每个 RowGroup 一个融合循环，无逐批解释、无中间向量；
     GROUP BY 用生成代码中的开放寻址哈希表），用系统 C 编译器（`cc -O3`）编译为共享库，经 `dlopen` + cgo 调用，使中间变量直接驻留 CPU 寄存器。
     连接的构建侧仍由解释器建表，生成代码用与引擎逐位一致的哈希函数直接探测。
  2. **本地编译与缓存**：生成代码不在节点间传送。执行流水线的节点（单进程模式下的本进程、集群模式下的每个 Worker）各自编译，
     编译结果按源码哈希缓存在本地盘，同一形状的查询只编译一次。
  3. **冷启动兜底**：编译需要数十毫秒，在后台进行；内核就绪之前，查询直接由第 2 步的向量化解释器执行（结果一致），之后的同形查询再使用编译好的内核。
     不支持的形状（外连接、半 / 反连接、字符串 `LIKE` 等）始终走解释器。

### 第 6 步（第四根树枝）：分布式代价优化器（CBO）
* **解决瓶颈**：多表连续 `JOIN` 时若按 SQL 书写顺序机械执行，易先关联出海量中间结果再过滤，引发全网 Shuffle 风暴。
* **核心设计**：
  1. **统计信息采集（`ANALYZE`）**：定期抽样采集表总行数、列基数（NDV）、空值率、值分布直方图与最常见值（MCV，每列至多 10 个及其频率）存入元数据层。
     等值、`<>`、`IN` 的选择率先查 MCV：命中则用其频率，否则把 MCV 之外剩下的行数平分给其余的不同值；这样倾斜列上的热点值与稀有值都能估准。
  2. **动态执行计划重排**：基于统计信息估算各步过滤后的中间结果集大小，自动重排 `JOIN` 顺序（优先关联过滤后最小的集合），并在局部关联、广播小表与双边 Shuffle 之间自动选择网络与磁盘代价最低的路径，同时支持物化视图与结果缓存透明改写。

### 第 7 步（第五根树枝）：列存上的 MVCC 与 VACUUM
* **解决瓶颈**：在只读列存块上执行行级 `UPDATE` 或 `DELETE` 时，若直接重写整个 `RowGroup` 会导致严重的磁盘写放大。
* **核心设计**：
  1. **逻辑删除位图（Deletion Vector）**：执行 `DELETE` 时不修改原 `.col` 文件，仅生成极小的位图标记已删除行号，扫描加载时直接从 `SelectionVector` 中剔除。
  2. **标记旧行 + 末尾追加**：`UPDATE` 拆解为“旧块打删除标记 + 新行追加写入末尾新文件”，配合全局快照版本号实现多表事务隔离（Snapshot Isolation）。
  3. **整理（`VACUUM`）**：`VACUUM` 剔除死行，按 `SORTKEY` 重新归并排序为紧凑文件，再通过 CAS 原子替换清单；不再被任何快照引用的旧对象过了宽限期（`GCGrace`）后才删除。
     整理按桶判断、有阈值：每个桶最大的文件视为已排序区，其余追加的行算未排序；存活行比例低于阈值（删除阶段）或已排序比例低于阈值（排序阶段）的桶才重写。
     阈值默认 95%，可用 `TO n PERCENT` 指定；`DELETE ONLY` 只做删除阶段且只重写含删除行的文件，`SORT ONLY` 只做排序阶段。整行全删的文件在 `DELETE` 时已直接移出清单。
     后台自动整理是可选项：`engine.Config.AutoVacuum > 0` 时，后台协程按该间隔检查各表，对删除行超过存活行 20%、或文件数超过 64（4 × 桶数）的表执行 `VACUUM`；
     它不检查未排序比例。`rsf` 命令行目前不开启此项，需手动执行 `VACUUM`。

### 第 8 步（第六根树枝）：WLM 队列管控、磁盘 Spilling 与弹性算力
* **解决瓶颈**：高并发大查询同时运行引发内存耗尽（OOM）崩溃，以及重型报表阻塞毫秒级轻量查询。
* **核心设计**：
  1. **算子内存配额与溢出落盘（Spilling）**：为 `HashAgg`、`HashJoin` 和 `Sort` 设定内存字节预算上限；超出配额时自动将部分哈希桶或排序段序列化写入节点本地 NVMe 磁盘，释放内存后分批归并完成计算。
  2. **工作负载管理（WLM）**：查询按 CBO **预估的扫描行数**路由：预估很小的进入短查询队列（短查询加速），其余进入默认队列（`SET query_group` 可指定队列）。
     每个队列有固定槽位，槽位满时排队；每个槽位分得“队列内存 ÷ 槽位数”，作为该查询各算子的内存预算，超出即溢写。
  3. **并发扩展（Concurrency Scaling）**：开启扩展的队列在槽位已满时，不排队而是把查询转到临时集群执行（借助无状态 Worker 与共享存储直接读同一份数据），
     临时集群数有上限，空闲一段时间后自动关闭。
     `rsf coordinator` 的临时集群跑在协调节点进程内，所以它们共用一个内存池（`-scaling-mem`，默认 1 GiB）：转去扩展的查询平分这个池，不沿用原队列的槽位内存，`work_mem` 也不能调高；
     同进程内的多个 Worker 平分查询预算；协调节点另设 Go 软堆上限（扩展内存 + 512 MiB，`GOMEMLIMIT` 优先），让未回收的垃圾也贴近预算。

### 第 9 步（第七根树枝）：存算彻底分离与湖仓互通
* **解决瓶颈**：冷数据归档迫使计算节点连带扩容导致成本过高，且外部数据湖文件（Parquet/ORC）搬运入库耗时过长。
* **核心设计**：
  1. **智能冷热分层缓存（RMS）**：全部持久化数据块下沉至 S3/OSS，Worker 本地 NVMe 彻底转变为热数据块的 LRU 缓存，实现存储与算力独立按需扩展。
  2. **多格式外挂扫描（Spectrum）**：在 `Scan` 算子下方抽象统一文件读取接口（`format.FileReader`），并行扫描对象存储上的 Parquet、ORC、CSV、Avro 文件与 Apache Iceberg 表
     （Iceberg 支持多快照、位置 / 等值删除文件与按 field-id 的模式演进），Parquet 行组统计参与 Zone Map 剪枝，并可与数仓本地热表混合 `JOIN`。
  3. **免拷贝数据共享（Data Sharing）**：生产方命名空间 `CREATE DATASHARE` 发布表，消费方 `CREATE DATABASE d FROM DATASHARE s` 后直接只读访问生产方的 `Manifest` 与数据文件，
     数据零拷贝、实时可见，算力相互隔离。

---

## 四、 全景生长路线总表

| 生长阶段 | 核心结构与新增机制 | 击穿的唯一瓶颈 | 工程落地最小做法 |
| :--- | :--- | :--- | :--- |
| **第 0 步：树种** | 单机逐行扫描行存文件 | 跑通基础 SQL 逻辑 | 逐行解析字段执行过滤与聚合 |
| **第 1 步：主干雏形** | `.col` 列存 + Zone Map + `SORTKEY` | 磁盘读过多无关列与无关行 | 按 `RowGroup` 列式分块，尾部存偏移与 Min/Max 索引 |
| **第 2 步：加粗主干** | `VectorBatch` + `SelectionVector` | 逐行函数调用与分支预测耗尽 CPU | 每批 `1,024` 行处理，下标数组延迟物化过滤 |
| **第 3 步：树枝 1** | Coordinator/Worker + `DISTKEY`（16 桶）+ Shuffle | 单机存储容量与算力上限 | TCP 二进制列块帧传输 + 有界队列背压 |
| **第 4 步：树枝 2** | 不可变文件 + etcd 式元数据服务（CAS/Lease） | 多用户并发读写冲突与节点宕机 | 对象存储盲写新文件，CAS 原子切换命名空间目录指针，租约保活 |
| **第 5 步：树枝 3** | 原生 C Codegen + 解释器兜底 | 复杂表达式的解释循环与内存往返 | 生成融合 C 循环、本地编译缓存，编译完成前走向量化解释器 |
| **第 6 步：树枝 4** | 代价优化器（CBO）+ 统计信息 | 多表 `JOIN` 顺序错误引发 Shuffle 风暴 | 采集行数/NDV/直方图，动态重排 Join 并选 Broadcast |
| **第 7 步：树枝 5** | 列存 MVCC + Deletion Vector + `VACUUM` | 修改或删除单行重写整块的写放大 | 生成独立删除位图 + 末尾追加新行 + `VACUUM` 归并重排（自动整理可选） |
| **第 8 步：树枝 6** | 内存配额 + 磁盘 Spilling + WLM | 高并发大查询导致 OOM 与队头阻塞 | 按槽位分配内存、超限溢写本地盘，按预估扫描行数分队列，满载时转临时集群 |
| **第 9 步：树枝 7** | 存算分离缓存 + Spectrum + 数据共享 | 存储绑死算力与数据湖搬运开销 | 本地盘改 LRU 缓存，`Scan` 直读 Parquet / ORC / CSV / Avro / Iceberg |

---

## 五、 SQL 前端：五层语法兼容流水线

第 0～9 步解决的是“算得快、存得下、扛得住”；要让现有的 Redshift 客户端、驱动与 SQL 原样可用，还需要一个兼容前端。
前端按五层组织，每层只解决一类兼容问题，下层不感知上层：

| 层 | 职责 | 代码 |
| :--- | :--- | :--- |
| 1 协议层 | PostgreSQL 线协议 v3（见第六章） | `internal/pgwire` |
| 2 方言预词法 | 在 PostgreSQL 自身的词法器（libpg_query）的 token 流上剥离并记录 Redshift 专有部分 | `internal/sql/prelex.go` `prelex2.go` |
| 3 语法树翻译 | 用 pg_query_go 得到真正的 PostgreSQL 17 语法树，翻译为引擎 AST | `internal/sql/pg.go` `parser.go` |
| 4 绑定 | 名字解析、类型推导与隐式转换、Redshift 函数与运算符、子查询去相关 | `internal/plan` `internal/expr` |
| 5 虚拟系统目录 | `pg_catalog`、`information_schema`、`PG_TABLE_DEF`、`SVV_*` / `STV_*` / `STL_*` | `internal/engine/syscat*.go` |

1. **方言预词法（第 2 层）**：PostgreSQL 语法不认识的 Redshift 写法在进入语法分析前改写或摘除，并把摘下的信息记在旁路（`rsMeta`）里：
   `DISTSTYLE / DISTKEY / [COMPOUND|INTERLEAVED] SORTKEY / ENCODE / BACKUP / IDENTITY(s, i)` 记为表属性，`SELECT TOP n` 变为外层 `LIMIT`，
   `MINUS` 变为 `EXCEPT`，`CONVERT(type, x)` 变为 `CAST`，`APPROXIMATE COUNT(DISTINCT …)` 变为标记函数，`#name` 临时表变为带引号的标识符，
   `WHERE a.x = b.y(+)` 外连接、`PIVOT / UNPIVOT`、`QUALIFY`、`GROUP BY ALL` 等也在这一层或第 3 层改写。
   `COPY`、`UNLOAD`、`CREATE EXTERNAL TABLE`、`CREATE DATASHARE` 等 PostgreSQL 没有的语句走专用的手写解析器（`parser.go`）。
2. **语法树翻译（第 3 层）**：改写后的文本交给真正的 PostgreSQL 解析器，因此 CTE、集合运算、窗口子句、`NULLS FIRST/LAST`、`USING`、
   各种字面量与转义的行为与 PostgreSQL 逐字一致；翻译器只负责把 `pg_query.Node` 映射为引擎 AST，不认识的节点明确报 `unsupported`。
   存储过程体（PL/pgSQL）同样先交给 libpg_query 的 PL/pgSQL 解析器，再由引擎逐语句解释执行（`internal/engine/plpgsql.go`）。
3. **绑定与计划（第 4 层）**：`plan.Plan` 依次完成
   * 名字与类型绑定：列、别名、`SUPER` 路径导航（`t.doc.items[0].x`）、`INTERVAL` 运算、SQL UDF 内联、PartiQL 数组展开；
   * 子查询去相关：相关子查询改写为分组聚合 + 左连接 / 半连接 / 反连接 / 标记连接（`NOT IN` 按三值逻辑），形状不支持时退回按外层值域（domain）求值；
   * 第 6 步的 CBO：选择率估计、DP 连接重排、物化视图改写；
   * 第 3 步的分布：`Distribute` 在需要处插入 Exchange，切出各 Worker 执行的 Fragment。
4. **虚拟系统目录（第 5 层）**：系统表不落盘，查询引用它们时从当前目录快照即时算出行集，作为内存表交给同一个执行器，
   因此可以与普通表 `JOIN`、过滤、聚合；psql 的 `\dt` / `\d t`、JDBC 的 `getTables / getColumns` 等元数据查询都靠这一层工作。

**一条查询的完整路径**：客户端消息 → 第 1 层取出 SQL 文本（扩展协议的参数在此代入）→ `Session.Execute` 拆分多语句 →
第 2、3 层得到 AST → DDL / DML / 事务控制在 `internal/engine` 中直接处理，`SELECT` 进入第 4 层生成分布式计划 →
WLM 准入（第 8 步）→ 本地或远程 Runner 执行各 Fragment（第 2～5 步）→ 结果按列类型编码返回客户端。

**正确性基准**：`internal/rowstore` 是第 0 步的逐行解释执行器（嵌套循环、逐行重算子查询、逐帧扫描窗口），只与真实引擎共享标量表达式语义；
测试在多种 Worker 数、有无 ANALYZE、有无连接重排、强制溢写等配置下，把真实引擎的结果与它逐行比对。

---

## 六、 PostgreSQL 协议层

Redshift 对外是 PostgreSQL 8.0 线协议，本仓库实现同一协议（`internal/pgwire`），psql、JDBC、pgx、psycopg 等驱动可直接连接。

1. **连接与认证**：处理启动包（`SSLRequest` 一律回 `N`，不提供 TLS），支持 trust、明文密码、MD5 与 SCRAM-SHA-256 认证；
   用户来自目录中的 `CREATE USER`（另有启动参数指定的超级用户），并检查 `VALID UNTIL` 与 `CONNECTION LIMIT`。
   登录后上报 `ParameterStatus`（`server_version 8.0.2` 等，`SET` 后增量上报）和 `BackendKeyData`，`CancelRequest` 可中止正在运行的查询。
2. **简单协议**：一条 `Query` 消息可含多条语句，逐条返回 `RowDescription / DataRow / CommandComplete`，出错时停止并回 `ErrorResponse`（带 SQLSTATE）。
3. **扩展协议**：`Parse / Bind / Describe / Execute / Sync / Close / Flush` 全流程，支持具名语句与 portal、`Execute` 行数上限与 `PortalSuspended`，
   出错后丢弃消息直到 `Sync`。
   * **参数代入**：`Bind` 的参数（文本或二进制格式）按声明类型解码为值，再渲染为能原样解析回同一值的 SQL 字面量（如 `(1.50::numeric(3,2))`、`(x::float8)`），
     代入语句文本后走与简单协议相同的解析与执行路径，因此两种协议的语义完全一致；未声明类型的参数按无类型字符串字面量处理。
   * **Describe**：参数值未知时，用各参数类型的 `NULL` 占位规划一次，得到结果列的名称与类型。
4. **结果编码**：列的类型 OID 与 typmod 取自声明类型（int2 / int4 / int8、float4 / float8、`numeric(p,s)`、`varchar(n)` / `bpchar(n)`、date、timestamp / timestamptz、bool 等），
   客户端要求时以二进制格式发送（numeric 的二进制格式按 PostgreSQL 的 base-10000 编码）。未加别名的输出列按 PostgreSQL 规则命名（`count`、`sum`、`?column?`）。
5. **事务状态**：`ReadyForQuery` 报告 `I / T / E`（空闲、事务中、失败的事务中），与会话的事务状态一致。

---

## 七、 类型系统

1. **逻辑类型与物理表示**：执行器只有少数几种物理向量，逻辑类型映射到其上，从而让过滤、排序、哈希、Zone Map 等内核按物理类型共用：

   | 逻辑类型 | 物理表示 |
   | :--- | :--- |
   | `SMALLINT / INTEGER / BIGINT`、`BOOLEAN`（0/1） | `int64` |
   | `DATE`（1970-01-01 起的天数）、`TIMESTAMP[TZ]`（UTC 微秒） | `int64` |
   | `REAL / DOUBLE PRECISION` | `float64`（`REAL` 写入时按单精度舍入） |
   | `NUMERIC / DECIMAL(p,s)`（p ≤ 38） | 定长字符串：128 位二进制补码的未缩放整数，翻转符号位后写成 32 位十六进制，字节序即数值序 |
   | `VARCHAR / CHAR / TEXT`、`TIME[TZ]`、`VARBYTE`、`SUPER`（JSON 文本）、`GEOMETRY`（EWKB）、`HLLSKETCH` | 字符串 |

   `types.Type` 是 16 位：低位是逻辑类型编号，`Decimal(p,s)` 把精度和小数位编码在高位，因此 `numeric(10,2)` 与 `numeric(12,2)` 是不同的类型。
2. **声明类型**：表的每列除存储类型外还保存声明类型（`Schema` 的 `Decl`，如 `character varying(20)`、`numeric(10,2)`、`smallint`）。
   写入（`INSERT`、`UPDATE`、`COPY`、CTAS）时按声明类型检查整数范围、按精度和小数位舍入并检查溢出、按字节检查字符长度；
   显式 `CAST` 遵守同样的规则（不带修饰的 `::numeric / ::varchar / ::char` 即 `numeric(18,0) / varchar(256) / char(1)`）。
   系统目录、`SHOW TABLE` 与协议层报告的都是声明类型。
3. **精确数值**：`NUMERIC` 的四则运算按 Redshift 的结果精度与小数位规则推导类型（`+ -`：小数位取大者、整数位加 1；`*`：小数位相加；`/`：小数位至少 4；精度上限 38），
   整数表达式视为 `numeric(19,0)`，整数常量按其位数（`integer / smallint` 列为 `(10,0) / (5,0)`）；超出精度报 `Numeric data overflow`。
   计算在 int64 能容纳时走快速路径，否则用任意精度整数；舍入为“四舍五入、远离零”。`SUM / AVG` 的结果为 `numeric(38,s)`，整数的 `AVG` 为截断的 `BIGINT`。
4. **隐式转换与公共类型**：`CASE`、`COALESCE`、集合运算等按公共类型（`expr.CommonType`）统一：浮点与任何数值合并为浮点，定点与定点或整数合并为能容纳二者的 `numeric`，
   `BOOLEAN` 与整数合并为整数，`DATE` 与 `TIMESTAMP` 合并为 `TIMESTAMP`，日期时间与字符串合并为日期时间，`SUPER` 与字符串合并为 `SUPER`。
   比较在此之上再按 Redshift 的隐式转换，把与数值比较的字符串转为该数值类型。
5. **运行时错误**：除以零、数值溢出、非法转换等在执行中以 `types.RuntimeError` 抛出，由执行框架转为查询错误，协议层再映射为 SQLSTATE（如除以零为 `22012`）；
   `CASE` 只在各分支自己的行上求值，因此 `CASE WHEN x <> 0 THEN y / x END` 这类保护写法不会误报。
6. **外部格式映射**：Parquet 的 `DECIMAL` 逻辑类型、ORC 的 decimal、Iceberg 的 `decimal(p,s)` 读入为对应的 `numeric(p,s)`；
   `UNLOAD` 写 Parquet 时使用 16 字节定长的 `DECIMAL`，写 JSON 时输出精确数字。
