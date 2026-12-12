# redshift-fake

一个类 Redshift 的列存 OLAP 引擎，按 [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) 中“先长树干，再长树枝”的路线逐步实现。

当前已完成**单机树干阶段（第 0～2 步）**，用 Go 编写，无第三方依赖。

| 步骤 | 包 | 内容 |
| :--- | :--- | :--- |
| 第 0 步 | `internal/rowstore` | 行存文本文件，逐行解析全部字段后过滤/聚合；作为 I/O 基线与正确性对照（oracle） |
| 第 1 步 | `internal/colfile` | `.col` 列存格式：`RowGroup`（默认 65,536 行）、`NullBitmap`、字符串 `Offsets + Bytes`、`Footer` 内 Zone Map（Min/Max/NullCount）、8 字节 `Trailer`；写入前按 `SORTKEY` 排序 |
| 第 2 步 | `internal/exec` | 1,024 行 `Batch`、`SelectionVector` 过滤内核（无数据相关分支）、延迟物化、`HashAgg`、固定线程池驱动的 push 流水线 |
| — | `internal/sqlparse` | SQL 子集解析器 |
| — | `cmd/rsf` | 命令行：生成数据、查询、对比基准、查看 Footer |

## 快速开始

```bash
go build -o rsf ./cmd/rsf

# 生成 100 万行、50 列的 orders 表（orders.tbl 行存 + orders.col 列存，SORTKEY year,month）
./rsf gen -dir data -rows 1000000

# 查询（默认列存引擎；-engine row 使用第 0 步行存引擎）
./rsf query -dir data "SELECT SUM(amount) FROM orders WHERE year = 2026"

# 同一条 SQL 在行存与各种列存配置下运行，并校验结果一致
./rsf bench -dir data "SELECT SUM(amount) FROM orders WHERE year = 2026"

# 查看 Footer 与每个 RowGroup 的 Zone Map
./rsf inspect -dir data -cols year,amount
```

### 支持的 SQL

```sql
SELECT * | col | SUM/COUNT/MIN/MAX/AVG(col) | COUNT(*) [, ...]
FROM table
[WHERE col op literal [AND ...]]      -- op: = != <> < <= > >=
[GROUP BY col [, ...]]
[LIMIT n]
```

`table` 对应 `-dir` 下的 `table.col` / `table.tbl`。结果按输出列排序，保证两种引擎输出可直接比较。

## 示例结果

在本开发容器上（100 万行，50 列，16 个 RowGroup，页缓存已热）：

```
SELECT SUM(amount) FROM orders WHERE year = 2026

engine                                          time   bytes read   speedup
row store (step 0)                         1.886326s   331.69 MiB      1.0x
col: full scan (no zone map, no late mat.)  16.219ms    15.41 MiB    116.3x
col: + zone maps                             2.474ms     2.31 MiB    762.5x
col: + late materialization                  2.111ms     2.31 MiB    893.7x
col: same, 1 worker                          3.066ms     2.31 MiB    615.1x
```

- **列裁剪**：只读 `year` 与 `amount` 两列的字节区间（15 MiB，而行存要读 332 MiB）。
- **Zone Map + SORTKEY**：数据按 `year, month` 排序，16 个 RowGroup 中只有 `year` 区间包含 2026 的少数几个会被读取。
- **延迟物化**：先只读过滤列，生成选择向量；若某 RowGroup 无命中行，则输出列完全不读（见 `rsf query` 输出中的 “pruned after filter”）。

数字因机器而异，用 `rsf bench` 在自己的机器上复现。

## 执行流程（第 2 步）

```
Footer Zone Map 剪枝（只读几十 KB 元数据）
        │
        ▼  幸存 RowGroup 进入固定线程池
Scan 过滤列 ─► 每 1,024 行一个 Batch ─► 过滤内核写 SelectionVector
        │                                   │
        │   该 RowGroup 无命中 ◄────────────┘ 直接结束，不读输出列
        ▼
读取输出列（延迟物化）─► HashAgg / Projection（每个 worker 私有状态）
        │
        ▼  流水线阻塞边界
合并各 worker 的局部聚合 ─► 排序 / LIMIT ─► 结果
```

## `.col` 文件格式

```
"RSFC"                                   4 字节头部魔数
RowGroup 0: chunk(col0) chunk(col1) ...  每列连续存放
...
Footer: schema | SORTKEY | 每个 chunk 的 offset/length/NullCount/Min/Max
Trailer: FooterLength u32 | Magic u32    固定 8 字节
```

列 chunk：`[NullBitmap（仅 NullCount>0 时）][数据]`；定长列为 `n × 8` 字节，字符串列为 `(n+1) × u32 Offsets` + 字节池。目前不做压缩，因此 `.col` 体积大于文本行存（数值固定 8 字节）。

## 测试

```bash
go test -race ./...
```

`internal/exec` 的测试以第 0 步行存引擎为 oracle，在多种 RowGroup 大小、线程数和开关组合下，对固定查询集与 150 条随机生成的查询比对结果；另有用例断言 Zone Map 剪枝和延迟物化确实减少了读盘字节。

## 后续路线

第 3～9 步（MPP Shuffle、外置共识与快照、Codegen、CBO、MVCC/VACUUM、WLM/Spilling、存算分离）见 [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md)。在进入第 3 步之前，比较自然的单机补强是列编码/压缩（RLE、字典、位打包）以及 `HashJoin` / `Sort` 算子。
