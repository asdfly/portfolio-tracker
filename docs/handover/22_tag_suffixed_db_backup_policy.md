# 22 — tag 后缀 DB 备份书面策略

> 状态：**IMPLEMENTED（2026-12-21 丹哥批准「按推荐方案执行」，全阶段落地）** ｜ 提出日期：2026-12-21 ｜ 适用范围：`data/backups/` 顶层
> 关联：`scripts/backup_db.py`、`tests/test_d14_backup.py`、`run_analysis.py` (`run_database_backup`)、`docs/handover/12_engineering_invariants.md` §库副本落点
> 本文件确立"哪类备份留多少、谁清理、怎么清理"的书面规则；含代码改造规格与存量处置，各阶段落地状态见 §10。
>
> **落地摘要（2026-12-21）**：B 类存量 35 → 删 23（akshare_sina 19 + westock 4，回收站软删除、`gone=True` 逐条复核）、留 B1 10（akshare_sina 7 + westock 3）+ B2 2；10 个保留库 `integrity_check=ok`。代码新增 `cleanup_tag_backups()`（按 source 分组、回收站软删除）并接入 `run_analysis.py` 阶段零 + `backup_db.py main()`；`tests/test_d14_backup.py` 20/20 全绿。生成方两条链（16:00 `79b8f3e1` / 21:05 `790c0ce5`）prompt 已切换标准 `.db` 命名，禁旧 `portfolio.db.bak_*`。

---

## 0. 一句话结论

tag 后缀 DB 备份（35 个 / 约 5.9 GB）长期只增不减，根因是**命名规范与清理 glob 契约不一致**：`cleanup_old_backups()` 用 `glob("*.db")`，而这类文件以 `_akshare_sina` / `_westock` / `.bak` 结尾，永远匹配不到。治理需双轨并行：**短期扩展清理匹配规则（仓库内、可测试）**，**长期统一生成方命名为 `.db` 结尾（治本）**；存量一次性清理须经授权，走回收站软删除。

---

## 1. 背景与根因

### 1.1 实测现状（2026-12-21 当轮只读扫描）

| 项 | 实测值 |
|---|---|
| `data/backups/` 全部条目 | 106 |
| 顶层 `*.db`（A 类，受清理管辖） | 17 |
| tag 后缀 DB 备份（B 类） | **35** |
| B 类时间跨度 | 2026-11-26 ~ 2026-12-20（约 25 天） |
| B 类占用 | **约 5.9 GB**（单份 163–174 MB） |
| B 类日增速 | 1–2 个/日（16:00 链每日；21:05 链仅交易日） |
| `-shm/-wal` 伴随文件 | 12（SQLite 残留） |
| 证据锚点 / 用途目录 | 10 / 32（不在本策略范围） |

### 1.2 根因（结构性缺口，非偶发）

```
# scripts/backup_db.py:64,80,94,104
backups = sorted(bak_dir.glob("*.db"), key=...)   # ← 只匹配以 .db 结尾
```

- `glob("*.db")` 仅匹配**文件名以 `.db` 结尾**的文件。
- tag 备份命名为 `portfolio.db.bak_<YYYYMMDD>_<HHMM>_akshare_sina`（以 source 名结尾）与 `portfolio.db.pre_c1_20261209.bak`（以 `.bak` 结尾），**两者都不以 `.db` 结尾 ⇒ 完全逃逸清理**。
- 生成方（每日写库前 `cp`）持续产出，清理方永远看不见 ⇒ 单调累积。这是"命名契约不一致"的结构性缺口，与 A 类"顶层失控"（09-20 已修）同源，但**从未被识别**。

### 1.3 生成源（依据文件名时间戳 + 执行记忆日志）

| 生成器 | 命令形态 | 产物命名 | 频率 |
|---|---|---|---|
| 16:00 夜链 `79b8f3e1` | 写库前 `cp`/`shutil.copy2` 生产库 | `portfolio.db.bak_<ts>_akshare_sina` | 每日（含周末） |
| 21:05 当日主链 `790c0ce5` | 同上 | `portfolio.db.bak_<ts>_akshare_sina` | 仅交易日 |
| 早期 westock 链（已停） | 同上 | `portfolio.db.bak_<ts>_westock` | 历史，11-26~12-02 |
| 一次性补丁脚本 | 同上 | `portfolio.db.<tag>_<ts>.bak` | 事件触发 |

> 注：16:00/21:05 链在客户端/服务端自动化定义中，备份动作是各链 prompt 内的写库前步骤，不在仓库 Python 代码中（故全仓 grep 不到精确命名串）。这是"生成方分散、清理方单一"的治理难点。
>
> **⚠️ 落地时实测修正（2026-12-21）**：21:05 链 prompt 步骤 2 确有明确 `cp ... portfolio.db.bak_<ts>_2105_akshare_sina`（生成源确认）；但 16:00 链 `79b8f3e1` **当前 prompt 文本无备份步骤**，而其执行记忆逐日记录 `portfolio.db.bak_<ts>_1600_akshare_sina`（12-15~12-20 连续 6 日可查，含 12-20 最新一次）——即 agent 依据历史惯例在写库前 cp，而非 prompt 明文指令。这是"惯例驱动、未入 prompt"的隐性生成源。阶段 4 已据此在 16:00 链 prompt 显式新增步骤 0 标准命名备份指令并禁旧命名，同时保留其告警判定项，避免惯例继续产出逃逸命名的 B1。

---

## 2. 术语与分类

| 类 | 定义 | 命名形态 | 数量 | 是否受现行清理管辖 |
|---|---|---|---|---|
| **A** | 顶层标准 DB 备份 | `portfolio_<tag>_<ts>.db`、`portfolio_<YYYYmmdd_HHMMSS>.db` | 17 | ✅ 是（`glob("*.db")`） |
| **B1** | tag 后缀·滚动型 | `portfolio.db.bak_<YYYYMMDD>_<HHMM>_<source>` | 33 | ❌ 否 |
| **B2** | tag 后缀·事件型 | `portfolio.db.pre_c1_20261209.bak`、`portfolio.db.systemcheck_20261209.bak` | 2 | ❌ 否 |
| **C** | SQLite 伴随残留 | `*.db-shm` / `*.db-wal`（0 或 32 KB） | 12 | ❌ 否 |
| **D** | 证据锚点 / 小文件 | `*.md.bak_*`、`sidecar_*.json`、`history_*.json`、`task_*.xml` | 10 | ❌ 否（铁律：gzip 进 archive，不删） |
| **E** | 用途目录 | `seed_ff_*`、`archive`、`*_pre_*` | 32 | ❌ 否（不删） |

**本策略仅治理 B 类（B1 + B2）**。A 类沿用 09-22 拍板策略（最近 7 个）；C 类按残留清理；D/E 类不在范围。

---

## 3. 命名规范

### 3.1 现行命名（缺陷）

- `portfolio.db.bak_<YYYYMMDD>_<HHMM>_<source>` —— 以 source 名结尾，不匹配 `*.db`。
- `portfolio.db.<tag>_<ts>.bak` —— 以 `.bak` 结尾，不匹配 `*.db`。

缺陷：命名与清理 glob 契约脱节，导致清理失效；且两种形态并存，无法用单一规则治理。

### 3.2 目标命名（治本，待生成方切换后生效）

统一以 `.db` 结尾，形如：

```
portfolio_<tag>_<YYYYmmdd_HHMMSS>.db
例：portfolio_akshare_sina_20261220_160023.db
    portfolio_westock_20261202_160341.db
```

好处：自动纳入 `glob("*.db")` 管辖，无需为 tag 备份维护特殊匹配规则；与 A 类统一心智。

### 3.3 过渡规则

- 生成方切换前，B1 存量按 §4 保留规则由 §5.2 扩展清理逻辑治理。
- 生成方切换后，新命名直接进入 A 类清理通道；历史 `portfolio.db.bak_*` / `*.bak` 不再新增，随清理自然消亡。
- 两种命名在过渡期**并存**，清理规则必须同时覆盖（见 §5.2）。

---

## 4. 保留策略

| 类型 | 保留规则 | 理由 |
|---|---|---|
| **B1 滚动型** | 按 mtime 保留最近 **7 个**；`keep_min=3` 保护最近 3 个；年龄上限 7 天（与 A 类对齐，条数与年龄取交集） | A 类已有 7 个全天快照兜底；B 类作为写库前短周期回滚网，7 个覆盖约 3–4 个交易日足够；数字与 A 类统一，便于运维心智 |
| **B2 事件型** | **不纳入自动清理**；默认保留，超过 30 天且确认无引用后，gzip 归档至 `archive/` 并验 sha256 | 事件型是特定变更前的库状态锚点，具审计价值；铁律要求证据锚点归档而非删除 |

### 4.1 为什么是 7 个（而非按天数）

- A 类 `MAX_BACKUP_COUNT=7`（09-22 丹哥拍板，≈0.93 GB）已是既定基准。
- B 类单份约 170 MB，7 个约 1.2 GB；A+B 常驻约 2.1 GB，量级可控。
- 按"条数"而非纯"天数"：日增速不固定（周末 1 个、交易日 2 个），条数上限更可预测；年龄规则作为辅助防止长期不用的陈旧副本滞留。

---

## 5. 清理机制

### 5.1 触发与入口

- 现状：`run_analysis.py` 阶段零无条件调用 `backup_db.py`，其 `main()` 在 `backup_database()` 后调用 `cleanup_old_backups()`。
- 目标：在同一入口并列调用新增的 `cleanup_tag_backups()`，职责分离，不改动现有 `cleanup_old_backups()` 契约（保护既有测试）。

### 5.2 代码改造（✅ 已落地 2026-12-21）

> 本轮已修改生产代码并同步 `tests/` 回归用例，非规格建议。

`scripts/backup_db.py` 实际新增：

```python
B1_PREFIX = "portfolio.db.bak_"
B2_SUFFIX = ".bak"
B1_SOURCE_RE = re.compile(r"^portfolio\.db\.bak_\d{8}_\d{4}_(.+)$")
B1_MAX_COUNT = 7       # 每 source 组上限, 与 MAX_BACKUP_COUNT 对齐
B1_KEEP_MIN = 3        # 每 source 组最新 N 强制保护
B1_MAX_AGE_DAYS = 7

def _classify_tag_backup(name) -> 'B1'|'B2'|None: ...
def _b1_source(name) -> str: ...                      # 解析 source token
def compute_tag_backup_cleanup(backup_dir, max_count=7, max_age_days=7,
                               keep_min=3, now=None) -> dict: ...   # 纯计算, 无副作用
def recycle_delete(path) -> (rc, gone): ...           # SHFileOperationW / FOF_ALLOWUNDO
def cleanup_tag_backups(backup_dir, max_count=7, max_age_days=7,
                        keep_min=3, dry_run=False, delete_fn=None, now=None) -> dict: ...
```

**与规格建议的差异（落地时细化）**：
1. **按 source 分组**各自应用保留规则（非全局一刀切）——这是 §7.1 存量处置（akshare_sina 留7 / westock 留3）得以自然成立的关键：westock 链已停、7 个全超 7 天，`keep_min=3` 保护最近 3 个、其余 4 个按年龄淘汰。若全局计数则 westock 会被近 7 日的 akshare_sina 挤占至 0，丢失历史锚点。
2. `compute_tag_backup_cleanup()` 与执行分离（纯函数，便于 dry-run 与测试）；`delete_fn` 可注入（测试用 fake deleter，生产默认回收站）。
3. 精准识别：`portfolio.db.bak_` 前缀且非 `.bak` 结尾 = B1；`.bak` 结尾 = B2（只识别不删）；`-shm`/`-wal` 与 A 类 `*.db` 显式排除。

**接入点（两处并列调用）**：
- `run_analysis.py::run_database_backup()` —— 阶段零随主流程执行（15:30 主分析），失败仅 `logger.warning` 不中断（与 `cleanup_old_backups` 同语义）。这是"随主流程调用"的实际生效点。
- `scripts/backup_db.py::main()` —— 手动/CLI 入口，`--no-tag-cleanup` 可关、`--tag-cleanup-dry-run` 只看计划。

**关键约束**：

1. **精确匹配**：用前缀 `portfolio.db.bak_` + 排除 B2（`*.bak` 结尾），**禁止裸 glob 前缀删除**（铁律：曾误删 2 副本）。
2. **B2 隔离**：`portfolio.db.pre_c1_*.bak` / `*.systemcheck_*.bak` 等事件型绝不进入删除集合。
3. **回收站软删除**：ctypes `SHFileOperationW`（`FOF_ALLOWUNDO`），逐条 `rc`/`gone` 复核；`rc=2` 也可能是单条失败，必须逐条确认。
4. **不回溯 source 标签**：清理只删文件，不改任何已入库行的 source 历史标签。

### 5.3 执行纪律（铁律，任何清理必守）

- ✅ 回收站软删除，可恢复；❌ 禁止永久删除 / `rm -rf` / 前缀 glob。
- ✅ 精确文件名清单（硬编码或由严格规则生成并逐条打印）；❌ 禁止宽泛通配符。
- ✅ 逐条复核 `gone=True`；删除后对保留库跑 `integrity_check`。
- ✅ 生产库只读诊断；写库前备份。
- ✅ 清理日志留痕（日期、清单、数量、回收站位置）。

---

## 6. 责任归属

| 环节 | 责任方 | 动作 |
|---|---|---|
| 生成（B1） | 16:00 夜链 `79b8f3e1` / 21:05 主链 `790c0ce5` prompt | 写库前备份；**长期**：切换为标准 `.db` 命名（§3.2） |
| 生成（B2） | 一次性补丁/维护脚本 | 事件前备份；保留审计锚点 |
| 清理（B1） | `scripts/backup_db.py` 新增 `cleanup_tag_backups()` | 每次阶段零随主流程调用（§5.2） |
| 归档（B2） | 人工 | 超 30 天确认无引用后 gzip 进 `archive/` 并验 sha256 |
| 存量清理 | 人工授权后执行 | 按 §7 一次性处置，走回收站 |

---

## 7. 一次性存量处置（✅ 已执行 2026-12-21）

### 7.1 存量清单（35 个，全部在回收站可恢复前提下）

| 子型 | 数量 | 处置（实际结果） |
|---|---|---|
| B1 `*_akshare_sina` | 26 | 保留最近 7 个，其余 **19 个回收站软删除** ✅ |
| B1 `*_westock` | 7 | 保留最近 3 个作历史锚点，其余 **4 个回收站软删除** ✅ |
| B2 `pre_c1` / `systemcheck` | 2 | 不删；完整保留 ✅ |

> 处置合计：回收站软删除 **23 个**（≈3.9 GB），23/23 `rc=0` 且 `gone=True` 逐条复核通过；保留 B1 共 10 个 + B2 共 2 个，10 个保留库 `integrity_check=ok`。

### 7.2 与上一轮清理的关系

2026-12-21 已执行"按策略清理"：删除 A 类最旧 10 个 `*.db` + C 类 12 个 shm/wal（回收站，22/22 成功），B 类完整保留。本策略是 B 类治理的后续，两轮同日先后执行、不冲突；B 类删除项同样全部在回收站可恢复。

---

## 8. 验收标准（落地后实测 2026-12-21）

| # | 断言 | 期望 | 实测 |
|---|---|---|---|
| 1 | B1 滚动型顶层数量 | 分 source 各 ≤7 | ✅ akshare_sina=7、westock=3（westock 链已停，`keep_min=3` 保护历史锚点） |
| 2 | B2 事件型 | 未被自动清理 | ✅ 2 个保留未动 |
| 3 | 删除项 | 全部在回收站，`gone=True` 逐条复核 | ✅ 23/23 `rc=0` 且 `gone=True` |
| 4 | 保留库 | `integrity_check=ok` | ✅ 10 个保留库全 ok |
| 5 | 生成方 | 16:00/21:05 链新产物符合 §3.2 命名 | ✅ 两链 prompt 已切标准 `.db` 命名（下次运行生效） |
| 6 | 回归测试 | 原用例全绿 + 新增 B 类用例全绿 | ✅ `tests/test_d14_backup.py` 20/20 全过 |
| 7 | 观察期 | 落地后连续 7 日 B 类数量稳定 | ⏳ 进行中（自 2026-12-21 起，至约 12-28） |

---

## 9. 风险与边界

- **误删风险**：B1/B2 命名相近，靠"`.bak` 结尾 = B2"区分；判据必须当轮实测，禁止写死模板。
- **生成方不可控**：自动化 prompt 在客户端/服务端，仓库 CI 无法守护；切换命名后需人工在自动化面板核对。
- **周末备份**：16:00 链含周末产出，按条数保留时周末副本会被优先淘汰（mtime 更旧），符合预期。
- **证据锚点**：D 类（`sidecar_*.json`/`history_*.json` 等）绝不在本策略删除范围，铁律要求归档而非删除。
- **不碰 source 历史标签**：清理只涉及文件层面，不改数据库内容。

---

## 10. 落地路线图

| 阶段 | 动作 | 状态 |
|---|---|---|
| 0 | 本策略文档成文、分类与规则确立 | ✅ 2026-12-21 完成 |
| 1 | 丹哥批准策略（「按推荐方案执行」） | ✅ 2026-12-21 批准 |
| 2 | 仓库内改造 `backup_db.py` 新增 `cleanup_tag_backups()` + `tests/` 回归用例 | ✅ 完成（20/20 全绿） |
| 3 | 存量一次性清理（23 个，回收站软删除，逐条复核） | ✅ 完成（23/23 `gone=True`） |
| 4 | 自动化 prompt 切换标准 `.db` 命名（16:00 / 21:05 链） | ✅ 完成（两链 prompt 已更新） |
| 5 | 7 日观察期，验收入口 §8 | ⏳ 进行中（2026-12-21 ~ 约 12-28） |

---

## 附：决策项（✅ 2026-12-21 丹哥「按推荐方案执行」一次性拍板）

1. **B1 保留数**：7 个（与 A 类对齐）——采纳。
2. **B1 计数口径**：**分 source 各计**（akshare_sina 留 7、westock 留 3）——采纳（§7.1 处置赖此成立）。
3. **存量处置**：授权，已清理 23 个（回收站软删除）——已完成。
4. **代码改造**：授权阶段 2（`backup_db.py` + 测试）——已完成。
5. **生成方切换**：授权阶段 4（改两链自动化 prompt 为标准 `.db` 命名）——已完成。
