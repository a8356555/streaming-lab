# Phase 2 — Attack It（chaos suite + naive 對照 + 對帳）Plan

> Status: done（見 `../FINDINGS.md` 與 `../roadmap.md`）
> 對應 SPEC.md「Phase 2 — 攻擊它」與 [db-warehouse §3–4](../../SPEC.md)
> 前置：Phase 1 walking skeleton（offset-in-snapshot、per-partition-min watermark、seam union）已綠。
> late-event 政策方向已由 Alan 拍板：**先讓失效可見 → 實作保守遲到窗口當修復（T 單調不回退）→ late side-path 進 backlog**。

## 0. 本 phase 的鐵律（來自 Phase 1 verify 的血淚教訓）

Phase 1 每個測試都「全綠但有洞」——盲區是「ClickHouse 補位遮蔽了湖的 tail 遺失」。
所以 Phase 2 的每個 chaos 測試 **必須雙向斷言**：

- **失效真的發生**：broken/naive 路徑在該場景下 `結果 != ground truth`（斷言錯誤數字真的出現，不是靜默通過）。
- **修復真的擋住**：correct/fixed 路徑 `結果 == ground truth`。
- **變異自查**：把對應的修復邏輯改成 no-op，該 chaos 測試必須從綠變紅（否則測試沒有牙齒）。

ground truth 一律走獨立路徑（generator 的 JSONL 直接算），永不經被測系統。

## 1. 可重用注入器（chaos/injectors.py）— 同時是 data-agent 的 eval ground truth

設計成**純函式 + 可被外部 import**（data-agent Phase 2 eval 會 import 這些）。
每個注入器吃一個 `list[OrderEvent]`（或 produce plan）回傳新的 list（immutable，不改原 list），
並回傳一份 `InjectionManifest`（記錄注入了什麼、預期效應），供測試斷言與 data-agent 當 ground truth。

```python
# chaos/injectors.py
@dataclass(frozen=True)
class InjectionManifest:
    kind: str                       # "late" | "duplicate" | "reorder" | "drift"
    injected_event_ids: tuple[str]  # 新增/重複/移動的事件
    params: dict                    # W、lateness、dup_count...
    note: str

def inject_late(events, *, count, lateness_ms, cfg) -> tuple[list[OrderEvent], InjectionManifest]:
    """把 count 筆事件的 event_time 往回撥 lateness_ms（> W），並排到序列尾端（到達晚）。"""

def inject_duplicates(events, *, count, seed) -> tuple[list[OrderEvent], InjectionManifest]:
    """複製 count 筆事件（同 event_id、同內容）插到後面——模擬 producer retry。"""

def inject_reorder(events, *, partitions, skew_batches, cfg) -> tuple[list[OrderEvent], InjectionManifest]:
    """讓某些 partition 的 produce 順序落後 skew_batches——模擬 partition 間 skew。"""
```

注入器只改「要 produce 什麼」；produce 與 JSONL 真值仍走 generator。真值永遠反映注入後的完整事件集。

## 2. Chaos 場景（每個一個 pytest，雙向斷言）

| # | 場景 | 注入 | broken/naive 斷言（失效） | correct/fixed 斷言（擋住） | 決定性來源 |
|---|---|---|---|---|---|
| 1 | 遲到事件 | inject_late(lateness>W) | 縫在 transient 視窗漏掉遲到事件：`seam_count == gt−k`（W 太小，T 越過它，路由到落後的湖） | 保守 W（≥ 遲到量）：遲到事件留在 CH 側 → `seam == gt` | 控制 landing 未處理遲到事件時查詢 |
| 2 | 重複事件 | inject_duplicates | 無去重：`lake_count > gt`（GMV 灌水） | 去重（event_id）：`== gt` | producer retry 產生同 event_id 二份 |
| 3 | 亂序/skew | inject_reorder | global-max watermark 下 T 越過落後 partition → 漏（**unit test 證實**，非 e2e）| per-partition min：亂序到達下 e2e `== gt`（test_chaos_reorder）| partition 間消費不均 |
| 4 | Commit 多時點 kill | Phase 1 crash 擴成多點 | **naive**（consumer-group offset）：`naive_lake < gt`（永久漏） | **correct**（offset-in-snapshot）：`== gt` | kill 落在 offset-commit 與 data-write 之間 |
| 5 | 漂移注入 | 只改 CH 端 MV 邏輯 | 對帳 job：`|CH−Lake|/Lake > 0.1%` → 告警觸發 | 未注入：無告警 | CH MV 用錯誤聚合（模擬 bugfix 只修一邊） |

**本 phase 實作優先序（walking skeleton of chaos，交付殺手表格）**：
場景 4（naive vs correct，thesis 核心）→ 場景 1（Alan 指定的 late broken→fixed）→ 場景 5（對帳+漂移）→ 場景 2/3（去重、skew）。
未能全部實作到綠的，plan 標明狀態，不淺假實作。

## 3. Naive mode 對照組（場景 4 的核心機制）

`naive_mode/naive_landing_job.py`（新增，非 Phase 1 的 antagonist 原檔）：沿用 dual-write 精神——
- offset 存 **consumer group**（`consumer.commit()` 每 0.5 秒一次，把讀到的都標記已消費，不管寫了沒），與資料寫入**不同事務**。
- 資料 append 到獨立 Iceberg 表 `orders_naive`（無 offset-in-snapshot）。
- **bug 的時序**：kill 落在「offset 已 commit」與「batch 尚未 append」之間 → 重啟從已 commit 的 offset 續跑 → 那批事件**永久漏**。

correct path = Phase 1 的 LandingJob（offset-in-snapshot，kill → 孤兒 → 重讀 → 不漏）。

切換機制：測試各自實例化 `NaiveLandingJob(cfg)` vs `LandingJob(cfg)`，同一注入序列、同一 kill 時序，對照結果。
（flag 切換在 FINDINGS/report 層面呈現為「naive vs correct」兩欄。）

## 4. 保守遲到窗口（場景 1 的修復；T 單調不回退）

診斷 + 修復兩件事：
- **診斷（新增）**：landing job 記錄觀測到的最大遲到量 `observed_max_lateness_ms`（= running_max_event_time − event.event_time，floor 0）寫進 snapshot summary。這讓系統能**告訴你 W 設太小**。
- **修復（保守静態 W）**：把 T 的遲到窗口設到 ≥ 實際遲到量，T 就停在遲到事件的 event_time 之下 → 遲到事件落在 CH（新鮮且完整）側，而非被過早路由到落後的湖。這是「把静態 W 設大到 ≥ 實際遲到量」；T 仍單調不減（G 回退已發布的 T 不在選項），只是一開始就不讓 T 越過遲到區。
- late side-path（H）進 backlog（Alan 定）。monotonic T 不回頭（G 排除）——診斷讓你把 W 設對，而不是事後倒轉已發布的 T。

snapshot summary 新增 key：`streaming-lab.watermark.observed_max_lateness_ms`。

## 5. 對帳 job（場景 5）

`reconcile/job.py`：
- 選一個「已關帳」窗（模擬 D-2；測試用固定 event_time 區間當「那一天」）。
- 兩邊算同組核心指標：`count`、`gmv`、`distinct order_id`，皆限定在該窗的 event_time 區間。
  - Lake 側：Iceberg scan WHERE event_time ∈ [day_start, day_end)。
  - CH 側：orders_ch WHERE event_time ∈ [day_start, day_end)。
- 差異率 `|CH − Lake| / Lake`；任一指標 > 0.1% → 產生 `ReconAlert`。
- 輸出 `ReconResult{ day, metrics{ch,lake,diff_pct}, alerts:list[ReconAlert] }`，寫入 `reconciliation_log`（記憶體/檔案；測試斷言）。
- 告警格式：`ReconAlert{ metric, ch_value, lake_value, diff_pct, threshold }`。

漂移注入：建 CH pipeline 時用「壞掉的 MV」（例：把 cancelled 也當 +amount，或漏掉 cancelled）→ CH GMV 偏離湖 → 對帳當窗差異率跳過 0.1% → 告警。
斷言：無漂移 → `alerts == []`；有漂移 → 對應 metric 的 alert 存在且 diff_pct 合理。

## 6. 介面契約與新增檔案

```
src/streaming_lab/chaos/__init__.py
src/streaming_lab/chaos/injectors.py        # 可重用注入器（data-agent import）
src/streaming_lab/naive_mode/naive_landing_job.py   # consumer-group offset dual-write
src/streaming_lab/lake/catalog.py           # + create_naive_orders_table()（複用 schema）
src/streaming_lab/lake/landing_job.py        # + observed_max_lateness 診斷（保守静態 W，非 retroactive 回退）
src/streaming_lab/reconcile/__init__.py
src/streaming_lab/reconcile/job.py           # 對帳 job + ReconResult/ReconAlert
tests/test_chaos_crash_naive_vs_correct.py   # 場景 4（killer）
tests/test_chaos_late_events.py              # 場景 1（broken→fixed）
tests/test_reconciliation_drift.py           # 場景 5
tests/test_chaos_duplicate.py                # 場景 2（若決定性可達）
tests/test_chaos_reorder_skew.py             # 場景 3（若決定性可達）
tests/chaos_helpers.py                       # 共用：跑 naive/correct landing、算 lake 指標
```

conftest 的 per-test 隔離（unique topic/table/CH pipeline）沿用 Phase 1；naive 場景額外建 `orders_naive_<suffix>` 表。

## 7. 任務清單（≤1hr 粒度）

- [x] T2.1 本計畫
- [x] T2.2 chaos/injectors.py（late/duplicate/reorder + manifest）
- [x] T2.3 naive_mode/naive_landing_job.py + catalog.create_naive_orders_table
- [x] T2.4 場景 4 test（naive vs correct crash，killer）→ 綠（correct 50000 / naive 30000）
- [x] T2.5 landing_job 加 observed_max_lateness 診斷 + 保守 W 路徑
- [x] T2.6 場景 1 test（late broken→fixed）→ 綠（3 tests）
- [x] T2.7 reconcile/job.py + 場景 5 test（drift）→ 綠（GMV 149% 告警）
- [x] T2.8 場景 2（去重）→ 綠。**場景 3（skew）e2e 延後 Phase 3**：per-partition-min
       的必要性已由 test_watermark_unit 單測證實（min→max 變異兩測變紅），動態 skew
       的端到端注入器 inject_reorder 已備但 e2e 斷言延後（scope discipline）。
- [x] T2.9 FINDINGS 殺手表格（真數字）+ ADR-005 dedup 提案（decision TODO Alan）
- [x] T2.10 全 suite 14 passed；變異自查（watermark min→max）確認；報告

**決定性難點記錄（給後續 phase）**：naive crash 的 sleep-then-kill 因 subprocess 啟動
（重 import + catalog load）吃掉時窗而不決定性 → 改用 `--fault-crash-after N`（真 SIGKILL
打在精確機制點）。這是標準 fault injection，非造假：崩潰後的**恢復邏輯**（consumer-group
offset 續跑 → 漏）才是被測機制，crash 點注入只是讓它決定性。

## 8. 不做（推 Phase 3/4）

k6 壓測、hero GIF、CDC upsert、late side-path（H）、adaptive-W 的 retroactive 修復、
scale-to-failure（Phase 4）。schema registry、多節點。
