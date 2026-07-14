# streaming-lab — Future Directions (TODO / spike backlog)

> 2026-07-13 整理。roadmap.md 記「本 repo 的下一步」（Phase 3/4）；本檔記「概念遷移」——把本
> repo 驗證過的 data-infra 紀律搬到相鄰領域的 spike 候選。每項標 impress 點 + spike scope +
> kill criteria。**一次只開一個**，且不先於主線 Phase 3/4。

## 主線後續（詳見 roadmap.md）

- **Phase 3 壓測**：吞吐/延遲曲線 + 場景 3 動態 skew 誘發的 T-safety 時窗 e2e（Phase 2 誠實延後項）
- **Phase 4 scale-to-failure**：交易所量級（百萬事件/日）→ 十億級敘事，找出每個組件的第一個崩點
- **CDC upsert 縫**（backlog）：mutable 資料的縫查詢——append-only 之外的深水區

## 概念遷移組：RAG / knowledge 管線的 data-infra 紀律

> 完整可執行 spec 見 `alan/docs/portfolio/06-future-spikes-specs.md` §freshness-lab。
> 與 kb-benchmark（`05-kb-benchmark-spec.md`）Phase 2 協調，成熟後可獨立 repo。

### F1. RAG freshness watermark + 縫查詢 ★★★★★（優先）
向量索引永遠落後源文件，但沒有 RAG 產品告訴你落後多少（隱形 confident-stale）。
把本 repo 的縫語意原樣搬過去：索引(<T) 權威 ∪ live search(≥T)，答案附新鮮度聲明。
- impress：「我把 Iceberg<T ∪ CH≥T 的縫思想搬進 knowledge 管線」——沒人做過
- spike：文件流 + 可注入 lag 的索引器 + 縫查詢層；chaos：拉大 lag → 斷言答案完整或顯式聲明 staleness（**不允許 silent stale** = killer 斷言）
- kill：若主流 RAG 框架已內建可驗證的 freshness 語意 → 記錄即止

### F2. 知識庫對帳 job ★★★★★（優先，與 F1 同組）
定期抽樣源文件重抽取 → 對照已入庫結構化表，量抽取期 drift。照本 repo reconcile/job.py 模式抄
（含閾值邊界測試）。oracle = 源文件目錄全量重掃。
- impress：抽取期錯誤比檢索期更隱蔽（ingest 抽錯→每查必錯），正需要獨立對帳稽核

### F3. CDC for knowledge ★★★★☆
源文件 update/delete → derived 表 + embedding 的傳播 lag 量測；delete 的 tombstone 傳播
（接 s3-lsm B4 ann-delete-lab 的殘留窗口量測）。
- impress：GDPR 刪除在 knowledge 管線的端到端追蹤——合規×data-infra 交集

## 排程紀律

F1+F2 一組先行（2 週末，共用 harness）；F3 等 B4 有結果後接。全部後於主線 Phase 3。
變異自查底線：拔掉縫查詢 live 側 → staleness chaos 測試必紅。
