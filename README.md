# Azure Incremental Ingestion Pipeline (ADF + Databricks)

An end-to-end incremental pipeline on Azure: **Azure Data Factory** loads only new and changed rows from **Azure SQL** into **ADLS Gen2** using a watermark, then runs a **Databricks** notebook that MERGEs them into a **Unity Catalog Delta table**.

## Architecture
![Pipeline](databricks/pipeline.png)
```
Azure SQL (dbo.orders, dbo.watermark)
   │  1. Lookup old + new watermark
   ▼
Azure Data Factory  ── 2. Copy delta ──►  ADLS Gen2  raw/orders/incremental/*.parquet
   │                                          │
   │                                          ▼ 3. Notebook activity
   │                                   Databricks: dedupe + Delta MERGE
   │                                          │
   │                                          ▼
   │                                   Unity Catalog: sales.orders_silver
   │
   └── 4. Stored procedure updates watermark (only after MERGE succeeds)
```

| Layer | Resource |
|---|---|
| Source | Azure SQL Database (serverless, free offer) |
| Orchestration | Azure Data Factory, pipeline `pl_orders_incremental` |
| Raw storage | ADLS Gen2 (hierarchical namespace), container `raw` |
| Transformation | Azure Databricks notebook `nb_merge_orders_silver` |
| Target | Delta table `sales.orders_silver` (Unity Catalog) |
| Version control | This repo: ADF JSON on `main`, ARM templates on `adf_publish` |

## Pipeline flow

1. **Set variable** `v_file_name`: computes the output file name once per run.
2. **Lookup** `lkp_old_watermark`: last successful watermark from `dbo.watermark`.
3. **Lookup** `lkp_new_watermark`: `MAX(last_modified)` from `dbo.orders`.
4. **Copy** `copy_orders_delta`: rows where `old < last_modified <= new` → Parquet in `raw/orders/incremental/`.
5. **Notebook** `nb_merge_silver`: reads that file, keeps the latest row per `order_id`, then `MERGE`s into silver with a newer-wins condition.
6. **Stored procedure** `sp_update_watermark`: saves the new watermark.

## Design decisions

- **Watermark window with an upper bound** (`<= new`): rows arriving during the copy are picked up by the next run, never lost or duplicated.
- **Watermark moves last**: if any step fails, the next run reprocesses the same window.
- **Idempotent MERGE**: batch deduplication plus `WHEN MATCHED AND s.last_modified > t.last_modified` means replays never overwrite newer data.
- **Parameterized sink dataset** (`folderPath`, `fileName`): one dataset reusable for any table.
- **Managed identity everywhere**: ADF → SQL, ADF → ADLS, ADF → Databricks, and a Databricks Access Connector → ADLS. No keys or passwords stored.
- **Least privilege in Unity Catalog**: the pipeline identity has READ FILES on the raw location and write access only to the `sales` schema.
- **Operations**: daily schedule trigger, per-activity retries (3 × 60 s), failed-run alert in Azure Monitor.
- **UTC timestamps** end to end; convert only for display.

## Debugging story: the watermark precision bug

**Symptom:** every run re-copied the same 3 rows, even with no source changes.

**Diagnosis:** the Copy activity's input showed the old watermark `10:47:36.6066667` vs the real max `10:47:36.6078652`. The 1.2 ms gap pointed to SQL Server's legacy `DATETIME` type (1/300 s steps). ADF's `DateTime` stored-procedure parameter was being sent as `DATETIME`, while the column is `DATETIME2` (100 ns).

**Fix:** carry the watermark as a string (`CONVERT(VARCHAR(27), ..., 121)` in the Lookups, String parameter type in the stored procedure).

**Lesson:** precision and type mismatches between source, orchestrator and watermark store silently break incremental loads.

## Other issues solved

| Issue | Fix |
|---|---|
| Scheduled run failed with a connection timeout | Serverless SQL was auto-paused; added activity retries |
| Copy and notebook computed different file names | `utcNow()` is evaluated each call; compute once in a variable |
| Missing resource providers on a new subscription | Registered `Microsoft.Insights`, `Microsoft.Databricks` |

## Known limitations and production improvements

- Watermarks miss **hard deletes** and updates that don't bump `last_modified` → CDC / Change Tracking, soft deletes or an update trigger.
- **Late-committing transactions** → read with an overlap window; the idempotent MERGE absorbs duplicates.
- Interactive cluster used due to trial quota → **job clusters** in production.
- Single table → **metadata-driven** pipeline (control table + ForEach).
- Empty runs still invoke the notebook → **If Condition** on rows copied.
- Public endpoints → **private endpoints** and CI/CD deployment of the ARM templates.

## Source schema

```sql
CREATE TABLE dbo.orders (
    order_id INT PRIMARY KEY,
    customer VARCHAR(50),
    amount DECIMAL(10,2),
    last_modified DATETIME2 DEFAULT SYSUTCDATETIME()
);

CREATE TABLE dbo.watermark (table_name VARCHAR(100), watermark_value DATETIME2);

CREATE PROCEDURE dbo.usp_update_watermark @table VARCHAR(100), @value DATETIME2
AS UPDATE dbo.watermark SET watermark_value = @value WHERE table_name = @table;
```

## Notebook (Databricks)

The MERGE logic lives in `databricks/nb_merge_orders_silver.py`.
