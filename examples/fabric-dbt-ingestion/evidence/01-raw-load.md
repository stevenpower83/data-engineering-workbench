# 01 — Raw load and replay (observed 2026-12-01)

Feed `orders`, source `jaffle_shop_orders.parquet` (public sample), target `dbo.lab_orders_raw`.
Batch id `5d7b99977eab61d1`, fingerprint `md5:f13153684fa138f6e1cd9a8a6b337010` (from the blob's Content-MD5 header).

| Run | Outcome | File rows | Batch rows | Total rows | Distinct IDs | Null IDs | Batches |
|---|---|---|---|---|---|---|---|
| 1. First load | loaded: new batch | 99 | 99 | 99 | 99 | 0 | 1 |
| 2. Same file again | skipped: batch already loaded | — | 99 | 99 | 99 | 0 | 1 |
| 3. After forcing the log row back to `started` (simulated crash after COPY INTO) | recovered | 99 | 99 | 99 | 99 | 0 | 1 |

Batch log after run 3:

```
batch_id         | feed   | status    | attempts | rows_loaded
5d7b99977eab61d1 | orders | succeeded | 2        | 99
```

Not yet exercised: a genuinely new batch (needs a second file with different content).
