# MySQL 8.0 `performance_schema` & `SHOW GLOBAL STATUS` Evidence (Dual-1 + REPEATABLE-READ)

## 1. Before Fix (`ab_c512`, frozen `a3f5c490`, `4/100/200` — all 16 buckets updated per batch)

- `Com_commit`: `2,413` | `Com_insert`: `2,402` | `Com_update`: `38,321` (`16 updates / batch`)
- `Innodb_row_lock_waits`: **`2,250`** (`93.8%` of batches blocked!)
- `Innodb_row_lock_time`: **`117,973 ms`** (`avg = 52 ms`, `max = 172 ms`)
- `Innodb_os_log_fsyncs`: `5,937` | `Innodb_data_fsyncs`: `11,547`

Top SQL Digests (`voucher_cap_openloop`):
| SQL Digest | Count | Total ms | Avg ms | Lock ms |
|---|---:|---:|---:|---:|
| `UPDATE tb_voucher_stock_bucket SET stock = stock - ? WHERE voucher_id = ? AND bucket_id = ? ...` | 38,321 | **126,915.4** | **3.312** (`53.0/batch`) | **118,006.1** (`93.0%`!) |
| `COMMIT` | 2,413 | 36,930.1 | 15.305 | 0 |
| `INSERT IGNORE INTO tb_voucher_order ...` | 2,399 | 3,981.8 | 1.660 | 3.9 |
| `SELECT @@SESSION.transaction_read_only` | 40,731 | 2,544.4 | 0.062 | 0 |

## 2. After Fix — Formal 30s Ladder (`fix_ladder30_b100`, `255e864`, `4/100/200` — disjoint 4-bucket consumer slices, 850,000 orders)

- `Com_commit`: `8,834` | `Com_insert`: `8,820` | `Com_update`: `8,820` (`1 update / batch`)
- `Innodb_row_lock_waits`: **`0`**
- `Innodb_row_lock_time`: **`0 ms`** (`avg = 0 ms`, `max = 0 ms`)
- `Innodb_os_log_fsyncs`: `13,002`

Top SQL Digests (`voucher_cap_openloop`):
| SQL Digest | Count | Total ms | Avg ms | Lock ms |
|---|---:|---:|---:|---:|
| `COMMIT` | 8,681 | 210,880.6 | 24.292 | 0 |
| `INSERT IGNORE INTO tb_voucher_order ...` | 8,809 | 18,453.4 | 2.095 | 17.8 |
| `UPDATE tb_voucher_stock_bucket SET stock = stock - ? ...` | 8,815 | **2,558.0** | **0.290** (`158x` faster!) | 10.3 |
| `SELECT @@SESSION.transaction_read_only` | 17,620 | 1,698.4 | 0.096 | 0 |

## 3. After Fix — `4/100/200` Ceiling Probe (`fix_ceil_b100`, `12k–18k QPS`, 920,000 orders)

- `Com_commit`: `9,239` | `Com_insert`: `9,239` | `Com_update`: `9,239` | `Innodb_os_log_fsyncs`: `10,202`
- `Innodb_row_lock_waits`: **`0`** | `Innodb_row_lock_time`: **`0 ms`**
- `COMMIT`: `9,119` calls, `avg = 24.061 ms` | `INSERT IGNORE`: `avg = 2.025 ms` | `UPDATE bucket`: `avg = 0.349 ms`
- Top Global File I/O Waits (`events_waits_summary_global_by_event_name`):
  - `wait/io/file/innodb/innodb_log_file`: `62,396.5 ms` (`77,113` waits)
  - `wait/io/file/innodb/innodb_data_file`: `47,364.7 ms` (`33,016` waits)
  - `wait/io/file/sql/binlog`: `43,821.7 ms` (`14,079` waits)
  - `wait/io/file/innodb/innodb_dblwr_file`: `36,837.9 ms` (`10,934` waits)

## 4. After Fix — `4/250/500` Ceiling Probe (`fix_ceil_b250`, `16k–24k QPS`, 919,996 orders)

- `Com_commit`: `3,980` | `Com_insert`: `3,980` | `Com_update`: `3,980` | `Innodb_os_log_fsyncs`: `6,133`
- `Innodb_row_lock_waits`: **`0`** | `Innodb_row_lock_time`: **`0 ms`**
- `COMMIT`: `3,937` calls, `avg = 23.709 ms` | `INSERT IGNORE` (250 rows): `avg = 4.920 ms` | `UPDATE bucket`: `avg = 0.370 ms`
