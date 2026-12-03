# Initial-order A/B lab

The healthy workload compares the unchanged control and candidate Spring Boot packages from separate source worktrees. Requests enter the normal `/api/voucher/{voucher}/seckill` controller. There are no fault hooks in these packages or the load driver.

Use a clean, unique Compose project name and nonconflicting ports. The client runs on its project bridge because this Docker Desktop host did not forward the published loopback sockets to Windows. MySQL, Redis and RabbitMQ use project-owned volumes. Each window inserts a new voucher with 16 buckets and 16,000 units. The app is recreated per round and receives a five-second warmup before its two measured windows. Both variants retain the production limiter (180/s with a 200-token initial burst), eight initial-order consumers, database pool size ten and normal logging settings. The JVM uses a 512 MiB heap and four active processors in all rounds.

```powershell
# Run from the lab worktree. Substitute the actual worktree paths when needed.
$lab = 'bench/initial-order-lab'
$project = 'voucher-initial-order-ab-reproduction'
$cache = 'voucher-initial-order-ab-reproduction-maven'
foreach ($tree in '../voucher-control','../voucher-recovery') {
    $src = (Resolve-Path $tree).Path.Replace('\', '/')
    docker run --rm --mount "type=bind,source=$src,target=/work" `
        --mount "type=volume,source=$cache,target=/root/.m2" -w /work `
        maven:3.9.9-eclipse-temurin-17 mvn -ntp -B -DskipTests package
}
docker build -t voucher-initial-order-lab-client:20261203 -f "$lab/Dockerfile.client" $lab
docker compose -p $project -f "$lab/compose.yml" up -d --wait mysql redis rabbitmq
& "$lab/run.ps1" -Baseline ../voucher-control -Candidate ../voucher-recovery `
    -Project $project -FirstVoucher 1001 -Output "$lab/reproduction"
python "$lab/summarize.py" "$lab/reproduction"
docker compose -p $project -f "$lab/compose.yml" stop
```

The runner uses A1, B1, B2, A2 order. The client schedules 150 requests/s for 20 seconds and then 1,000 requests/s for 20 seconds. Every hundredth user's request has an immediate duplicate in the schedule. The raw gzip JSON files contain planned sequence, actual dispatch, response with returned order ID where applicable, first SQL observation for each committed user, and broker sampling. Separate JSONL files retain Docker CPU and memory snapshots. `summarize.py` calculates nearest-rank P99 and checks per-user agreement across HTTP, Redis qualification and SQL order ID along with inventory conservation.

The fixed 20-second throughput uses orders first observed by its end. Through-drain throughput divides the final unique orders by the greater of that window or the last commit observation time. SQL is polled every 250 ms, plus query time, so confirmation delay includes observer lag and some final commits may land in the next observation. RabbitMQ management metrics are periodically refreshed by the broker, so sampled peaks and the final sample can miss brief changes. CPU uses Docker's percentage convention where 100% is one fully occupied core. The Docker VM also hosted an unrelated existing application. Maven packaged other experimental artifacts during A1. Active fault probes and the integration suite were held during B1, B2 and A2. These measurements characterize this setup and its configured admission limit.

## Measured results

| Load | Round | Accepted / committed | Accepted HTTP P99 (ms) | 20-second commit TPS | Through-drain commit TPS | Submit-to-SQL observation P99 (approx. ms) |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 150/s | A1 | 2,970 / 2,970 | 2.186 | 146.90 | 147.919 | 288 |
| 150/s | B1 | 2,970 / 2,970 | 1.970 | 147.35 | 147.431 | 289 |
| 150/s | B2 | 2,970 / 2,970 | 2.193 | 147.75 | 146.986 | 292 |
| 150/s | A2 | 2,970 / 2,970 | 2.167 | 148.20 | 146.629 | 295 |
| 1,000/s | A1 | 3,796 / 3,796 | 2.106 | 188.40 | 188.073 | 1,286 |
| 1,000/s | B1 | 3,796 / 3,796 | 2.555 | 189.25 | 187.342 | 1,311 |
| 1,000/s | B2 | 4,140 / 4,140 | 2.217 | 190.20 | 191.220 | 1,882 |
| 1,000/s | A2 | 4,129 / 4,129 | 1.858 | 193.55 | 195.175 | 2,121 |

Candidate P99 stayed below 100 ms at 150/s in both primary rounds. Mean fixed-window throughput changed 0.00% at 150/s and −0.65% at 1,000/s. Through-drain changes were −0.04% and −1.22%, respectively. Every measured round reconciled returned order IDs, unique SQL orders, Redis qualifications and both stock counters. No candidate pending record remained after drain.

Peak B2 and A2 each had a time-localized admission burst. Per-second admission increased from 180 to 523 in B2 at second 17 and to 513 in A2 at second 10. Wall-clock milliseconds encoded in accepted Snowflake order IDs advanced by about 1.96 and 1.90 seconds relative to monotonic client dispatch, then held the new offset. This is consistent with a shared wall-clock adjustment affecting the Redis-time token bucket. The adjustment's origin is unknown. Both raw rounds are included in the means. The A1/B1 peak pair, which showed stable clock offsets, had a +0.45% fixed-window throughput change and a −0.39% through-drain change.

A later B3 used the same warmup and load sequence and shared the Docker VM with a separate fault run. The peak clock offset was stable within 0.2 ms, all 3,797 accepted orders committed, accepted HTTP P99 was 1.708 ms, fixed-window throughput was 188.35 TPS, and observed SQL confirmation P99 was about 1,163 ms. The 150/s window had a clock step and still reconciled all 2,970 accepted orders. B3 is supplemental. The primary means use A1, B1, B2 and A2.

[results/summary.json](results/summary.json) contains the per-round broker, CPU, memory, latency and reconciliation metrics. Broker and resource peaks use observations inside each fixed window. [results/environment.json](results/environment.json) records the source revisions, jar checksums and image digests. The summary command exits nonzero for incomplete rounds, a throughput change outside ±10%, a candidate 150/s accepted P99 at or above 100 ms, or failed order and stock invariants.
