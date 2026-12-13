# Voucher Independent Triage Pointer (2026-12-13) — Open-Loop 3.5k/4k Bottleneck & Fastest Causal Proof Path

**Status: READ_ONLY_ANALYSIS. No container started/stopped/exec'd, no load sent, Fin and original Voucher untouched, frozen scripts and `RESULT-FEED.md` untouched.**

- **Scope & inputs**: Independent read-only audit of frozen `a3f5c490` source + `app.jar` (`347c2082…`) bytecode (`spring-rabbit-3.1.4.jar`, `amqp-client-5.19.0.jar`, `spring-boot-autoconfigure-3.2.5.jar`), raw `qpc.json` / `sidecar.jsonl` / `proc.jsonl` / `channels.json` / `compose.json` across `wb2 4k`, `wb3 3k`, `b100 3k`, and `ladder` (`warmup 2k/5s`, `500`, `1k`, `2k`, `2k retest`, `3.5k`, `4k`), plus `c8b429da` and Neon `#issuecomment-7673163945`.
- **Headline**: Agree with `HOLD` on EE317 while Fin residue and zero-residue gate conflict, **but disagree on two major points** with `c8b429da` / `#issuecomment-7673163945`:
  1. **Existing on-disk evidence already goes far beyond static code + 04:20 warm-up**: raw `3.5k`/`4k` QPC + Snowflake traces, `proc.jsonl`, `app.jar` bytecode, `wb2 4k`, and `compose.json` converge on a **bistable (metastable) collapse** triggered strictly **after** Snowflake ID generation by Spring AMQP's `publisher-confirm-type=correlated` channel-withholding + `channelCacheSize=25` overflow storm, amplified by `compose.json`'s 3 s `rabbitmq-diagnostics -q ping` healthcheck across stacked containers.
  2. **Fastest credible causal proof is NOT continuing to iterate the 92 KB `diag_sampler.py` v8 on crowded EE317**, but a **2-run paired `DIAGNOSTIC_ONLY` experiment (mechanism + single-variable A/B intervention)** on a clean environment (or after owner's single unblock decision) using the byte-identical `app.jar` (`SPRING_RABBITMQ_CACHE_CHANNEL_SIZE=25` vs `512`).

---

## 1. Where the 3.5k/4k runs actually stalled (5-way convergent evidence, beyond `c8b429da`)

### 1.1 Causal order & bimodal signature strictly inside the 3.5k/4k windows (corrects `SECTION_3500_SUPPLEMENT`)

`SECTION_3500_SUPPLEMENT` interpreted `88fac8c5`'s steady-state Snowflake split (`preID_lb = 284 / 482 ms`, `postID_lb = 51.9 / 53.1 ms`) as *weakening* the publish-path hypothesis. Re-running the exact monotonic Snowflake bound (`orderId >> 22`, 0 contradictions across all runs) at **20–50 ms onset resolution** and inspecting the **steady-state `postID_lb` histogram** shows the exact opposite:

1. **Onset causal order (`postID` explodes FIRST, while in-flight `< 200` and `preID` is near zero):**
   - `lad_3500` (`0–140 ms`): `pkInf` climbs `22 → 64 → 80 → 87 → 147 → 198` (`< 200` Tomcat `maxThreads`); `preID_lb` stays `0.4–10.3 ms` while `postID_lb` explodes `4.4 → 9.1 → 17.0 → 41.4 → 79.9 → 137.4 ms` (`p95 = 217.7 ms`). Only after `pkInf` exceeds `200` (`140–160 ms`) does `preID_lb` blow up to `367–579 ms` (`s1–s2`).
   - `lad_4000` (`0–140 ms`): `pkInf` starts at `42` (`0–20 ms`, already `> 25`) → `137 → 187 → 233`; `preID_lb` stays `1.9–9.1 ms` while `postID_lb` jumps `8.8 → 21.6 → 48.9 → 78.0 → 109.7 ms`, then `preID_lb` explodes to `383–625 ms` once Tomcat's 200 threads saturate.
   - The identical sequence (`postID` spikes first while `pkInf < 200`, `preID` follows only after `pkInf > 200`) also occurs in `wb2_4k` (`2.2–2.5 s` and `24.9–25.1 s`) and `lad_2k53m` (`1.9–2.5 s`).
   - **Arithmetic closure**: `200` Tomcat threads × `~52–53 ms` post-ID (+ `~5–6 ms` pre-ID/HTTP) caps throughput at `200 / 0.058 s ≈ 3,448/s` (measured `3,449.4/s` at 3.5k, `3,377.6/s` at 4k), mathematically forcing the remaining `1,085–1,702` in-flight requests to wait `~284–482 ms` in Tomcat's `TaskQueue` *before* ID generation, until client `4 × 512 = 2,048` lanes fill and drop.
2. **Sharp bimodal `postID_lb` in steady state (`s1–29`), uniform across all 4 client workers:**
   - `lad_3500` (`n=100,114`): **46.4%** in `[0, 15) ms`, valley **11.9%** in `[15, 60) ms`, second peak **41.8%** in `[60, 250+) ms` (per-proc `<15ms`: `46.1–46.5%`, `>=60ms`: `41.6–41.9%`).
   - `lad_4000` (`n=98,419`): **45.9%** in `[0, 15) ms`, valley **11.3%** in `[15, 60) ms`, second peak **42.7%** in `[60, 250+) ms` (per-proc `<15ms`: `45.7–46.3%`, `>=60ms`: `42.5–43.0%`).
   - Contrast `wb2_4k` fast seconds (`s6–23`, `n=72,001`): **95.6%** in `[0, 5) ms`, **0.0%** (`0` requests) in `[60, ∞) ms`; during its transient `s2–4` spike (`n=12,006`), the exact same second peak appears (**32.4%** `>= 60 ms`, valley **5.3%** in `[15, 30) ms`).
   - Every request in the `60–250 ms` peak minted its Snowflake ID *before* another request that already completed HTTP 200 `60–250 ms` earlier. Between `IdUtil.getSnowflakeNextId()` (`VoucherOrderServiceImpl:132`) and HTTP return, `rabbitTemplate.convertAndSend(...)` is the **only** I/O or shared contention point (Tomcat `Poller` used `0.084` core; client loop p99 was `4.1–4.5 ms`). The **~46% fast / ~43–54% slow** split closely matches the `56,034 / 103,483 = 54.15%` channel-open rate (`45.85%` cache reuse).

### 1.2 Exact Spring AMQP 3.1.4 / amqp-client 5.19.0 bytecode mechanism (corrects `c8b429da`)

`c8b429da` checked only method-level `ACC_SYNCHRONIZED` and concluded Spring AMQP / `amqp-client` internals have no lock. Opcode inspection of frozen `app.jar` (`347c2082…`) shows:

1. **Internal locks exist on the hot path**: `ChannelManager.createChannel` / `getChannel` / `releaseChannelNumber` use `monitorenter` (`L181`, `L195`, `L100`, `L243`); `SocketFrameHandler.writeFrame` (`L207`) acquires a single connection-wide `ReentrantLock`; `CachingConnectionFactory` uses `channelListLock`, `connectionLock`, and `targetLock`.
2. **Confirm-withholding trap (`CachedChannelInvocationHandler.returnToCache` L1306–1342 + `PublisherCallbackChannelImpl.setAfterAckCallback` L136–148):** With `publisher-confirm-type=correlated`, a channel is **NOT returned to the 25-slot cache after `basicPublish`**. Whenever broker `basic.ack` has not arrived before `channel.close()`, the channel is parked in `channelsAwaitingAcks` for the entire broker confirm RTT ($T_{\text{confirm}}$), **and** `returnToCache` submits `waitForConfirms(5000)` (`lambda$returnToCache$1`) to `getChannelsExecutor()` — an **unbounded `Executors.newCachedThreadPool` (`L1059`, 60 s `keepAliveTime`, `rabbitConnectionFactory<N>`)**.
3. **Phase transition at $\lambda \cdot T_{\text{confirm}} > 25$:** At 3.5k–4k QPS, any confirm RTT $> 6.25\text{–}7.1\text{ ms}$ empties the 25-slot cache. Tomcat threads then synchronously run `channel.open` + `confirm.select` RPCs (`ChannelN.open` L136, `confirmSelect` L1586); when confirms return, `cacheOrClose` (`L1370`) sees `size >= 25` and calls `physicalClose → asyncClose` (`L1416`, `L1439`), submitting a *second* `rabbitConnectionFactory<N>` task for `channel.close` RPC. This clogs the single TCP connection / `SocketFrameHandler` / single Erlang `rabbit_reader`, stretching $T_{\text{confirm}}$ to `~150–185 ms`, inflating open channels to `~540` (`channel_sum = 511 / 563 / 579` — far above 200 Tomcat threads), and trapping the stack in a self-sustaining churn state.
4. **Explains the `+694` non-Tomcat threads in `proc_3500_30s/proc.jsonl`:** `threads` jumps `160 → 1,044` (`+190` Tomcat `exec` + `+694` non-Tomcat threads, adding `+1,307` CPU ticks in `other`), stays flat until `+63.1 s`, begins dropping at `+71.9 s` (`970`), and drops **all at once back to `160` (`exec_n=10`) at `+96.0 s` — exactly 60 s `keepAliveTime` after window/drain end** (matching `Executors.newCachedThreadPool` in `getChannelsExecutor`, already observed as `rabbitConnectionFactory13..2010` in the 04:20 log).

### 1.3 `warmbaseline-v2` 4k proves bistable collapse, not a 3.4k fast-path ceiling

`ve-cap-openloop-warmbaseline-v2-20261213-01` (`step_4000_30s_warmbaseline`) ran the **byte-identical `app.jar` (`347c2082…`), same `channelCacheSize=25`, same `maxThreads=200`** (only consumer `250/500` vs `100/200`) at **`4,000 QPS / 30s`**:
- `written=120,000`, `accepted=120,000` (`0 drops`), `orders_at_inject_end=118,574` (`3,952.5 TPS`), `drain_sec=2.48 s`, `w→ok p50 = 1.13 ms`, and `s6–23, s26–29` `success_p99 = 8–28 ms` (failed formal gate solely on 4 boundary checks at slot 4000 during a transient `s2–4` spike).
- Even after `s2–4` entered the same bimodal churn regime (`pkInf=1,463`, `postID_lb` mean `37.1 ms`), `wb2 4k`'s churn-regime service time (`~35 ms` → `200 / ~0.04 s > 4,000/s`) drained the queue and snapped back to `1.1 ms` at `s06`. Thus `3,378–3,449/s` on `ladder` is the **trapped churn-regime rate**, not `a3f5c490`'s fast-path ceiling.

### 1.4 Unnoticed environmental amplifier on `ladder`: 3 s `rabbitmq-diagnostics` healthcheck across stacked containers + probe overhead

- `compose.json` runs `rabbitmq-diagnostics -q ping` every **`3s`**, spawning an Erlang/Elixir VM that burns **5.4–6.0 cores every ~5 s even at complete idle** (verified in `sidecar_500_10s`..`sidecar_3500_30s` pre-window idle ticks).
- On `ladder`, 8–12 co-resident old `rabbitmq` containers ran this simultaneously (`stop4_pre/stats_before.txt` captured `~17.5` idle cores across 5 RabbitMQ containers in one snapshot; 66 containers / ~20 GiB total), plus `sidecar_sampler.py` (2 concurrent instances during `lad_4000`'s first 22.3 s) scraping `15672`/`15692` every 1 s, plus `proc_probe.sh` burning `1.1–1.8` cores inside `app` in `lad_3500`.
- In `lad_3500`, RabbitMQ container CPU (`mqC`) vs next-second completions/s has **`r = -0.659` (lag +1 s)**. Between healthcheck spikes, even trapped `lad_3500`/`lad_4000` burst to **`4,100–4,404/s`** (`drop=0` at `4k s23`). This periodic broker/VM CPU hit both tips `ladder` over $\lambda \cdot T_{\text{confirm}} > 25$ within `0–40 ms` and holds churn `postID` at `52–53 ms` (below `3.5k`) instead of `~35 ms` (`wb2 4k`), preventing escape.

### 1.5 Residual uncertainty (honest boundary)

Passive evidence cannot substitute for: (a) direct in-window JVM thread stacks confirming Tomcat threads in `ChannelN.open` / `confirmSelect` / `SocketFrameHandler.writeFrame` and the `+694` threads named `rabbitConnectionFactory<N>`, and (b) a controlled single-variable intervention proving that eliminating channel churn collapses the bimodal `60–250 ms` `postID_lb` peak.

---

## 2. Fastest path to credible causal bottleneck proof

### Why the current v8 path is slow and deadlocked

1. **Governance deadlock on EE317**: combining "do not touch Fin" + "global zero-residue including Fin" leaves no compliant load path on EE317.
2. **Scope inflation in `diag_sampler.py` v8 (92 KB)**: bundling formal-gate reconciliation, live Fin `docker exec` probing, and 0.5 s supervision into a `DIAGNOSTIC_ONLY` capture created repeated review loops (and 4+ remaining v8 gaps noted in `c8b429da` §4 / `3cec61b`), while running on a 66-container Docker VM with `0.2–0.4 GiB` RAM margin and ~8 co-resident `rabbitmq-diagnostics` storms.

### Recommended 2-step fastest credible plan (no further v8 rewrites)

1. **Unblock environment (pick ONE — Option 1 strongly preferred):**
   - **Option 1 (Fastest & cleanest)**: Move the isolated `DIAGNOSTIC_ONLY` runs to a **clean machine / clean Docker VM** with no Fin and no stacked old Voucher stacks (clears Fin deadlock, memory cliff, and background `rabbitmq-diagnostics` noise simultaneously).
   - **Option 2 (Stay on EE317)**: Owner either cleans historical Fin residue in a safe window or signs a written `DIAGNOSTIC_ONLY` waiver separating historical Fin residue from zero new residue, stops archived old Voucher stacks (not Fin or original active Voucher), and removes all `docker exec` calls into Fin (host-side read-only check only).
2. **Run ONE paired 2-run `DIAGNOSTIC_ONLY` A/B + mechanism capture (< 5 min runtime, byte-identical `app.jar` `347c2082…`, zero Java code change):**
   - Keep reliability semantics identical (`publisher-confirm-type=correlated`, `publisher-returns=true`, `mandatory=true`, MySQL 双1/RR, `4/100/200`), use `eclipse-temurin:17-jdk` with `-Xlog:gc*` (native GC log, zero `jstat` exec churn) + existing `SPRING_PROFILES_ACTIVE=observability` (`:8082/actuator/prometheus` for Tomcat busy threads / Hikari / JVM), and relax diagnostic `rabbitmq` healthcheck interval from `3s` to `60s`.
   - **Run A (Control: default `channelCacheSize=25`, `4k/15s`):** Grab 3–5 `jcmd 1 Thread.print` dumps during queuing + before/after (or 1 s) `15692/metrics` `rabbitmq_channels_opened_total/closed_total` + `:8082/actuator/prometheus`. Locks the **mechanism** (exact thread stacks + thread names + exact channel-open rate + GC pauses).
   - **Run B (Single-variable intervention: `SPRING_RABBITMQ_CACHE_CHANNEL_SIZE=512`, verified in `spring-boot-autoconfigure-3.2.5.jar`, `4k/15s` or `4k/30s`):**
     - **Confirming criterion**: `channels_opened_total` delta collapses from `~10k–50k+` to `<= 500`, bimodal `postID_lb >= 60 ms` disappears (`< 1%`), `w→ok p50` drops from `~580 ms` to `~1–5 ms`, `drops = 0` (also passes unmodified `openloop_qpc.replay()`). That locks **both causal root cause and the zero-code-change config lever** in one step.
     - **Falsifying criterion**: If Run B still stalls at `~3.4k` with `channels_opened_total ≈ 0`, channel churn is cleanly refuted and Run B's `jcmd` immediately points to the actual blocker (e.g., single AMQP TCP connection, `channelsExecutor` `waitForConfirms` threads, or consumer/DB).

---

- **Standing**: Read-only analysis only; no stack started, no load sent, Fin and original Voucher untouched, `RESULT-FEED.md` untouched. Pushed as an independent pointer on draft PR #2 (`report/p0-s2re-result-feed`) for wake-up.
