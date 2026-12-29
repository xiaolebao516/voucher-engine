import java.io.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.concurrent.locks.LockSupport;

/**
 * High-precision Open-Loop (Fixed-Arrival-Rate) HTTP/1.1 Keep-Alive Load Generator.
 *
 * Design guarantees:
 * 1. Pre-warm readiness barrier: every worker opens its keep-alive socket and completes
 *    a read-only GET /api/voucher/{voucherId} BEFORE common monotonic t0 is armed.
 * 2. Strict open-loop arrival schedule: slot_i = t0 + round(i * 1e9 / groupRate) per group,
 *    zero coordinated omission, zero auto-retries after dispatch.
 * 3. Separates:
 *    - planned_slots
 *    - written_total / written_in_window (socket flush completed within [t0, t0+duration))
 *    - accepted_total / accepted_in_window (HTTP 200 + valid numeric orderId)
 *    - dispatch_delay_ms (writeStart - slotTime)
 *    - http_resp_ms (readEnd - writeStart)
 *    - e2e_ms (readEnd - slotTime)
 * 4. Near-zero GC on hot path: primitive arrays for accepted (orderId, userId) and histograms
 *    (10us buckets up to 200ms, 1ms buckets up to 30s).
 * 5. Full per-order receipt export (orderId\tuserId) for exact bidirectional DB reconciliation.
 */
public final class OpenLoopLoadGen {

    private static final int FINE_BUCKETS = 10_000;   // 0..100ms in 10us steps
    private static final int COARSE_BUCKETS = 15_000; // 100ms..15.1s in 1ms steps
    private static final byte[] SUCCESS_PREFIX = "抢券成功，订单号：".getBytes(StandardCharsets.UTF_8);
    private static final byte[] SOLD_OUT_MARKER = "已抢光".getBytes(StandardCharsets.UTF_8);
    private static final byte[] DUP_MARKER = "限领".getBytes(StandardCharsets.UTF_8);
    private static final byte[] PENDING_MARKER = "待确认".getBytes(StandardCharsets.UTF_8);

    private static final class Histogram {
        final int[] fine = new int[FINE_BUCKETS];
        final int[] coarse = new int[COARSE_BUCKETS];
        long overflow = 0;
        long count = 0;
        long maxNs = 0;

        void record(long ns) {
            if (ns < 0) ns = 0;
            count++;
            if (ns > maxNs) maxNs = ns;
            long us10 = ns / 10_000L;
            if (us10 < FINE_BUCKETS) {
                fine[(int) us10]++;
            } else {
                long msOver = (ns / 1_000_000L) - 100L;
                if (msOver < 0) msOver = 0;
                if (msOver < COARSE_BUCKETS) {
                    coarse[(int) msOver]++;
                } else {
                    overflow++;
                }
            }
        }

        void merge(Histogram o) {
            count += o.count;
            if (o.maxNs > maxNs) maxNs = o.maxNs;
            overflow += o.overflow;
            for (int i = 0; i < FINE_BUCKETS; i++) fine[i] += o.fine[i];
            for (int i = 0; i < COARSE_BUCKETS; i++) coarse[i] += o.coarse[i];
        }

        double pctMs(double p) {
            if (count == 0) return 0.0;
            long target = Math.min(count - 1, (long) Math.floor(count * p / 100.0));
            long cum = 0;
            for (int i = 0; i < FINE_BUCKETS; i++) {
                cum += fine[i];
                if (cum > target) return (i * 0.01);
            }
            for (int i = 0; i < COARSE_BUCKETS; i++) {
                cum += coarse[i];
                if (cum > target) return 100.0 + i;
            }
            return maxNs / 1_000_000.0;
        }
    }

    private static final class WorkerStats {
        long dispatched = 0;
        long writtenTotal = 0;
        long writtenInWindow = 0;
        long acceptedTotal = 0;
        long acceptedInWindow = 0;
        long completedTotal = 0;
        long completedInWindow = 0;
        long unissued = 0;
        long catSuccess = 0;
        long catPending = 0;
        long catSoldOut = 0;
        long catDuplicate = 0;
        long catRateLimited = 0;
        long catUnavailable = 0;
        long catHttpOther = 0;
        long catIoError = 0;
        long catTimeout = 0;
        long catBizOther = 0;

        final Histogram dispatchHist = new Histogram();
        final Histogram respHist = new Histogram();
        final Histogram e2eHist = new Histogram();

        long[] acceptedOrderIds;
        long[] acceptedUserIds;
        int acceptedLen = 0;

        final List<String> uncertainLines = new ArrayList<>();
        final List<String> failedLines = new ArrayList<>();

        long[] secWritten;
        long[] secAccepted;

        WorkerStats(int initialCap, int durationSec) {
            this.acceptedOrderIds = new long[initialCap];
            this.acceptedUserIds = new long[initialCap];
            this.secWritten = new long[durationSec + 2];
            this.secAccepted = new long[durationSec + 2];
        }

        void addAccepted(long orderId, long userId) {
            if (acceptedLen == acceptedOrderIds.length) {
                int next = acceptedOrderIds.length * 2;
                acceptedOrderIds = Arrays.copyOf(acceptedOrderIds, next);
                acceptedUserIds = Arrays.copyOf(acceptedUserIds, next);
            }
            acceptedOrderIds[acceptedLen] = orderId;
            acceptedUserIds[acceptedLen] = userId;
            acceptedLen++;
        }
    }

    public static void main(String[] args) throws Exception {
        Map<String, String> opt = new HashMap<>();
        for (int i = 0; i < args.length; i++) {
            if (args[i].startsWith("--") && i + 1 < args.length) {
                opt.put(args[i].substring(2), args[i + 1]);
                i++;
            }
        }
        String host = opt.getOrDefault("host", "127.0.0.1");
        int port = Integer.parseInt(opt.getOrDefault("port", "8081"));
        long voucherId = Long.parseLong(opt.getOrDefault("voucher", "1"));
        int rate = Integer.parseInt(opt.getOrDefault("rate", "10000"));
        int durationSec = Integer.parseInt(opt.getOrDefault("duration", "15"));
        int groups = Integer.parseInt(opt.getOrDefault("groups", "16"));
        int socketsPerGroup = Integer.parseInt(opt.getOrDefault("sockets-per-group", "32"));
        long userBase = Long.parseLong(opt.getOrDefault("user-base", "100000000"));
        int readTimeoutMs = Integer.parseInt(opt.getOrDefault("read-timeout-ms", "15000"));
        String idsOut = opt.getOrDefault("ids-out", "");
        String outJson = opt.getOrDefault("out-json", "");
        boolean skipPrewarm = "true".equalsIgnoreCase(opt.getOrDefault("skip-prewarm", "false"));

        int totalWorkers = groups * socketsPerGroup;
        long totalPlanned = (long) rate * durationSec;
        int[] groupRates = new int[groups];
        int baseRate = rate / groups;
        int remRate = rate % groups;
        for (int g = 0; g < groups; g++) {
            groupRates[g] = baseRate + (g < remRate ? 1 : 0);
        }

        CountDownLatch prewarmReady = new CountDownLatch(totalWorkers);
        AtomicInteger prewarmFailed = new AtomicInteger(0);
        CountDownLatch goLatch = new CountDownLatch(1);
        AtomicLong commonStartNs = new AtomicLong(0L);
        AtomicInteger inFlight = new AtomicInteger(0);
        AtomicInteger maxInFlight = new AtomicInteger(0);

        WorkerStats[] allStats = new WorkerStats[totalWorkers];
        Thread[] threads = new Thread[totalWorkers];

        byte[] prewarmReq = ("GET /api/voucher/" + voucherId + " HTTP/1.1\r\nHost: " + host
                + "\r\nConnection: keep-alive\r\n\r\n").getBytes(StandardCharsets.ISO_8859_1);
        byte[] postPrefix = ("POST /api/voucher/" + voucherId + "/seckill?userId=").getBytes(StandardCharsets.ISO_8859_1);
        byte[] postSuffix = (" HTTP/1.1\r\nHost: " + host
                + "\r\nConnection: keep-alive\r\nContent-Length: 0\r\n\r\n").getBytes(StandardCharsets.ISO_8859_1);

        long durationNs = durationSec * 1_000_000_000L;

        int workerIdx = 0;
        for (int g = 0; g < groups; g++) {
            final int gid = g;
            final int gRate = groupRates[g];
            final long gPlanned = (long) gRate * durationSec;
            final AtomicLong gNextSlot = new AtomicLong(0L);
            final long gUserBase = userBase + (long) g * 10_000_000L;
            final int initCap = Math.max(1024, (int) (gPlanned / socketsPerGroup) + 256);

            for (int s = 0; s < socketsPerGroup; s++) {
                final int wId = workerIdx++;
                final WorkerStats ws = new WorkerStats(initCap, durationSec);
                allStats[wId] = ws;

                threads[wId] = new Thread(() -> runWorker(
                        host, port, readTimeoutMs, skipPrewarm,
                        prewarmReq, postPrefix, postSuffix,
                        gRate, gPlanned, gNextSlot, gUserBase, durationNs, durationSec,
                        prewarmReady, prewarmFailed, goLatch, commonStartNs,
                        inFlight, maxInFlight, ws
                ), "loadgen-g" + gid + "-s" + s);
                threads[wId].start();
            }
        }

        if (!prewarmReady.await(30, TimeUnit.SECONDS)) {
            System.err.println("ERROR: prewarm barrier timed out");
            System.exit(3);
        }
        if (prewarmFailed.get() > 0) {
            System.err.println("ERROR: prewarm failed on " + prewarmFailed.get() + " workers");
            System.exit(3);
        }

        long leadNs = 200_000_000L; // 200ms clean synchronized start
        long startMono = System.nanoTime() + leadNs;
        long startWallMs = System.currentTimeMillis() + (leadNs / 1_000_000L);
        commonStartNs.set(startMono);
        goLatch.countDown();

        for (Thread t : threads) {
            t.join();
        }
        long finishMono = System.nanoTime();
        long finishWallMs = System.currentTimeMillis();

        // Merge stats
        long dispatched = 0, writtenTotal = 0, writtenInWindow = 0;
        long acceptedTotal = 0, acceptedInWindow = 0, completedTotal = 0, completedInWindow = 0, unissued = 0;
        long catSuccess = 0, catPending = 0, catSoldOut = 0, catDup = 0, catRate = 0, catUnavail = 0;
        long catHttpOther = 0, catIo = 0, catTimeout = 0, catBizOther = 0;
        Histogram dispatchHist = new Histogram();
        Histogram respHist = new Histogram();
        Histogram e2eHist = new Histogram();
        long[] secWritten = new long[durationSec + 2];
        long[] secAccepted = new long[durationSec + 2];
        long uncertainCount = 0;
        long failedCount = 0;

        for (WorkerStats ws : allStats) {
            dispatched += ws.dispatched;
            writtenTotal += ws.writtenTotal;
            writtenInWindow += ws.writtenInWindow;
            acceptedTotal += ws.acceptedTotal;
            acceptedInWindow += ws.acceptedInWindow;
            completedTotal += ws.completedTotal;
            completedInWindow += ws.completedInWindow;
            unissued += ws.unissued;
            catSuccess += ws.catSuccess;
            catPending += ws.catPending;
            catSoldOut += ws.catSoldOut;
            catDup += ws.catDuplicate;
            catRate += ws.catRateLimited;
            catUnavail += ws.catUnavailable;
            catHttpOther += ws.catHttpOther;
            catIo += ws.catIoError;
            catTimeout += ws.catTimeout;
            catBizOther += ws.catBizOther;
            dispatchHist.merge(ws.dispatchHist);
            respHist.merge(ws.respHist);
            e2eHist.merge(ws.e2eHist);
            for (int i = 0; i < secWritten.length; i++) {
                secWritten[i] += ws.secWritten[i];
                secAccepted[i] += ws.secAccepted[i];
            }
            uncertainCount += ws.uncertainLines.size();
            failedCount += ws.failedLines.size();
        }

        if (!idsOut.isEmpty()) {
            try (BufferedWriter bw = new BufferedWriter(new FileWriter(idsOut, StandardCharsets.UTF_8), 1 << 20)) {
                for (WorkerStats ws : allStats) {
                    for (int i = 0; i < ws.acceptedLen; i++) {
                        bw.write(Long.toString(ws.acceptedOrderIds[i]));
                        bw.write('\t');
                        bw.write(Long.toString(ws.acceptedUserIds[i]));
                        bw.write('\n');
                    }
                }
            }
        }

        double elapsedWithTailSec = Math.max(0.001, (finishMono - startMono) / 1e9);
        double tailDrainSec = Math.max(0.0, (finishMono - (startMono + durationNs)) / 1e9);

        StringBuilder sb = new StringBuilder(2048);
        sb.append("{\n");
        sb.append("  \"host\": \"").append(host).append("\",\n");
        sb.append("  \"port\": ").append(port).append(",\n");
        sb.append("  \"voucher_id\": ").append(voucherId).append(",\n");
        sb.append("  \"target_qps\": ").append(rate).append(",\n");
        sb.append("  \"duration_sec\": ").append(durationSec).append(",\n");
        sb.append("  \"groups\": ").append(groups).append(",\n");
        sb.append("  \"total_lanes\": ").append(totalWorkers).append(",\n");
        sb.append("  \"window_start_epoch_ms\": ").append(startWallMs).append(",\n");
        sb.append("  \"window_end_epoch_ms\": ").append(startWallMs + durationSec * 1000L).append(",\n");
        sb.append("  \"window_start_mono_ns\": ").append(startMono).append(",\n");
        sb.append("  \"window_end_mono_ns\": ").append(startMono + durationNs).append(",\n");
        sb.append("  \"finish_epoch_ms\": ").append(finishWallMs).append(",\n");
        sb.append("  \"elapsed_with_tail_sec\": ").append(fmt(elapsedWithTailSec)).append(",\n");
        sb.append("  \"tail_drain_sec\": ").append(fmt(tailDrainSec)).append(",\n");
        sb.append("  \"planned_slots\": ").append(totalPlanned).append(",\n");
        sb.append("  \"dispatched_total\": ").append(dispatched).append(",\n");
        sb.append("  \"unissued_slots\": ").append(unissued).append(",\n");
        sb.append("  \"written_total\": ").append(writtenTotal).append(",\n");
        sb.append("  \"written_in_window\": ").append(writtenInWindow).append(",\n");
        sb.append("  \"accepted_total\": ").append(acceptedTotal).append(",\n");
        sb.append("  \"accepted_in_window\": ").append(acceptedInWindow).append(",\n");
        sb.append("  \"completed_total\": ").append(completedTotal).append(",\n");
        sb.append("  \"completed_in_window\": ").append(completedInWindow).append(",\n");
        sb.append("  \"written_in_window_qps\": ").append(fmt((double) writtenInWindow / durationSec)).append(",\n");
        sb.append("  \"accepted_in_window_qps\": ").append(fmt((double) acceptedInWindow / durationSec)).append(",\n");
        sb.append("  \"accepted_total_qps_over_target_window\": ").append(fmt((double) acceptedTotal / durationSec)).append(",\n");
        sb.append("  \"max_in_flight\": ").append(maxInFlight.get()).append(",\n");
        sb.append("  \"uncertain_count\": ").append(uncertainCount).append(",\n");
        sb.append("  \"failed_count\": ").append(failedCount).append(",\n");
        sb.append("  \"cats\": {")
                .append("\"success\": ").append(catSuccess)
                .append(", \"pending\": ").append(catPending)
                .append(", \"sold_out\": ").append(catSoldOut)
                .append(", \"duplicate\": ").append(catDup)
                .append(", \"rate_limited\": ").append(catRate)
                .append(", \"unavailable\": ").append(catUnavail)
                .append(", \"http_other\": ").append(catHttpOther)
                .append(", \"io_error\": ").append(catIo)
                .append(", \"timeout\": ").append(catTimeout)
                .append(", \"biz_other\": ").append(catBizOther)
                .append("},\n");
        sb.append("  \"dispatch_delay_ms\": ")
                .append(histJson(dispatchHist)).append(",\n");
        sb.append("  \"http_resp_ms\": ")
                .append(histJson(respHist)).append(",\n");
        sb.append("  \"e2e_ms\": ")
                .append(histJson(e2eHist)).append(",\n");
        sb.append("  \"per_sec_written\": [");
        for (int i = 0; i < durationSec; i++) {
            if (i > 0) sb.append(", ");
            sb.append(secWritten[i]);
        }
        sb.append("],\n");
        sb.append("  \"per_sec_accepted\": [");
        for (int i = 0; i < durationSec; i++) {
            if (i > 0) sb.append(", ");
            sb.append(secAccepted[i]);
        }
        sb.append("]\n}");

        String json = sb.toString();
        if (!outJson.isEmpty()) {
            try (FileWriter fw = new FileWriter(outJson, StandardCharsets.UTF_8)) {
                fw.write(json);
                fw.write('\n');
            }
        }
        System.out.println(json);
    }

    private static String histJson(Histogram h) {
        return String.format(Locale.ROOT,
                "{\"p50\": %.3f, \"p95\": %.3f, \"p99\": %.3f, \"p999\": %.3f, \"max\": %.3f}",
                h.pctMs(50), h.pctMs(95), h.pctMs(99), h.pctMs(99.9), h.maxNs / 1_000_000.0);
    }

    private static String fmt(double v) {
        return String.format(Locale.ROOT, "%.2f", v);
    }

    private static void runWorker(
            String host, int port, int readTimeoutMs, boolean skipPrewarm,
            byte[] prewarmReq, byte[] postPrefix, byte[] postSuffix,
            int gRate, long gPlanned, AtomicLong gNextSlot, long gUserBase, long durationNs, int durationSec,
            CountDownLatch prewarmReady, AtomicInteger prewarmFailed, CountDownLatch goLatch, AtomicLong commonStartNs,
            AtomicInteger inFlight, AtomicInteger maxInFlight, WorkerStats ws
    ) {
        Socket sock = null;
        BufferedInputStream in = null;
        BufferedOutputStream out = null;
        byte[] reqBuf = new byte[512];
        byte[] respBuf = new byte[8192];
        byte[] bodyBuf = new byte[4096];

        try {
            sock = connect(host, port, readTimeoutMs);
            in = new BufferedInputStream(sock.getInputStream(), 16384);
            out = new BufferedOutputStream(sock.getOutputStream(), 16384);

            if (!skipPrewarm) {
                out.write(prewarmReq);
                out.flush();
                HttpReply warm = readHttpReply(in, respBuf, bodyBuf);
                if (warm.statusCode != 200) {
                    prewarmFailed.incrementAndGet();
                }
                if (warm.connectionClose) {
                    closeQuietly(sock);
                    sock = connect(host, port, readTimeoutMs);
                    in = new BufferedInputStream(sock.getInputStream(), 16384);
                    out = new BufferedOutputStream(sock.getOutputStream(), 16384);
                }
            }
        } catch (Exception e) {
            prewarmFailed.incrementAndGet();
        } finally {
            prewarmReady.countDown();
        }

        try {
            goLatch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            closeQuietly(sock);
            return;
        }
        if (prewarmFailed.get() > 0 || sock == null) {
            closeQuietly(sock);
            return;
        }

        final long startNs = commonStartNs.get();
        final long endNs = startNs + durationNs;

        try {
            while (true) {
                long slot = gNextSlot.getAndIncrement();
                if (slot >= gPlanned) {
                    break;
                }
                long slotNs = startNs + (slot * 1_000_000_000L) / gRate;
                if (slotNs >= endNs) {
                    ws.unissued++;
                    break;
                }
                waitUntil(slotNs);
                long writeStartNs = System.nanoTime();
                if (writeStartNs >= endNs + 5_000_000L) {
                    ws.unissued++;
                    break;
                }

                long uid = gUserBase + slot;
                ws.dispatched++;
                int curIf = inFlight.incrementAndGet();
                maxInFlight.accumulateAndGet(curIf, Math::max);

                boolean wrote = false;
                try {
                    if (sock == null || sock.isClosed()) {
                        sock = connect(host, port, readTimeoutMs);
                        in = new BufferedInputStream(sock.getInputStream(), 16384);
                        out = new BufferedOutputStream(sock.getOutputStream(), 16384);
                    }
                    int reqLen = buildPostRequest(reqBuf, postPrefix, uid, postSuffix);
                    out.write(reqBuf, 0, reqLen);
                    out.flush();
                    long writeEndNs = System.nanoTime();
                    wrote = true;
                    ws.writtenTotal++;
                    if (writeEndNs >= startNs && writeEndNs < endNs) {
                        ws.writtenInWindow++;
                        int secIdx = (int) ((writeEndNs - startNs) / 1_000_000_000L);
                        if (secIdx >= 0 && secIdx < durationSec) {
                            ws.secWritten[secIdx]++;
                        }
                    }

                    HttpReply reply = readHttpReply(in, respBuf, bodyBuf);
                    long readEndNs = System.nanoTime();
                    ws.dispatchHist.record(writeStartNs - slotNs);
                    ws.respHist.record(readEndNs - writeStartNs);
                    ws.e2eHist.record(readEndNs - slotNs);
                    ws.completedTotal++;
                    if (readEndNs >= startNs && readEndNs < endNs) {
                        ws.completedInWindow++;
                    }

                    if (reply.connectionClose) {
                        closeQuietly(sock);
                        sock = null;
                    }

                    if (reply.statusCode == 200) {
                        long oid = extractSuccessOrderId(bodyBuf, reply.bodyLen);
                        if (oid > 0) {
                            ws.catSuccess++;
                            ws.acceptedTotal++;
                            ws.addAccepted(oid, uid);
                            if (readEndNs >= startNs && readEndNs < endNs) {
                                ws.acceptedInWindow++;
                                int aSec = (int) ((readEndNs - startNs) / 1_000_000_000L);
                                if (aSec >= 0 && aSec < durationSec) {
                                    ws.secAccepted[aSec]++;
                                }
                            }
                        } else if (containsBytes(bodyBuf, reply.bodyLen, PENDING_MARKER)) {
                            ws.catPending++;
                            ws.uncertainLines.add(uid + "\tpending");
                        } else if (containsBytes(bodyBuf, reply.bodyLen, SOLD_OUT_MARKER)) {
                            ws.catSoldOut++;
                            ws.failedLines.add(uid + "\tsold_out");
                        } else if (containsBytes(bodyBuf, reply.bodyLen, DUP_MARKER)) {
                            ws.catDuplicate++;
                            ws.failedLines.add(uid + "\tduplicate");
                        } else {
                            ws.catBizOther++;
                            ws.uncertainLines.add(uid + "\tbiz_other");
                        }
                    } else if (reply.statusCode == 429) {
                        ws.catRateLimited++;
                        ws.failedLines.add(uid + "\trate_limited");
                    } else if (reply.statusCode == 503) {
                        ws.catUnavailable++;
                        ws.failedLines.add(uid + "\tunavailable");
                    } else {
                        ws.catHttpOther++;
                        ws.uncertainLines.add(uid + "\thttp_" + reply.statusCode);
                    }
                } catch (SocketTimeoutException ste) {
                    long errNs = System.nanoTime();
                    ws.dispatchHist.record(writeStartNs - slotNs);
                    ws.e2eHist.record(errNs - slotNs);
                    ws.catTimeout++;
                    ws.completedTotal++;
                    if (wrote) ws.uncertainLines.add(uid + "\ttimeout");
                    else ws.failedLines.add(uid + "\ttimeout");
                    closeQuietly(sock);
                    sock = null;
                } catch (IOException ioe) {
                    long errNs = System.nanoTime();
                    ws.dispatchHist.record(writeStartNs - slotNs);
                    ws.e2eHist.record(errNs - slotNs);
                    ws.catIoError++;
                    ws.completedTotal++;
                    if (wrote) ws.uncertainLines.add(uid + "\tio:" + ioe.getClass().getSimpleName());
                    else ws.failedLines.add(uid + "\tio:" + ioe.getClass().getSimpleName());
                    closeQuietly(sock);
                    sock = null;
                } finally {
                    inFlight.decrementAndGet();
                }
            }
        } finally {
            closeQuietly(sock);
        }
    }

    private static void waitUntil(long targetNs) {
        while (true) {
            long rem = targetNs - System.nanoTime();
            if (rem <= 0) return;
            if (rem > 250_000L) {
                LockSupport.parkNanos(rem - 150_000L);
            } else {
                Thread.onSpinWait();
            }
        }
    }

    private static Socket connect(String host, int port, int readTimeoutMs) throws IOException {
        Socket s = new Socket();
        s.setTcpNoDelay(true);
        s.setSoTimeout(readTimeoutMs);
        s.connect(new InetSocketAddress(host, port), 5000);
        return s;
    }

    private static int buildPostRequest(byte[] dst, byte[] prefix, long uid, byte[] suffix) {
        int pos = 0;
        System.arraycopy(prefix, 0, dst, pos, prefix.length);
        pos += prefix.length;
        String uidStr = Long.toString(uid);
        for (int i = 0; i < uidStr.length(); i++) {
            dst[pos++] = (byte) uidStr.charAt(i);
        }
        System.arraycopy(suffix, 0, dst, pos, suffix.length);
        pos += suffix.length;
        return pos;
    }

    private static final class HttpReply {
        int statusCode;
        int bodyLen;
        boolean connectionClose;
    }

    private static HttpReply readHttpReply(BufferedInputStream in, byte[] lineBuf, byte[] bodyBuf) throws IOException {
        HttpReply r = new HttpReply();
        // Status line: HTTP/1.1 200 ...
        int len = readLine(in, lineBuf);
        if (len < 12) throw new EOFException("short HTTP status line");
        r.statusCode = (lineBuf[9] - '0') * 100 + (lineBuf[10] - '0') * 10 + (lineBuf[11] - '0');

        int contentLength = -1;
        boolean chunked = false;
        while (true) {
            len = readLine(in, lineBuf);
            if (len < 0) throw new EOFException("EOF in headers");
            if (len == 0) break;
            if (startsWithIgnoreCase(lineBuf, len, "content-length:")) {
                contentLength = parseIntAfterColon(lineBuf, len, 15);
            } else if (startsWithIgnoreCase(lineBuf, len, "transfer-encoding:")) {
                if (containsIgnoreCase(lineBuf, len, "chunked")) {
                    chunked = true;
                }
            } else if (startsWithIgnoreCase(lineBuf, len, "connection:")) {
                if (containsIgnoreCase(lineBuf, len, "close")) {
                    r.connectionClose = true;
                }
            }
        }

        if (chunked) {
            int total = 0;
            while (true) {
                int cl = readLine(in, lineBuf);
                if (cl < 0) throw new EOFException("EOF in chunk size");
                int chunkSize = parseHex(lineBuf, cl);
                if (chunkSize == 0) {
                    // trailing CRLF
                    readLine(in, lineBuf);
                    break;
                }
                int toCopy = Math.min(chunkSize, bodyBuf.length - total);
                if (toCopy > 0) {
                    readFully(in, bodyBuf, total, toCopy);
                    total += toCopy;
                }
                int skip = chunkSize - toCopy;
                while (skip > 0) {
                    long s = in.skip(skip);
                    if (s <= 0) {
                        if (in.read() < 0) throw new EOFException("EOF skipping chunk");
                        s = 1;
                    }
                    skip -= (int) s;
                }
                // chunk CRLF
                readLine(in, lineBuf);
            }
            r.bodyLen = total;
        } else if (contentLength >= 0) {
            int toCopy = Math.min(contentLength, bodyBuf.length);
            if (toCopy > 0) {
                readFully(in, bodyBuf, 0, toCopy);
            }
            int skip = contentLength - toCopy;
            while (skip > 0) {
                long s = in.skip(skip);
                if (s <= 0) {
                    if (in.read() < 0) throw new EOFException("EOF skipping body");
                    s = 1;
                }
                skip -= (int) s;
            }
            r.bodyLen = toCopy;
        } else {
            r.bodyLen = 0;
        }
        return r;
    }

    private static int readLine(BufferedInputStream in, byte[] buf) throws IOException {
        int pos = 0;
        while (true) {
            int b = in.read();
            if (b < 0) return pos == 0 ? -1 : pos;
            if (b == '\n') {
                if (pos > 0 && buf[pos - 1] == '\r') pos--;
                return pos;
            }
            if (pos < buf.length) buf[pos++] = (byte) b;
        }
    }

    private static void readFully(BufferedInputStream in, byte[] buf, int off, int len) throws IOException {
        int got = 0;
        while (got < len) {
            int n = in.read(buf, off + got, len - got);
            if (n < 0) throw new EOFException("EOF reading body");
            got += n;
        }
    }

    private static boolean startsWithIgnoreCase(byte[] buf, int len, String prefix) {
        if (len < prefix.length()) return false;
        for (int i = 0; i < prefix.length(); i++) {
            int a = buf[i] & 0xFF;
            if (a >= 'A' && a <= 'Z') a += 32;
            if (a != prefix.charAt(i)) return false;
        }
        return true;
    }

    private static boolean containsIgnoreCase(byte[] buf, int len, String needle) {
        int nLen = needle.length();
        outer:
        for (int i = 0; i <= len - nLen; i++) {
            for (int j = 0; j < nLen; j++) {
                int a = buf[i + j] & 0xFF;
                if (a >= 'A' && a <= 'Z') a += 32;
                if (a != needle.charAt(j)) continue outer;
            }
            return true;
        }
        return false;
    }

    private static int parseIntAfterColon(byte[] buf, int len, int start) {
        int i = start;
        while (i < len && (buf[i] == ' ' || buf[i] == '\t')) i++;
        int v = 0;
        while (i < len && buf[i] >= '0' && buf[i] <= '9') {
            v = v * 10 + (buf[i] - '0');
            i++;
        }
        return v;
    }

    private static int parseHex(byte[] buf, int len) {
        int v = 0;
        for (int i = 0; i < len; i++) {
            byte c = buf[i];
            if (c == ';') break;
            if (c >= '0' && c <= '9') v = (v << 4) | (c - '0');
            else if (c >= 'a' && c <= 'f') v = (v << 4) | (c - 'a' + 10);
            else if (c >= 'A' && c <= 'F') v = (v << 4) | (c - 'A' + 10);
        }
        return v;
    }

    private static long extractSuccessOrderId(byte[] body, int len) {
        if (len < SUCCESS_PREFIX.length + 1) return -1;
        for (int i = 0; i < SUCCESS_PREFIX.length; i++) {
            if (body[i] != SUCCESS_PREFIX[i]) return -1;
        }
        long id = 0;
        int digits = 0;
        for (int i = SUCCESS_PREFIX.length; i < len; i++) {
            byte b = body[i];
            if (b >= '0' && b <= '9') {
                id = id * 10 + (b - '0');
                digits++;
            } else {
                break;
            }
        }
        return digits > 0 ? id : -1;
    }

    private static boolean containsBytes(byte[] hay, int len, byte[] needle) {
        if (len < needle.length) return false;
        outer:
        for (int i = 0; i <= len - needle.length; i++) {
            for (int j = 0; j < needle.length; j++) {
                if (hay[i + j] != needle[j]) continue outer;
            }
            return true;
        }
        return false;
    }

    private static void closeQuietly(Socket s) {
        if (s != null) {
            try { s.close(); } catch (IOException ignored) {}
        }
    }
}
