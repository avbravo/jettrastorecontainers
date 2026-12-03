package io.jettra.store.cluster;

import java.util.Arrays;
import java.util.Locale;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Métricas detalladas de replicación por cada nodo SECONDARY.
 * Expone lag (secuencia y tiempo), throughput (ops/s y MB/s), latencia de ACK (media y p95),
 * compresión, reintentos, caídas de conexión, eventos de backpressure y estado del circuit breaker.
 */
public final class PeerReplicationMetrics {

    public enum SyncStatus {
        SYNCED,
        SYNCING,
        LAGGING,
        CIRCUIT_OPEN,
        OFFLINE
    }

    private static final int LATENCY_WINDOW = 128;

    private final String peerId;
    private final String peerAddress;
    private final long createdAtMs = System.currentTimeMillis();

    private final AtomicLong ackSeq = new AtomicLong(0L);
    private final AtomicLong lastAckTimestampMs = new AtomicLong(0L);
    private final AtomicLong totalOpsReplicated = new AtomicLong(0L);
    private final AtomicLong totalBytesSent = new AtomicLong(0L);
    private final AtomicLong totalRawBytes = new AtomicLong(0L);
    private final AtomicLong totalBatchesSent = new AtomicLong(0L);
    private final AtomicLong compressedBatches = new AtomicLong(0L);
    private final AtomicLong retries = new AtomicLong(0L);
    private final AtomicLong connectionDrops = new AtomicLong(0L);
    private final AtomicLong corruptFramesRejected = new AtomicLong(0L);
    private final AtomicLong staleWritesRejected = new AtomicLong(0L);
    private final AtomicLong backpressureWaits = new AtomicLong(0L);
    private final AtomicLong snapshotFallbacks = new AtomicLong(0L);
    private final AtomicLong incrementalCatchUps = new AtomicLong(0L);
    private final AtomicReference<SyncStatus> syncStatus = new AtomicReference<>(SyncStatus.SYNCING);
    private final AtomicReference<String> circuitState = new AtomicReference<>("CLOSED");

    private final long[] ackLatencyMicros = new long[LATENCY_WINDOW];
    private final AtomicInteger latencyCursor = new AtomicInteger(0);
    private final AtomicLong latencySamples = new AtomicLong(0L);
    private final AtomicLong totalAckLatencyMicros = new AtomicLong(0L);

    public PeerReplicationMetrics(String peerId, String peerAddress) {
        this.peerId = peerId != null ? peerId : "unknown";
        this.peerAddress = peerAddress != null ? peerAddress : "";
    }

    public void recordBatchAck(long highestSeq, int opsCount, int rawBytes, int wireBytes, boolean compressed, long latencyNanos) {
        ackSeq.accumulateAndGet(highestSeq, Math::max);
        lastAckTimestampMs.set(System.currentTimeMillis());
        totalOpsReplicated.addAndGet(Math.max(1, opsCount));
        totalRawBytes.addAndGet(Math.max(0, rawBytes));
        totalBytesSent.addAndGet(Math.max(0, wireBytes));
        totalBatchesSent.incrementAndGet();
        if (compressed) {
            compressedBatches.incrementAndGet();
        }
        long micros = Math.max(0L, latencyNanos / 1_000L);
        int idx = Math.floorMod(latencyCursor.getAndIncrement(), LATENCY_WINDOW);
        ackLatencyMicros[idx] = micros;
        latencySamples.incrementAndGet();
        totalAckLatencyMicros.addAndGet(micros);
    }

    public void recordRetry() { retries.incrementAndGet(); }
    public void recordConnectionDrop() { connectionDrops.incrementAndGet(); }
    public void recordCorruptFrameRejected() { corruptFramesRejected.incrementAndGet(); }
    public void recordStaleWriteRejected() { staleWritesRejected.incrementAndGet(); }
    public void recordBackpressureWait() { backpressureWaits.incrementAndGet(); }
    public void recordSnapshotFallback() { snapshotFallbacks.incrementAndGet(); }
    public void recordIncrementalCatchUp() { incrementalCatchUps.incrementAndGet(); }

    public void setSyncStatus(SyncStatus status) {
        if (status != null) {
            syncStatus.set(status);
        }
    }

    public void setCircuitState(String state) {
        if (state != null) {
            circuitState.set(state);
        }
    }

    public String getPeerId() { return peerId; }
    public String getPeerAddress() { return peerAddress; }
    public long getAckSeq() { return ackSeq.get(); }
    public long getLastAckTimestampMs() { return lastAckTimestampMs.get(); }
    public long getTotalOpsReplicated() { return totalOpsReplicated.get(); }
    public long getTotalBytesSent() { return totalBytesSent.get(); }
    public long getTotalRawBytes() { return totalRawBytes.get(); }
    public long getTotalBatchesSent() { return totalBatchesSent.get(); }
    public long getCompressedBatches() { return compressedBatches.get(); }
    public long getRetries() { return retries.get(); }
    public long getConnectionDrops() { return connectionDrops.get(); }
    public long getCorruptFramesRejected() { return corruptFramesRejected.get(); }
    public long getStaleWritesRejected() { return staleWritesRejected.get(); }
    public long getBackpressureWaits() { return backpressureWaits.get(); }
    public long getSnapshotFallbacks() { return snapshotFallbacks.get(); }
    public long getIncrementalCatchUps() { return incrementalCatchUps.get(); }
    public SyncStatus getSyncStatus() { return syncStatus.get(); }
    public String getCircuitState() { return circuitState.get(); }

    public long computeLagOps(long primarySeq) {
        return Math.max(0L, primarySeq - ackSeq.get());
    }

    public long computeLagMs() {
        long lastAck = lastAckTimestampMs.get();
        if (lastAck <= 0L) return 0L;
        return Math.max(0L, System.currentTimeMillis() - lastAck);
    }

    public double getOpsPerSecond() {
        double elapsedSec = Math.max(0.001, (System.currentTimeMillis() - createdAtMs) / 1000.0);
        return totalOpsReplicated.get() / elapsedSec;
    }

    public double getMegabytesPerSecond() {
        double elapsedSec = Math.max(0.001, (System.currentTimeMillis() - createdAtMs) / 1000.0);
        return (totalBytesSent.get() / (1024.0 * 1024.0)) / elapsedSec;
    }

    public double getAvgAckLatencyMs() {
        long samples = latencySamples.get();
        if (samples == 0) return 0.0;
        return (totalAckLatencyMicros.get() / (double) samples) / 1000.0;
    }

    public double getP95AckLatencyMs() {
        int count = (int) Math.min(LATENCY_WINDOW, latencySamples.get());
        if (count == 0) return 0.0;
        long[] copy = new long[count];
        System.arraycopy(ackLatencyMicros, 0, copy, 0, count);
        Arrays.sort(copy);
        int idx = Math.min(count - 1, (int) Math.ceil(count * 0.95) - 1);
        return copy[Math.max(0, idx)] / 1000.0;
    }

    public double getCompressionRatio() {
        long raw = totalRawBytes.get();
        if (raw <= 0) return 1.0;
        return totalBytesSent.get() / (double) raw;
    }

    public String toJson(long primarySeq) {
        return String.format(Locale.US,
            "{\"peerId\":\"%s\",\"address\":\"%s\",\"syncState\":\"%s\",\"circuitState\":\"%s\","
                + "\"ackSeq\":%d,\"primarySeq\":%d,\"lagOps\":%d,\"lagMs\":%d,"
                + "\"opsPerSec\":%.2f,\"mbPerSec\":%.4f,\"avgAckLatencyMs\":%.3f,\"p95AckLatencyMs\":%.3f,"
                + "\"totalOps\":%d,\"totalBatches\":%d,\"compressedBatches\":%d,\"compressionRatio\":%.3f,"
                + "\"totalBytesSent\":%d,\"retries\":%d,\"connectionDrops\":%d,"
                + "\"corruptFramesRejected\":%d,\"staleWritesRejected\":%d,\"backpressureWaits\":%d,"
                + "\"incrementalCatchUps\":%d,\"snapshotFallbacks\":%d}",
            escape(peerId),
            escape(peerAddress),
            syncStatus.get().name(),
            escape(circuitState.get()),
            ackSeq.get(),
            primarySeq,
            computeLagOps(primarySeq),
            computeLagMs(),
            getOpsPerSecond(),
            getMegabytesPerSecond(),
            getAvgAckLatencyMs(),
            getP95AckLatencyMs(),
            totalOpsReplicated.get(),
            totalBatchesSent.get(),
            compressedBatches.get(),
            getCompressionRatio(),
            totalBytesSent.get(),
            retries.get(),
            connectionDrops.get(),
            corruptFramesRejected.get(),
            staleWritesRejected.get(),
            backpressureWaits.get(),
            incrementalCatchUps.get(),
            snapshotFallbacks.get()
        );
    }

    private static String escape(String s) {
        if (s == null) return "";
        return s.replace("\\", "\\\\").replace("\"", "\\\"");
    }
}
