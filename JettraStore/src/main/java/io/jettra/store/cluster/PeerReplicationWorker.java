package io.jettra.store.cluster;

import io.jettra.store.core.JettraStoreConfig;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.IOException;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

/**
 * Worker dedicado por nodo SECONDARY gestionado con Java 25 Virtual Threads (RF-66).
 * Implementa:
 * <ul>
 *   <li>Agrupación en lotes (micro-batching por tamaño, bytes y ventana de flush).</li>
 *   <li>Pipelining de múltiples lotes en vuelo sobre conexión TCP/TLS persistente.</li>
 *   <li>Backpressure con cola acotada para proteger la memoria del PRIMARY.</li>
 *   <li>Reintentos con backoff exponencial + jitter y circuit breaker para aislar nodos caídos.</li>
 *   <li>Resincronización incremental desde {@link ReplicationLog} o fallback a snapshot.</li>
 * </ul>
 */
public final class PeerReplicationWorker implements AutoCloseable {

    private record QueuedItem(JettraRaftFrame frame, CompletableFuture<Boolean> future) {}
    private record InFlightBatch(
        List<QueuedItem> items,
        long highestSeq,
        int rawBytes,
        int wireBytes,
        boolean compressed,
        long sentAtNanos
    ) {}

    private final String localNodeId;
    private final ClusterNode peer;
    private final JettraStoreConfig config;
    private final ReplicationLog replicationLog;
    private final PeerReplicationMetrics metrics;
    private final Consumer<ClusterNode> snapshotFallbackHandler;

    private final int batchMaxSize;
    private final int batchMaxBytes;
    private final long batchFlushMs;
    private final int maxInflightBatches;
    private final boolean compressionEnabled;
    private final int compressionThresholdBytes;
    private final byte[] authSecret;
    private final long backoffInitialMs;
    private final long backoffMaxMs;
    private final int circuitFailureThreshold;
    private final long circuitOpenMs;

    private final ArrayBlockingQueue<QueuedItem> queue;
    private final AtomicBoolean running = new AtomicBoolean(false);
    private volatile Thread workerThread;

    // Estado de conexión persistente y circuit breaker (accedido desde el Virtual Thread del worker)
    private Socket persistentSocket;
    private BufferedOutputStream bos;
    private BufferedInputStream bis;
    private int consecutiveFailures = 0;
    private volatile long circuitOpenUntilMs = 0L;
    private volatile long lastDeliveredSeq = 0L;

    public PeerReplicationWorker(
            String localNodeId,
            ClusterNode peer,
            JettraStoreConfig config,
            ReplicationLog replicationLog,
            PeerReplicationMetrics metrics,
            Consumer<ClusterNode> snapshotFallbackHandler) {
        this.localNodeId = localNodeId;
        this.peer = peer;
        this.config = config;
        this.replicationLog = replicationLog;
        this.metrics = metrics;
        this.snapshotFallbackHandler = snapshotFallbackHandler;

        this.batchMaxSize = config != null ? config.getReplicationBatchMaxSize() : 64;
        this.batchMaxBytes = config != null ? config.getReplicationBatchMaxBytes() : 524_288;
        this.batchFlushMs = config != null ? config.getReplicationBatchFlushMs() : 10L;
        this.maxInflightBatches = config != null ? config.getReplicationMaxInflightBatches() : 8;
        int queueCap = config != null ? config.getReplicationQueueCapacity() : 4096;
        this.compressionEnabled = config == null || config.isReplicationCompressionEnabled();
        this.compressionThresholdBytes = config != null ? config.getReplicationCompressionThresholdBytes() : 4096;
        this.authSecret = ReplicationChannelSecurity.resolveAuthSecretBytes(config);
        this.backoffInitialMs = config != null ? config.getReplicationBackoffInitialMs() : 50L;
        this.backoffMaxMs = config != null ? config.getReplicationBackoffMaxMs() : 5000L;
        this.circuitFailureThreshold = config != null ? config.getReplicationCircuitFailureThreshold() : 5;
        this.circuitOpenMs = config != null ? config.getReplicationCircuitOpenMs() : 3000L;

        this.queue = new ArrayBlockingQueue<>(queueCap);
    }

    public void start() {
        if (running.compareAndSet(false, true)) {
            this.workerThread = Thread.ofVirtual()
                .name("jettra-repl-worker-" + peer.getId())
                .start(this::runLoop);
        }
    }

    /**
     * Encola una trama secuenciada aplicando backpressure acotado si el SECONDARY está lento.
     * Nunca bloquea indefinidamente ni permite crecimiento ilimitado en memoria del PRIMARY.
     */
    public CompletableFuture<Boolean> enqueue(JettraRaftFrame frame, long backpressureTimeoutMs) {
        CompletableFuture<Boolean> future = new CompletableFuture<>();
        if (!running.get()) {
            future.complete(false);
            return future;
        }
        long now = System.currentTimeMillis();
        if (now < circuitOpenUntilMs) {
            metrics.setCircuitState("OPEN");
            metrics.setSyncStatus(PeerReplicationMetrics.SyncStatus.CIRCUIT_OPEN);
            future.complete(false);
            return future;
        }
        QueuedItem item = new QueuedItem(frame, future);
        if (queue.offer(item)) {
            return future;
        }
        // Cola llena -> aplicar backpressure acotado
        metrics.recordBackpressureWait();
        metrics.setSyncStatus(PeerReplicationMetrics.SyncStatus.LAGGING);
        try {
            boolean accepted = queue.offer(item, Math.max(1L, backpressureTimeoutMs), TimeUnit.MILLISECONDS);
            if (!accepted) {
                future.complete(false);
            }
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            future.complete(false);
        }
        return future;
    }

    public int getPendingQueueSize() {
        return queue.size();
    }

    public boolean isCircuitOpen() {
        return System.currentTimeMillis() < circuitOpenUntilMs;
    }

    public PeerReplicationMetrics getMetrics() {
        return metrics;
    }

    public ClusterNode getPeer() {
        return peer;
    }

    private void runLoop() {
        while (running.get()) {
            try {
                // Esperar el primer elemento de la cola
                QueuedItem first = queue.poll(Math.max(10L, batchFlushMs * 5), TimeUnit.MILLISECONDS);
                if (first == null) {
                    continue;
                }

                // Verificar circuit breaker
                long now = System.currentTimeMillis();
                if (now < circuitOpenUntilMs) {
                    first.future().complete(false);
                    drainAndFailRemaining();
                    continue;
                }
                if (consecutiveFailures >= circuitFailureThreshold) {
                    metrics.setCircuitState("HALF_OPEN");
                }

                // Construir ventana de lotes para pipelining (hasta maxInflightBatches)
                List<List<QueuedItem>> pipelineBatches = collectPipelineBatches(first);
                sendPipelinedBatches(pipelineBatches);
            } catch (InterruptedException ie) {
                if (!running.get()) break;
                Thread.currentThread().interrupt();
            } catch (Exception ex) {
                handleTransportFailure(ex);
            }
        }
        closeSocketQuietly();
        drainAndFailRemaining();
    }

    private List<List<QueuedItem>> collectPipelineBatches(QueuedItem first) throws InterruptedException {
        List<List<QueuedItem>> batches = new ArrayList<>(Math.min(maxInflightBatches, 8));
        List<QueuedItem> current = collectSingleBatch(first);
        batches.add(current);

        // Si siguen habiendo elementos listos en la cola, formar lotes adicionales en pipeline
        while (batches.size() < maxInflightBatches && !queue.isEmpty()) {
            QueuedItem nextHead = queue.poll();
            if (nextHead == null) break;
            batches.add(collectSingleBatch(nextHead));
        }
        return batches;
    }

    private List<QueuedItem> collectSingleBatch(QueuedItem first) throws InterruptedException {
        List<QueuedItem> batch = new ArrayList<>(Math.min(batchMaxSize, 64));
        batch.add(first);
        int bytes = estimateFrameBytes(first.frame());
        long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(batchFlushMs);

        while (batch.size() < batchMaxSize && bytes < batchMaxBytes) {
            QueuedItem next = queue.poll();
            if (next == null) {
                long remainingNanos = deadlineNanos - System.nanoTime();
                if (remainingNanos <= 0L) {
                    break;
                }
                next = queue.poll(Math.min(remainingNanos, TimeUnit.MILLISECONDS.toNanos(2)), TimeUnit.NANOSECONDS);
                if (next == null) {
                    break;
                }
            }
            batch.add(next);
            bytes += estimateFrameBytes(next.frame());
        }
        return batch;
    }

    private void sendPipelinedBatches(List<List<QueuedItem>> batches) {
        if (batches.isEmpty()) return;

        int maxAttempts = 2;
        for (int attempt = 1; attempt <= maxAttempts && running.get(); attempt++) {
            try {
                ensureConnected();
                List<InFlightBatch> inFlight = new ArrayList<>(batches.size());

                // Fase 1 (Pipeline Write): enviar todos los lotes de la ventana antes de bloquear por cada ACK individual
                for (int i = 0; i < batches.size(); i++) {
                    List<QueuedItem> batchItems = batches.get(i);
                    List<JettraRaftFrame> frames = new ArrayList<>(batchItems.size());
                    long highestSeq = 0L;
                    long term = 1L;
                    for (QueuedItem qi : batchItems) {
                        frames.add(qi.frame());
                        if (qi.frame().logIndex() > highestSeq) {
                            highestSeq = qi.frame().logIndex();
                        }
                        if (qi.frame().term() > term) {
                            term = qi.frame().term();
                        }
                    }

                    byte[] encodedBatch = JettraClusterProtocol.encodeBatch(frames);
                    JettraRaftFrame batchFrame = JettraRaftFrame.replicationBatch(
                        term, highestSeq, localNodeId, frames.size(), encodedBatch);

                    long sentNanos = System.nanoTime();
                    boolean flushNow = (i == batches.size() - 1);
                    JettraClusterProtocol.FrameWireStats wireStats = JettraClusterProtocol.writeFrameV2(
                        bos, batchFrame, compressionEnabled, compressionThresholdBytes, authSecret, flushNow);

                    inFlight.add(new InFlightBatch(
                        batchItems, highestSeq, wireStats.rawBytes(), wireStats.wireBytes(), wireStats.compressed(), sentNanos));
                }

                // Fase 2 (Pipeline ACK Read): leer confirmaciones en el mismo orden FIFO
                for (InFlightBatch sent : inFlight) {
                    JettraRaftFrame resp = JettraClusterProtocol.readFrame(bis, authSecret);
                    long ackLatencyNanos = System.nanoTime() - sent.sentAtNanos();

                    if (resp != null && (resp.frameType() == JettraRaftFrame.TYPE_ACK
                            || resp.frameType() == JettraRaftFrame.TYPE_CHECKPOINT_ACK)) {
                        consecutiveFailures = 0;
                        circuitOpenUntilMs = 0L;
                        peer.start();
                        long confirmedSeq = Math.max(sent.highestSeq(), resp.logIndex());
                        lastDeliveredSeq = Math.max(lastDeliveredSeq, confirmedSeq);
                        metrics.setCircuitState("CLOSED");
                        metrics.setSyncStatus(PeerReplicationMetrics.SyncStatus.SYNCED);
                        metrics.recordBatchAck(
                            confirmedSeq,
                            sent.items().size(),
                            sent.rawBytes(),
                            sent.wireBytes(),
                            sent.compressed(),
                            ackLatencyNanos
                        );
                        for (QueuedItem qi : sent.items()) {
                            qi.future().complete(true);
                        }
                    } else {
                        String reason = resp != null ? resp.getPayloadAsString() : "NULL_RESPONSE";
                        if (reason.startsWith("OUT_OF_ORDER:")) {
                            handleOutOfOrderCatchUp(reason);
                            // Re-enviar el lote actual tras catch-up en la siguiente iteración si aplica
                            for (QueuedItem qi : sent.items()) {
                                qi.future().complete(false);
                            }
                        } else if (reason.startsWith("STALE_TERM:")) {
                            metrics.recordStaleWriteRejected();
                            System.err.printf("[PeerReplicationWorker] ⛔ Escritura rechazada por término obsoleto en '%s': %s%n",
                                peer.getId(), reason);
                            for (QueuedItem qi : sent.items()) {
                                qi.future().complete(false);
                            }
                        } else {
                            throw new IOException("NACK desde " + peer.getId() + ": " + reason);
                        }
                    }
                }
                return;
            } catch (Exception ex) {
                metrics.recordRetry();
                handleTransportFailure(ex);
                if (attempt < maxAttempts && !isCircuitOpen() && running.get()) {
                    sleepWithBackoffAndJitter(attempt);
                } else {
                    for (List<QueuedItem> b : batches) {
                        for (QueuedItem qi : b) {
                            qi.future().complete(false);
                        }
                    }
                    return;
                }
            }
        }
    }

    private void handleOutOfOrderCatchUp(String reason) {
        if (replicationLog == null) return;
        long expectedSeq = 1L;
        try {
            int idx = reason.indexOf("expected=");
            if (idx >= 0) {
                String tail = reason.substring(idx + "expected=".length()).trim();
                int end = tail.indexOf(' ');
                String num = end > 0 ? tail.substring(0, end) : tail;
                expectedSeq = Long.parseLong(num.replaceAll("[^0-9]", ""));
            }
        } catch (Exception ignored) {}

        long fromSeq = Math.max(0L, expectedSeq - 1L);
        ReplicationLog.CatchUpSlice slice = replicationLog.getEntriesAfter(fromSeq, batchMaxSize * 4);
        if (slice.snapshotRequired()) {
            metrics.recordSnapshotFallback();
            metrics.setSyncStatus(PeerReplicationMetrics.SyncStatus.SYNCING);
            System.out.printf("[PeerReplicationWorker] 📸 Peer '%s' fuera de ventana de log (expected=%d, oldest=%d). Disparando snapshot consistente.%n",
                peer.getId(), expectedSeq, slice.oldestAvailableSeq());
            if (snapshotFallbackHandler != null) {
                Thread.ofVirtual().name("jettra-snapshot-fallback-" + peer.getId()).start(() -> snapshotFallbackHandler.accept(peer));
            }
            return;
        }
        if (!slice.entries().isEmpty()) {
            try {
                ensureConnected();
                byte[] encoded = JettraClusterProtocol.encodeBatch(slice.entries());
                long highest = slice.entries().get(slice.entries().size() - 1).logIndex();
                JettraRaftFrame catchUpBatch = JettraRaftFrame.replicationBatch(
                    slice.currentTerm(), highest, localNodeId, slice.entries().size(), encoded);
                JettraClusterProtocol.writeFrameV2(bos, catchUpBatch, compressionEnabled, compressionThresholdBytes, authSecret, true);
                JettraRaftFrame ack = JettraClusterProtocol.readFrame(bis, authSecret);
                if (ack != null && (ack.frameType() == JettraRaftFrame.TYPE_ACK
                        || ack.frameType() == JettraRaftFrame.TYPE_CHECKPOINT_ACK)) {
                    metrics.recordIncrementalCatchUp();
                    lastDeliveredSeq = Math.max(lastDeliveredSeq, highest);
                }
            } catch (Exception ex) {
                handleTransportFailure(ex);
            }
        }
    }

    private void ensureConnected() throws IOException {
        if (persistentSocket != null && !persistentSocket.isClosed() && persistentSocket.isConnected()) {
            return;
        }
        closeSocketQuietly();
        int connectTimeoutMs = 1500;
        int readTimeoutMs = 4000;
        this.persistentSocket = ReplicationChannelSecurity.createClientSocket(
            peer.getIp(), peer.getPort(), connectTimeoutMs, readTimeoutMs, config);
        this.bos = new BufferedOutputStream(persistentSocket.getOutputStream(), 65536);
        this.bis = new BufferedInputStream(persistentSocket.getInputStream(), 65536);
    }

    private void handleTransportFailure(Exception ex) {
        closeSocketQuietly();
        metrics.recordConnectionDrop();
        peer.markOffline();
        consecutiveFailures++;
        if (consecutiveFailures >= circuitFailureThreshold) {
            circuitOpenUntilMs = System.currentTimeMillis() + circuitOpenMs;
            metrics.setCircuitState("OPEN");
            metrics.setSyncStatus(PeerReplicationMetrics.SyncStatus.CIRCUIT_OPEN);
            System.err.printf("[PeerReplicationWorker] 🔌 Circuit Breaker OPEN para '%s' (%s:%d) tras %d fallos consecutivos (%s). Aislado por %d ms.%n",
                peer.getId(), peer.getIp(), peer.getPort(), consecutiveFailures, ex.getMessage(), circuitOpenMs);
        } else {
            metrics.setSyncStatus(PeerReplicationMetrics.SyncStatus.OFFLINE);
        }
    }

    private void sleepWithBackoffAndJitter(int attempt) {
        long exp = backoffInitialMs * (1L << Math.min(attempt - 1, 10));
        long capped = Math.min(backoffMaxMs, exp);
        long jitterRange = Math.max(1L, capped / 4);
        long jitter = ThreadLocalRandom.current().nextLong(-jitterRange, jitterRange + 1);
        long sleepMs = Math.max(5L, capped + jitter);
        try {
            Thread.sleep(sleepMs);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
        }
    }

    private void drainAndFailRemaining() {
        QueuedItem qi;
        while ((qi = queue.poll()) != null) {
            qi.future().complete(false);
        }
    }

    private void closeSocketQuietly() {
        if (persistentSocket != null) {
            try { persistentSocket.close(); } catch (Exception ignored) {}
            persistentSocket = null;
        }
        bos = null;
        bis = null;
    }

    private static int estimateFrameBytes(JettraRaftFrame frame) {
        int base = 64;
        if (frame == null) return base;
        if (frame.payload() != null) base += frame.payload().length;
        if (frame.key() != null) base += frame.key().length();
        if (frame.databaseName() != null) base += frame.databaseName().length();
        if (frame.bucketName() != null) base += frame.bucketName().length();
        return base;
    }

    @Override
    public void close() {
        running.set(false);
        closeSocketQuietly();
        if (workerThread != null) {
            workerThread.interrupt();
            try {
                workerThread.join(500);
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
            }
            workerThread = null;
        }
        drainAndFailRemaining();
    }
}
