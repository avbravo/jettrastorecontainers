package io.jettra.store.cluster;

import io.jettra.store.JettraStoreServer;
import io.jettra.store.core.JettraDatabase;
import io.jettra.store.core.JettraStoreConfig;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Servidor de transporte de clúster de alto rendimiento basado en Java 25 Virtual Threads.
 * Escucha en el puerto inter-nodo (gRPC/TCP, default 9091) para procesar tramas de replicación
 * Raft y sincronización continua de datos entre nodos primarios y secundarios.
 */
public final class JettraClusterTransportServer implements AutoCloseable {

    private static final Set<JettraClusterTransportServer> ACTIVE_TRANSPORTS = ConcurrentHashMap.newKeySet();
    private static final AtomicBoolean SHUTDOWN_HOOK_REGISTERED = new AtomicBoolean(false);

    private final int port;
    private final JettraStoreServer server;
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final Set<Socket> activeClientSockets = ConcurrentHashMap.newKeySet();
    private ServerSocket serverSocket;
    private ExecutorService virtualThreadExecutor;
    private volatile Thread listenerThread;

    // RF-66: Estado de secuencia monotónica, fencing de término, durabilidad, checkpoint y métricas de recepción
    private final Object sequenceLock = new Object();
    private final AtomicLong currentTerm = new AtomicLong(1L);
    private final AtomicLong lastAppliedSeq = new AtomicLong(0L);
    private final AtomicLong opsSinceCheckpoint = new AtomicLong(0L);
    private final AtomicLong totalAppliedOps = new AtomicLong(0L);
    private final AtomicLong totalAppliedBatches = new AtomicLong(0L);
    private final AtomicLong corruptFramesRejected = new AtomicLong(0L);
    private final AtomicLong authFailuresRejected = new AtomicLong(0L);
    private final AtomicLong staleWritesRejected = new AtomicLong(0L);
    private final AtomicLong outOfOrderFramesRejected = new AtomicLong(0L);
    private final AtomicLong duplicateFramesIgnored = new AtomicLong(0L);
    private final AtomicLong clusterConfigSyncReceivedCount = new AtomicLong(0L);
    private volatile long artificialDelayMs = 0L;

    public JettraClusterTransportServer(int port, JettraStoreServer server) {
        this.port = port;
        this.server = server;
    }

    public long getCurrentTerm() { return currentTerm.get(); }
    public long getLastAppliedSeq() { return lastAppliedSeq.get(); }
    public long getCorruptFramesRejected() { return corruptFramesRejected.get(); }
    public long getAuthFailuresRejected() { return authFailuresRejected.get(); }
    public long getStaleWritesRejected() { return staleWritesRejected.get(); }
    public long getOutOfOrderFramesRejected() { return outOfOrderFramesRejected.get(); }
    public long getDuplicateFramesIgnored() { return duplicateFramesIgnored.get(); }
    public long getTotalAppliedOps() { return totalAppliedOps.get(); }
    public long getTotalAppliedBatches() { return totalAppliedBatches.get(); }
    public long getClusterConfigSyncReceivedCount() { return clusterConfigSyncReceivedCount.get(); }

    public void setArtificialDelayMs(long delayMs) {
        this.artificialDelayMs = Math.max(0L, delayMs);
    }

    public void advanceTermAndCheckpoint(long newTerm, long seq) {
        synchronized (sequenceLock) {
            if (newTerm > currentTerm.get()) {
                currentTerm.set(newTerm);
            }
            if (seq > lastAppliedSeq.get()) {
                lastAppliedSeq.set(seq);
            }
            persistCheckpointAtomically();
        }
    }

    private JettraStoreConfig getConfig() {
        return server != null ? server.getConfig() : null;
    }

    private byte[] resolveAuthSecret() {
        return ReplicationChannelSecurity.resolveAuthSecretBytes(getConfig());
    }

    private ReplicationDurabilityMode resolveDurabilityMode() {
        JettraStoreConfig cfg = getConfig();
        return cfg != null ? cfg.getReplicationDurabilityMode() : ReplicationDurabilityMode.LOCAL_PERSIST;
    }

    private int resolveCheckpointInterval() {
        JettraStoreConfig cfg = getConfig();
        return cfg != null ? cfg.getReplicationCheckpointInterval() : 100;
    }

    private Path resolveCheckpointFile() {
        JettraStoreConfig cfg = getConfig();
        if (cfg == null || cfg.getStoragePath() == null || cfg.getStoragePath().isBlank()) {
            return null;
        }
        return Path.of(cfg.getStoragePath(), "replication_checkpoint.properties");
    }

    private void loadCheckpointIfExists() {
        Path cpFile = resolveCheckpointFile();
        if (cpFile == null || !Files.exists(cpFile)) return;
        try (var is = Files.newInputStream(cpFile)) {
            Properties props = new Properties();
            props.load(is);
            long savedTerm = Long.parseLong(props.getProperty("term", "1").trim());
            long savedSeq = Long.parseLong(props.getProperty("lastAppliedSeq", "0").trim());
            if (savedTerm > currentTerm.get()) {
                currentTerm.set(savedTerm);
            }
            if (savedSeq > lastAppliedSeq.get()) {
                lastAppliedSeq.set(savedSeq);
            }
        } catch (Exception ignored) {}
    }

    private void persistCheckpointAtomically() {
        Path cpFile = resolveCheckpointFile();
        if (cpFile == null) return;
        try {
            if (cpFile.getParent() != null) {
                Files.createDirectories(cpFile.getParent());
            }
            Properties props = new Properties();
            props.setProperty("term", String.valueOf(currentTerm.get()));
            props.setProperty("lastAppliedSeq", String.valueOf(lastAppliedSeq.get()));
            props.setProperty("durabilityMode", resolveDurabilityMode().name());
            props.setProperty("updatedAt", String.valueOf(System.currentTimeMillis()));
            Path tmp = cpFile.resolveSibling(cpFile.getFileName().toString() + ".tmp");
            try (var os = Files.newOutputStream(tmp, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE)) {
                props.store(os, "JettraStore Replication Checkpoint (RF-66)");
            }
            try {
                Files.move(tmp, cpFile, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            } catch (Exception e) {
                Files.move(tmp, cpFile, StandardCopyOption.REPLACE_EXISTING);
            }
        } catch (Exception ignored) {}
    }

    public String buildReceiverMetricsJson() {
        return "{"
            + "\"term\":" + currentTerm.get() + ","
            + "\"lastAppliedSeq\":" + lastAppliedSeq.get() + ","
            + "\"durabilityMode\":\"" + resolveDurabilityMode().name() + "\","
            + "\"totalAppliedOps\":" + totalAppliedOps.get() + ","
            + "\"totalAppliedBatches\":" + totalAppliedBatches.get() + ","
            + "\"corruptFramesRejected\":" + corruptFramesRejected.get() + ","
            + "\"authFailuresRejected\":" + authFailuresRejected.get() + ","
            + "\"staleWritesRejected\":" + staleWritesRejected.get() + ","
            + "\"outOfOrderFramesRejected\":" + outOfOrderFramesRejected.get() + ","
            + "\"duplicateFramesIgnored\":" + duplicateFramesIgnored.get()
            + "}";
    }

    private static void registerShutdownHook() {
        if (SHUTDOWN_HOOK_REGISTERED.compareAndSet(false, true)) {
            Runtime.getRuntime().addShutdownHook(new Thread(
                JettraClusterTransportServer::stopAllActiveTransports,
                "jettra-transport-shutdown-hook"
            ));
        }
    }

    /**
     * Detiene todas las instancias activas de {@link JettraClusterTransportServer}
     * para garantizar la liberación inmediata de sus puertos TCP al finalizar pruebas o el proceso JVM.
     */
    public static int stopAllActiveTransports() {
        int stoppedCount = 0;
        for (JettraClusterTransportServer transport : List.copyOf(ACTIVE_TRANSPORTS)) {
            try {
                transport.stop();
                stoppedCount++;
            } catch (Exception ignored) {}
        }
        return stoppedCount;
    }

    public static int getActiveTransportCount() {
        return ACTIVE_TRANSPORTS.size();
    }

    public int getPort() {
        return port;
    }

    public void start() throws IOException {
        if (running.compareAndSet(false, true)) {
            registerShutdownHook();
            loadCheckpointIfExists();
            try {
                ServerSocket ss = ReplicationChannelSecurity.createServerSocket(port, getConfig());
                this.serverSocket = ss;
                this.virtualThreadExecutor = Executors.newVirtualThreadPerTaskExecutor();
                ACTIVE_TRANSPORTS.add(this);
            } catch (IOException | RuntimeException e) {
                running.set(false);
                ACTIVE_TRANSPORTS.remove(this);
                if (this.serverSocket != null) {
                    try { this.serverSocket.close(); } catch (Exception ignored) {}
                    this.serverSocket = null;
                }
                if (this.virtualThreadExecutor != null) {
                    this.virtualThreadExecutor.shutdownNow();
                    this.virtualThreadExecutor = null;
                }
                throw e;
            }

            // Hilo virtual de despacho de conexiones
            final ServerSocket boundSocket = this.serverSocket;
            final boolean tlsActive = getConfig() != null && getConfig().isReplicationTlsEnabled();
            this.listenerThread = Thread.ofVirtual().name("jettra-cluster-listener-" + port).start(() -> {
                System.out.printf("[JettraClusterTransport] Servidor %s de Replicación Raft activo en 0.0.0.0:%d (Virtual Threads, durabilidad=%s, lastAppliedSeq=%d)%n",
                    tlsActive ? "TLS/mTLS" : "TCP", port, resolveDurabilityMode().name(), lastAppliedSeq.get());
                while (running.get() && boundSocket != null && !boundSocket.isClosed()) {
                    try {
                        Socket clientSocket = boundSocket.accept();
                        clientSocket.setTcpNoDelay(true);
                        ExecutorService exec = this.virtualThreadExecutor;
                        if (running.get() && exec != null && !exec.isShutdown()) {
                            exec.submit(() -> handleConnection(clientSocket));
                        } else {
                            clientSocket.close();
                        }
                    } catch (IOException e) {
                        if (!running.get()) break;
                        System.err.printf("[JettraClusterTransport] Error aceptando conexión en puerto %d: %s%n", port, e.getMessage());
                    }
                }
            });
        }
    }

    private void handleConnection(Socket socket) {
        activeClientSockets.add(socket);
        byte[] authSecret = resolveAuthSecret();
        boolean compressResp = getConfig() == null || getConfig().isReplicationCompressionEnabled();
        int compressThresh = getConfig() != null ? getConfig().getReplicationCompressionThresholdBytes() : 4096;
        String localNodeId = server != null ? server.getConfig().getNodeId() : "local";

        try (socket;
             BufferedInputStream bis = new BufferedInputStream(socket.getInputStream(), 65536);
             BufferedOutputStream bos = new BufferedOutputStream(socket.getOutputStream(), 65536)) {

            while (running.get() && !socket.isClosed()) {
                JettraClusterProtocol.DecodedFrame decoded;
                try {
                    decoded = JettraClusterProtocol.readFrameWithVersion(bis, authSecret);
                } catch (JettraClusterProtocol.CorruptFrameException cfe) {
                    corruptFramesRejected.incrementAndGet();
                    System.err.printf("[JettraClusterTransport] ❌ Trama corrupta descartada (CRC32/formato): %s%n", cfe.getMessage());
                    try {
                        JettraRaftFrame nack = JettraRaftFrame.nack(currentTerm.get(), lastAppliedSeq.get(), localNodeId, "CORRUPT_FRAME:" + cfe.getMessage());
                        JettraClusterProtocol.writeFrameV2(bos, nack, false, compressThresh, authSecret, true);
                    } catch (Exception ignored) {}
                    break;
                } catch (JettraClusterProtocol.AuthenticationException ae) {
                    authFailuresRejected.incrementAndGet();
                    System.err.printf("[JettraClusterTransport] 🔒 Trama no autenticada rechazada: %s%n", ae.getMessage());
                    try {
                        JettraRaftFrame nack = JettraRaftFrame.nack(currentTerm.get(), lastAppliedSeq.get(), localNodeId, "AUTH_FAILED:" + ae.getMessage());
                        JettraClusterProtocol.writeFrameV2(bos, nack, false, compressThresh, authSecret, true);
                    } catch (Exception ignored) {}
                    break;
                } catch (Exception e) {
                    break; // Fin de conexión o stream cerrado
                }

                long delay = artificialDelayMs;
                if (delay > 0L) {
                    try {
                        Thread.sleep(delay);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                }

                JettraRaftFrame response = processFrame(decoded.frame());
                if (response != null) {
                    if (decoded.isV2() || (authSecret != null && authSecret.length > 0)) {
                        JettraClusterProtocol.writeFrameV2(bos, response, compressResp, compressThresh, authSecret, true);
                    } else {
                        JettraClusterProtocol.writeFrame(bos, response);
                    }
                }
            }
        } catch (Exception ignored) {
        } finally {
            activeClientSockets.remove(socket);
        }
    }

    private enum SequenceDecision {
        APPLY,
        DUPLICATE_IGNORE,
        REJECT_STALE_TERM,
        REJECT_OUT_OF_ORDER
    }

    private record SequenceCheck(SequenceDecision decision, long expectedSeq, long activeTerm) {}

    private static boolean isExternalClientSender(String senderNodeId) {
        return "jettra-explorer".equalsIgnoreCase(senderNodeId)
            || "jettra-client".equalsIgnoreCase(senderNodeId)
            || "jettra-driver".equalsIgnoreCase(senderNodeId);
    }

    /**
     * Valida fencing de término (split-brain / stale primary) y orden estricto de secuencia monotónica.
     */
    private SequenceCheck checkTermAndSequence(JettraRaftFrame frame, boolean allowSnapshotJump) {
        long incomingTerm = frame.term();
        long incomingSeq = frame.logIndex();
        if (isExternalClientSender(frame.senderNodeId()) || incomingSeq <= 0L) {
            return new SequenceCheck(SequenceDecision.APPLY, lastAppliedSeq.get() + 1, currentTerm.get());
        }
        synchronized (sequenceLock) {
            long localTerm = currentTerm.get();
            if (incomingTerm > 0L && incomingTerm < localTerm) {
                staleWritesRejected.incrementAndGet();
                return new SequenceCheck(SequenceDecision.REJECT_STALE_TERM, lastAppliedSeq.get() + 1, localTerm);
            }
            if (incomingTerm > localTerm) {
                currentTerm.set(incomingTerm);
                localTerm = incomingTerm;
            }
            long applied = lastAppliedSeq.get();
            if (incomingSeq <= applied) {
                duplicateFramesIgnored.incrementAndGet();
                return new SequenceCheck(SequenceDecision.DUPLICATE_IGNORE, applied + 1, localTerm);
            }
            if (!allowSnapshotJump && incomingSeq > applied + 1) {
                outOfOrderFramesRejected.incrementAndGet();
                return new SequenceCheck(SequenceDecision.REJECT_OUT_OF_ORDER, applied + 1, localTerm);
            }
            return new SequenceCheck(SequenceDecision.APPLY, applied + 1, localTerm);
        }
    }

    private void commitAppliedSequence(JettraRaftFrame frame, JettraDatabase touchedDb) {
        long incomingSeq = frame.logIndex();
        boolean persistNow = resolveDurabilityMode() == ReplicationDurabilityMode.LOCAL_PERSIST;
        if (persistNow && touchedDb != null) {
            touchedDb.flushPersistentStorage();
        }
        synchronized (sequenceLock) {
            if (frame.term() > currentTerm.get()) {
                currentTerm.set(frame.term());
            }
            if (incomingSeq > lastAppliedSeq.get()) {
                lastAppliedSeq.set(incomingSeq);
            }
            totalAppliedOps.incrementAndGet();
            long pending = opsSinceCheckpoint.incrementAndGet();
            if (persistNow) {
                opsSinceCheckpoint.set(0L);
                persistCheckpointAtomically();
            } else if (pending >= resolveCheckpointInterval()) {
                opsSinceCheckpoint.set(0L);
                final JettraDatabase dbToFlush = touchedDb;
                Thread.ofVirtual().name("jettra-async-checkpoint").start(() -> {
                    if (dbToFlush != null) {
                        try { dbToFlush.flushPersistentStorage(); } catch (Exception ignored) {}
                    }
                    persistCheckpointAtomically();
                });
            }
        }
    }

    private static boolean isSequencedSingleMutation(byte frameType) {
        return switch (frameType) {
            case JettraRaftFrame.TYPE_CREATE_DATABASE,
                 JettraRaftFrame.TYPE_DISTRIBUTE_DATABASE,
                 JettraRaftFrame.TYPE_DROP_DATABASE,
                 JettraRaftFrame.TYPE_CREATE_ENGINE,
                 JettraRaftFrame.TYPE_DROP_ENGINE,
                 JettraRaftFrame.TYPE_PUT_RECORD,
                 JettraRaftFrame.TYPE_DELETE_RECORD,
                 JettraRaftFrame.TYPE_PUT_DOCUMENT,
                 JettraRaftFrame.TYPE_DELETE_DOCUMENT,
                 JettraRaftFrame.TYPE_CREATE_INDEX,
                 JettraRaftFrame.TYPE_DROP_INDEX,
                 JettraRaftFrame.TYPE_SYNC_USERS -> true;
            default -> false;
        };
    }

    private JettraRaftFrame processFrame(JettraRaftFrame frame) {
        String localId = server != null ? server.getConfig().getNodeId() : "local";
        if (isSequencedSingleMutation(frame.frameType())) {
            boolean allowSnapshotJump = frame.frameType() == JettraRaftFrame.TYPE_DISTRIBUTE_DATABASE
                || frame.frameType() == JettraRaftFrame.TYPE_CREATE_DATABASE
                || frame.frameType() == JettraRaftFrame.TYPE_SYNC_USERS;
            SequenceCheck check = checkTermAndSequence(frame, allowSnapshotJump);
            if (check.decision() == SequenceDecision.REJECT_STALE_TERM) {
                System.err.printf("[JettraClusterTransport] ⛔ Escritura obsoleta rechazada (STALE_TERM) desde '%s': term=%d < activeTerm=%d, seq=%d%n",
                    frame.senderNodeId(), frame.term(), check.activeTerm(), frame.logIndex());
                return JettraRaftFrame.nack(check.activeTerm(), lastAppliedSeq.get(), localId,
                    "STALE_TERM:incoming=" + frame.term() + ",current=" + check.activeTerm());
            }
            if (check.decision() == SequenceDecision.REJECT_OUT_OF_ORDER) {
                System.err.printf("[JettraClusterTransport] ⚠️ Trama fuera de orden rechazada desde '%s': expected=%d, received=%d%n",
                    frame.senderNodeId(), check.expectedSeq(), frame.logIndex());
                return JettraRaftFrame.nack(check.activeTerm(), lastAppliedSeq.get(), localId,
                    "OUT_OF_ORDER:expected=" + check.expectedSeq() + ",received=" + frame.logIndex());
            }
            if (check.decision() == SequenceDecision.DUPLICATE_IGNORE) {
                return JettraRaftFrame.ack(check.activeTerm(), lastAppliedSeq.get(), localId, "DUPLICATE_IGNORED");
            }
            JettraRaftFrame resp = processFrameBody(frame);
            if (resp != null && resp.frameType() == JettraRaftFrame.TYPE_ACK) {
                commitAppliedSequence(frame, null);
            }
            return resp;
        }
        return processFrameBody(frame);
    }

    private JettraRaftFrame processFrameBody(JettraRaftFrame frame) {
        switch (frame.frameType()) {
            case JettraRaftFrame.TYPE_HEARTBEAT -> {
                String hbSender = frame.senderNodeId() != null ? frame.senderNodeId().trim() : "";
                String hbSenderLower = hbSender.toLowerCase(java.util.Locale.ROOT);
                boolean isClientProbe = hbSenderLower.isEmpty()
                    || hbSenderLower.startsWith("jettra-probe")
                    || hbSenderLower.startsWith("jettra-driver")
                    || hbSenderLower.startsWith("jettra-shell")
                    || hbSenderLower.startsWith("jettra-explorer");
                if (isClientProbe) {
                    // Sondeo de solo lectura desde Driver/Shell/Explorer: responder ACK sin alterar
                    // term, liderazgo ni cluster-state.config del clúster.
                    return JettraRaftFrame.heartbeatAck(currentTerm.get(), server != null ? server.getConfig().getNodeId() : "node-local");
                }
                if (frame.term() > currentTerm.get()) {
                    currentTerm.set(frame.term());
                }
                if (server != null) {
                    String localId = server.getConfig().getNodeId();
                    if (!server.getConfig().isStandbyMode()
                            && server.getConfig().getNodeRole() == ClusterNode.Role.PRIMARY
                            && !hbSender.equalsIgnoreCase(localId)) {
                        server.resolveDualPrimaryConflict(hbSender, frame.term(), null);
                    } else {
                        server.recordLeaderHeartbeat(hbSender);
                        if (server.getRingEngine() != null) {
                            ClusterNode peer = server.getRingEngine().getPeer(hbSender);
                            if (peer != null) {
                                peer.setRole(ClusterNode.Role.PRIMARY);
                                peer.start();
                            }
                        }
                        // Anti-entropía eficiente: si las firmas coinciden, 0 transmisiones en latidos;
                        // solo si el SECONDARY carece de cluster-state.config o divergió del PRIMARY, se solicita pull único.
                        String primarySig = frame.key();
                        if (primarySig != null && !primarySig.isBlank()
                                && server.getConfig().getNodeRole() == ClusterNode.Role.SECONDARY) {
                            String localSig = server.getLiveClusterStateSignature();
                            if (localSig == null || localSig.isBlank() || !primarySig.equals(localSig)) {
                                server.triggerAsyncPullClusterStateFromPrimary(hbSender);
                            }
                        }
                    }
                }
                return JettraRaftFrame.heartbeatAck(Math.max(frame.term(), currentTerm.get()), server != null ? server.getConfig().getNodeId() : "node-local");
            }

            case JettraRaftFrame.TYPE_REPLICATION_BATCH -> {
                String localId = server != null ? server.getConfig().getNodeId() : "local";
                long localTerm = currentTerm.get();
                if (frame.term() > 0L && frame.term() < localTerm) {
                    staleWritesRejected.incrementAndGet();
                    System.err.printf("[JettraClusterTransport] ⛔ Lote obsoleto rechazado (STALE_TERM) desde '%s': term=%d < activeTerm=%d%n",
                        frame.senderNodeId(), frame.term(), localTerm);
                    return JettraRaftFrame.nack(localTerm, lastAppliedSeq.get(), localId,
                        "STALE_TERM:incoming=" + frame.term() + ",current=" + localTerm);
                }
                try {
                    List<JettraRaftFrame> entries = JettraClusterProtocol.decodeBatch(frame.payload());
                    if (entries.isEmpty()) {
                        return JettraRaftFrame.checkpointAck(currentTerm.get(), lastAppliedSeq.get(), localId, resolveDurabilityMode().name());
                    }
                    Set<JettraDatabase> touchedDbs = new LinkedHashSet<>();
                    int appliedInBatch = 0;
                    synchronized (sequenceLock) {
                        if (frame.term() > currentTerm.get()) {
                            currentTerm.set(frame.term());
                        }
                        for (JettraRaftFrame entry : entries) {
                            long entryTerm = entry.term();
                            if (entryTerm > 0L && entryTerm < currentTerm.get()) {
                                staleWritesRejected.incrementAndGet();
                                return JettraRaftFrame.nack(currentTerm.get(), lastAppliedSeq.get(), localId,
                                    "STALE_TERM:incoming=" + entryTerm + ",current=" + currentTerm.get());
                            }
                            if (entryTerm > currentTerm.get()) {
                                currentTerm.set(entryTerm);
                            }
                            long seq = entry.logIndex();
                            long applied = lastAppliedSeq.get();
                            if (seq > 0L && seq <= applied) {
                                duplicateFramesIgnored.incrementAndGet();
                                continue;
                            }
                            boolean allowJump = entry.frameType() == JettraRaftFrame.TYPE_DISTRIBUTE_DATABASE
                                || entry.frameType() == JettraRaftFrame.TYPE_CREATE_DATABASE;
                            if (seq > 0L && !allowJump && seq > applied + 1) {
                                outOfOrderFramesRejected.incrementAndGet();
                                return JettraRaftFrame.nack(currentTerm.get(), applied, localId,
                                    "OUT_OF_ORDER:expected=" + (applied + 1) + ",received=" + seq);
                            }
                            applyBatchEntryToStorage(entry, touchedDbs);
                            if (seq > lastAppliedSeq.get()) {
                                lastAppliedSeq.set(seq);
                            }
                            appliedInBatch++;
                            totalAppliedOps.incrementAndGet();
                        }
                        totalAppliedBatches.incrementAndGet();
                        boolean persistNow = resolveDurabilityMode() == ReplicationDurabilityMode.LOCAL_PERSIST;
                        if (persistNow) {
                            for (JettraDatabase db : touchedDbs) {
                                db.flushPersistentStorage();
                            }
                            opsSinceCheckpoint.set(0L);
                            persistCheckpointAtomically();
                        } else {
                            long pending = opsSinceCheckpoint.addAndGet(appliedInBatch);
                            if (pending >= resolveCheckpointInterval()) {
                                opsSinceCheckpoint.set(0L);
                                final List<JettraDatabase> snapshotDbs = List.copyOf(touchedDbs);
                                Thread.ofVirtual().name("jettra-batch-async-checkpoint").start(() -> {
                                    for (JettraDatabase db : snapshotDbs) {
                                        try { db.flushPersistentStorage(); } catch (Exception ignored) {}
                                    }
                                    persistCheckpointAtomically();
                                });
                            }
                        }
                    }
                    return JettraRaftFrame.checkpointAck(currentTerm.get(), lastAppliedSeq.get(), localId, resolveDurabilityMode().name());
                } catch (Exception ex) {
                    System.err.printf("[JettraClusterTransport] ❌ Error aplicando lote de replicación desde '%s': %s%n",
                        frame.senderNodeId(), ex.getMessage());
                    return JettraRaftFrame.nack(currentTerm.get(), lastAppliedSeq.get(), localId, "BATCH_ERROR:" + ex.getMessage());
                }
            }

            case JettraRaftFrame.TYPE_CATCHUP_REQ -> {
                String localId = server != null ? server.getConfig().getNodeId() : "local";
                long fromSeq = frame.logIndex();
                int maxEntries = 256;
                try {
                    if (frame.key() != null && !frame.key().isBlank()) {
                        maxEntries = Math.max(1, Integer.parseInt(frame.key().trim()));
                    }
                } catch (Exception ignored) {}

                JettraClusterReplicationClient replClient = server != null ? server.getReplicationClient() : null;
                if (replClient == null) {
                    return JettraRaftFrame.catchUpResp(currentTerm.get(), lastAppliedSeq.get(), localId, true, new byte[0]);
                }
                ReplicationLog.CatchUpSlice slice = replClient.getReplicationLog().getEntriesAfter(fromSeq, maxEntries);
                if (slice.snapshotRequired()) {
                    System.out.printf("[JettraClusterTransport] 📸 [CATCHUP] Nodo '%s' (fromSeq=%d) fuera de ventana (oldest=%d). Indicando SNAPSHOT_REQUIRED.%n",
                        frame.senderNodeId(), fromSeq, slice.oldestAvailableSeq());
                    return JettraRaftFrame.catchUpResp(slice.currentTerm(), slice.latestSeq(), localId, true, new byte[0]);
                }
                byte[] encoded = JettraClusterProtocol.encodeBatch(slice.entries());
                return JettraRaftFrame.catchUpResp(slice.currentTerm(), slice.latestSeq(), localId, false, encoded);
            }

            case JettraRaftFrame.TYPE_CREATE_DATABASE -> {
                String dbName = frame.databaseName();
                byte[] payload = frame.payload();
                System.out.printf("[JettraClusterTransport] ↳ [REPLICATE] Recibida orden Raft de crear base de datos: '%s' (payload: %d bytes) desde nodo '%s'%n",
                    dbName, payload != null ? payload.length : 0, frame.senderNodeId());
                try {
                    if (server != null) {
                        Path storageDir = Path.of(server.getConfig().getStoragePath());
                        Files.createDirectories(storageDir);
                        Path dbDir = storageDir.resolve(dbName);
                        Path targetMeta = storageDir.resolve(dbName + "_meta.json");
                        if (payload != null && payload.length > 0) {
                            Files.write(targetMeta, payload, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE);
                        }
                        boolean shouldBroadcast = ("jettra-explorer".equalsIgnoreCase(frame.senderNodeId())
                                || "jettra-client".equalsIgnoreCase(frame.senderNodeId()))
                            && server.getConfig().getNodeRole() == ClusterNode.Role.PRIMARY;
                        JettraDatabase db = server.getOrCreateDatabaseInternal(dbName, shouldBroadcast);
                        if (db != null) {
                            if (Files.exists(targetMeta) && payload != null && payload.length > 0) {
                                db.loadFromDisk(targetMeta);
                            }
                            if (db.isPersistentDiskMode()) {
                                Files.createDirectories(dbDir);
                                db.flushPersistentStorage();
                            } else {
                                Files.deleteIfExists(targetMeta);
                            }
                        }
                    }
                    JettraClusterEventBus.getInstance().publish(
                        ClusterLiveEvent.TYPE_DATABASE_CREATED,
                        frame.senderNodeId(),
                        server != null ? server.getConfig().getNodeId() : "local",
                        String.format("Base de datos '%s' replicada exitosamente desde nodo '%s'", dbName, frame.senderNodeId()),
                        "db=" + dbName
                    );
                    JettraClusterEventBus.getInstance().publish(
                        ClusterLiveEvent.TYPE_DATA_TRANSFER,
                        frame.senderNodeId(),
                        server != null ? server.getConfig().getNodeId() : "local",
                        String.format("Transferencia de creación de base '%s' completada", dbName),
                        "db=" + dbName
                    );
                    return JettraRaftFrame.ack(frame.term(), frame.logIndex(), 
                        server != null ? server.getConfig().getNodeId() : "local", 
                        "Base de datos '" + dbName + "' replicada exitosamente");
                } catch (Exception ex) {
                    System.err.printf("[JettraClusterTransport] Error replicando base de datos '%s': %s%n", dbName, ex.getMessage());
                    return JettraRaftFrame.nack(frame.term(), frame.logIndex(), 
                        server != null ? server.getConfig().getNodeId() : "local", ex.getMessage());
                }
            }

            case JettraRaftFrame.TYPE_DISTRIBUTE_DATABASE -> {
                String dbName = frame.databaseName();
                byte[] payload = frame.payload();
                System.out.printf("[JettraClusterTransport] ↳ [DISTRIBUTE] Recibida orden Raft de migración integral de base de datos: '%s' (%d bytes) desde nodo '%s'%n",
                    dbName, payload != null ? payload.length : 0, frame.senderNodeId());
                try {
                    if (server != null) {
                        Path storageDir = Path.of(server.getConfig().getStoragePath());
                        Files.createDirectories(storageDir);
                        Path dbDir = storageDir.resolve(dbName);
                        Path targetMeta = storageDir.resolve(dbName + "_meta.json");
                        if (payload != null && payload.length > 0) {
                            Files.write(targetMeta, payload, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE);
                        }
                        boolean shouldBroadcast = ("jettra-explorer".equalsIgnoreCase(frame.senderNodeId())
                                || "jettra-client".equalsIgnoreCase(frame.senderNodeId()))
                            && server.getConfig().getNodeRole() == ClusterNode.Role.PRIMARY;
                        JettraDatabase db = server.getOrCreateDatabaseInternal(dbName, shouldBroadcast);
                        if (db != null) {
                            if (Files.exists(targetMeta) && payload != null && payload.length > 0) {
                                db.loadFromDisk(targetMeta);
                            }
                            if (db.isPersistentDiskMode()) {
                                Files.createDirectories(dbDir);
                                db.flushPersistentStorage();
                            } else {
                                Files.deleteIfExists(targetMeta);
                            }
                        }
                    }
                    JettraClusterEventBus.getInstance().publish(
                        ClusterLiveEvent.TYPE_DATABASE_DISTRIBUTED,
                        frame.senderNodeId(),
                        server != null ? server.getConfig().getNodeId() : "local",
                        String.format("Base de datos '%s' migrada integralmente desde '%s'", dbName, frame.senderNodeId()),
                        "db=" + dbName + ",bytes=" + (payload != null ? payload.length : 0)
                    );
                    JettraClusterEventBus.getInstance().publish(
                        ClusterLiveEvent.TYPE_DATA_TRANSFER,
                        frame.senderNodeId(),
                        server != null ? server.getConfig().getNodeId() : "local",
                        String.format("Transferencia integral de base '%s' (%d bytes) recibida", dbName, payload != null ? payload.length : 0),
                        "db=" + dbName
                    );
                    return JettraRaftFrame.ack(frame.term(), frame.logIndex(), 
                        server != null ? server.getConfig().getNodeId() : "local", 
                        "Base de datos '" + dbName + "' distribuida y sincronizada exitosamente con todos sus registros");
                } catch (Exception ex) {
                    System.err.printf("[JettraClusterTransport] Error distribuyendo base de datos '%s': %s%n", dbName, ex.getMessage());
                    return JettraRaftFrame.nack(frame.term(), frame.logIndex(), 
                        server != null ? server.getConfig().getNodeId() : "local", ex.getMessage());
                }
            }

            case JettraRaftFrame.TYPE_DROP_DATABASE -> {
                String dbName = frame.databaseName();
                System.out.printf("[JettraClusterTransport] ↳ [REPLICATE] Recibida orden Raft de eliminar base de datos: '%s' desde nodo '%s'%n",
                    dbName, frame.senderNodeId());
                try {
                    if (server != null) {
                        boolean shouldBroadcast = ("jettra-explorer".equalsIgnoreCase(frame.senderNodeId())
                                || "jettra-client".equalsIgnoreCase(frame.senderNodeId()))
                            && server.getConfig().getNodeRole() == ClusterNode.Role.PRIMARY;
                        server.dropDatabaseInternal(dbName, shouldBroadcast);
                    }
                    return JettraRaftFrame.ack(frame.term(), frame.logIndex(), 
                        server != null ? server.getConfig().getNodeId() : "local", 
                        "Base de datos '" + dbName + "' eliminada exitosamente");
                } catch (Exception ex) {
                    return JettraRaftFrame.nack(frame.term(), frame.logIndex(), 
                        server != null ? server.getConfig().getNodeId() : "local", ex.getMessage());
                }
            }

            case JettraRaftFrame.TYPE_CREATE_ENGINE -> {
                String dbName = frame.databaseName();
                String engineName = frame.bucketName();
                String engineType = frame.key();
                System.out.printf("[JettraClusterTransport] ↳ [ENGINE] Recibida orden Raft de crear motor: '%s' [%s] en base '%s' desde nodo '%s'%n",
                    engineName, engineType, dbName, frame.senderNodeId());
                try {
                    if (server != null) {
                        JettraDatabase db = server.getOrCreateDatabaseInternal(dbName, false);
                        if (db != null) {
                            String payloadStr = frame.getPayloadAsString();
                            boolean bucketRegistered = false;
                            if (payloadStr != null) {
                                String trimmedPayload = payloadStr.trim();
                                if (trimmedPayload.startsWith("[") || trimmedPayload.startsWith("{")) {
                                    String arrayJson = trimmedPayload.startsWith("{")
                                            ? "[" + trimmedPayload + "]"
                                            : trimmedPayload;
                                    var parsedBuckets = io.jettra.store.core.JettraBucketSchema.parseBucketsCatalogJson(arrayJson);
                                    for (var bm : parsedBuckets) {
                                        db.applyReplicatedBucket(bm.engineType(), bm.bucketName(), bm.structureType(), bm.attributes());
                                        bucketRegistered = true;
                                    }
                                }
                            }
                            if (!bucketRegistered) {
                                db.ensureEngineInternal(engineType, engineName, frame.payload());
                                if (db.getBucketMetadata(engineType, engineName) == null) {
                                    db.applyReplicatedBucket(engineType, engineName,
                                            io.jettra.store.core.JettraBucketSchema.StructureType.NONE, List.of());
                                }
                            }
                            if (db.isPersistentDiskMode() && engineName != null && !engineName.isBlank()) {
                                Files.createDirectories(Path.of(server.getConfig().getStoragePath(), dbName, engineName));
                            }
                            db.flushPersistentStorage();
                            server.recordSyncProcess("Replicating Bucket", dbName + "/" + engineName,
                                    "Tipo " + engineType + " desde " + frame.senderNodeId(), 100);
                        }
                        if (("jettra-explorer".equalsIgnoreCase(frame.senderNodeId())
                                || "jettra-client".equalsIgnoreCase(frame.senderNodeId()))
                                && server.getConfig().getNodeRole() == ClusterNode.Role.PRIMARY) {
                            server.replicateCreateEngine(dbName, engineName, engineType, frame.payload());
                        }
                    }
                    JettraClusterEventBus.getInstance().publish(
                        ClusterLiveEvent.TYPE_ENGINE_CREATED,
                        frame.senderNodeId(),
                        server != null ? server.getConfig().getNodeId() : "local",
                        String.format("Motor '%s' [%s] replicado y creado en base '%s'", engineName, engineType, dbName),
                        "db=" + dbName + ",engine=" + engineName + ",type=" + engineType
                    );
                    JettraClusterEventBus.getInstance().publish(
                        ClusterLiveEvent.TYPE_DATA_TRANSFER,
                        frame.senderNodeId(),
                        server != null ? server.getConfig().getNodeId() : "local",
                        String.format("Transferencia de creación de motor '%s' [%s] completada", engineName, engineType),
                        "db=" + dbName + ",engine=" + engineName
                    );
                    return JettraRaftFrame.ack(frame.term(), frame.logIndex(),
                        server != null ? server.getConfig().getNodeId() : "local",
                        "Motor '" + engineName + "' [" + engineType + "] en base '" + dbName + "' replicado exitosamente");
                } catch (Exception ex) {
                    System.err.printf("[JettraClusterTransport] Error replicando motor '%s' en base '%s': %s%n", engineName, dbName, ex.getMessage());
                    return JettraRaftFrame.nack(frame.term(), frame.logIndex(),
                        server != null ? server.getConfig().getNodeId() : "local", ex.getMessage());
                }
            }

            case JettraRaftFrame.TYPE_DROP_ENGINE -> {
                String dbName = frame.databaseName();
                String engineName = frame.bucketName();
                String engineType = frame.key();
                try {
                    if (server != null) {
                        JettraDatabase db = server.getOrCreateDatabaseInternal(dbName, false);
                        if (db != null) {
                            db.dropBucket(engineType, engineName);
                            db.flushPersistentStorage();
                            server.recordSyncProcess("Replicating Bucket Drop", dbName + "/" + engineName,
                                    "Eliminado desde " + frame.senderNodeId(), 100);
                        }
                        if (("jettra-explorer".equalsIgnoreCase(frame.senderNodeId())
                                || "jettra-client".equalsIgnoreCase(frame.senderNodeId()))
                                && server.getConfig().getNodeRole() == ClusterNode.Role.PRIMARY) {
                            server.replicateDropEngine(dbName, engineName, engineType);
                        }
                    }
                    JettraClusterEventBus.getInstance().publish(
                        ClusterLiveEvent.TYPE_DATA_TRANSFER,
                        frame.senderNodeId(),
                        server != null ? server.getConfig().getNodeId() : "local",
                        String.format("Eliminación de bucket '%s' [%s] en '%s' replicada", engineName, engineType, dbName),
                        "db=" + dbName + ",engine=" + engineName
                    );
                    return JettraRaftFrame.ack(frame.term(), frame.logIndex(),
                        server != null ? server.getConfig().getNodeId() : "local",
                        "Bucket '" + engineName + "' [" + engineType + "] eliminado de base '" + dbName + "'");
                } catch (Exception ex) {
                    return JettraRaftFrame.nack(frame.term(), frame.logIndex(),
                        server != null ? server.getConfig().getNodeId() : "local", ex.getMessage());
                }
            }

            case JettraRaftFrame.TYPE_PUT_RECORD -> {
                String dbName = frame.databaseName();
                String colName = frame.bucketName();
                String key = frame.key();
                try {
                    if (server != null) {
                        JettraDatabase db = server.getOrCreateDatabaseInternal(dbName, false);
                        if (db != null) {
                            db.getKeyValueEngine(colName != null && !colName.isEmpty() ? colName : "default").applyReplicatedPut(key, frame.payload());
                            db.flushPersistentStorage();
                        }
                        if (("jettra-explorer".equalsIgnoreCase(frame.senderNodeId())
                                || "jettra-client".equalsIgnoreCase(frame.senderNodeId()))
                                && server.getConfig().getNodeRole() == ClusterNode.Role.PRIMARY) {
                            server.replicatePutRecord(dbName, colName, key, frame.payload());
                        }
                    }
                    JettraClusterEventBus.getInstance().publish(
                        ClusterLiveEvent.TYPE_RECORD_REPLICATED,
                        frame.senderNodeId(),
                        server != null ? server.getConfig().getNodeId() : "local",
                        String.format("Registro KV '%s' en '%s' de base '%s' replicado exitosamente", key, colName, dbName),
                        "db=" + dbName + ",ns=" + colName + ",key=" + key
                    );
                    JettraClusterEventBus.getInstance().publish(
                        ClusterLiveEvent.TYPE_DATA_TRANSFER,
                        frame.senderNodeId(),
                        server != null ? server.getConfig().getNodeId() : "local",
                        String.format("Transferencia de registro KV '%s' en '%s' de base '%s' completada", key, colName, dbName),
                        "db=" + dbName + ",ns=" + colName + ",key=" + key
                    );
                    return JettraRaftFrame.ack(frame.term(), frame.logIndex(), 
                        server != null ? server.getConfig().getNodeId() : "local", "Record replicated");
                } catch (Exception ex) {
                    return JettraRaftFrame.nack(frame.term(), frame.logIndex(), 
                        server != null ? server.getConfig().getNodeId() : "local", ex.getMessage());
                }
            }

            case JettraRaftFrame.TYPE_DELETE_RECORD -> {
                String dbName = frame.databaseName();
                String colName = frame.bucketName();
                String key = frame.key();
                try {
                    if (server != null) {
                        JettraDatabase db = server.getOrCreateDatabaseInternal(dbName, false);
                        if (db != null) {
                            db.getKeyValueEngine(colName != null && !colName.isEmpty() ? colName : "default").applyReplicatedRemove(key);
                            db.flushPersistentStorage();
                            server.recordSyncProcess("Transferring .jettra page", dbName + "/" + colName,
                                    "DELETE KV key=" + key + " desde " + frame.senderNodeId(), 100);
                        }
                        if (("jettra-explorer".equalsIgnoreCase(frame.senderNodeId())
                                || "jettra-client".equalsIgnoreCase(frame.senderNodeId()))
                                && server.getConfig().getNodeRole() == ClusterNode.Role.PRIMARY) {
                            server.replicateDeleteRecord(dbName, colName, key);
                        }
                    }
                    JettraClusterEventBus.getInstance().publish(
                        ClusterLiveEvent.TYPE_DATA_TRANSFER,
                        frame.senderNodeId(),
                        server != null ? server.getConfig().getNodeId() : "local",
                        String.format("Eliminación de registro KV '%s' en '%s' de base '%s' replicada", key, colName, dbName),
                        "db=" + dbName + ",ns=" + colName + ",key=" + key
                    );
                    return JettraRaftFrame.ack(frame.term(), frame.logIndex(), 
                        server != null ? server.getConfig().getNodeId() : "local", "Record deleted");
                } catch (Exception ex) {
                    return JettraRaftFrame.nack(frame.term(), frame.logIndex(), 
                        server != null ? server.getConfig().getNodeId() : "local", ex.getMessage());
                }
            }

            case JettraRaftFrame.TYPE_PUT_DOCUMENT -> {
                String dbName = frame.databaseName();
                String colName = frame.bucketName();
                String id = frame.key();
                try {
                    if (server != null) {
                        JettraDatabase db = server.getOrCreateDatabaseInternal(dbName, false);
                        byte[] forwardPayload = frame.payload();
                        boolean isClientOrigin = "jettra-explorer".equalsIgnoreCase(frame.senderNodeId())
                                || "jettra-client".equalsIgnoreCase(frame.senderNodeId());
                        if (db != null) {
                            String jsonStr = frame.getPayloadAsString();
                            Map<String, Object> doc = parseDocumentPayloadToMap(jsonStr, id);
                            var docEngine = db.getDocumentEngine(colName);
                            Map<String, Object> previous = docEngine.findById(id);
                            if (isClientOrigin && server.getConfig().getNodeRole() == ClusterNode.Role.PRIMARY) {
                                long incomingVer = JettraDatabase.extractDocumentVersion(doc);
                                long authoritativeVer = (previous != null)
                                        ? Math.max(Math.max(1L, JettraDatabase.extractDocumentVersion(previous)) + 1L, incomingVer)
                                        : Math.max(1L, incomingVer);
                                doc.put("_version", authoritativeVer);
                                doc.put("_updatedAt", java.time.Instant.now().toString());
                                forwardPayload = new io.jettra.json.JettraJson().toJson(doc)
                                        .getBytes(java.nio.charset.StandardCharsets.UTF_8);
                            } else if (JettraDatabase.extractDocumentVersion(doc) <= 0L) {
                                doc.put("_version", 1L);
                            }
                            if (previous != null) {
                                db.getIndexManager().onDocumentDelete(colName, id, previous);
                            }
                            docEngine.applyReplicatedInsert(id, doc);
                            db.getIndexManager().onDocumentInsert(colName, id, doc);
                            db.flushPersistentStorage();
                            server.recordSyncProcess("Transferring .jettra page", dbName + "/" + colName,
                                    "PUT doc=" + id + " v" + JettraDatabase.extractDocumentVersion(doc)
                                            + " (" + (forwardPayload != null ? forwardPayload.length : 0) + " B) desde " + frame.senderNodeId(), 100);
                        }
                        if (isClientOrigin && server.getConfig().getNodeRole() == ClusterNode.Role.PRIMARY) {
                            server.replicatePutDocument(dbName, colName, id, forwardPayload);
                        }
                    }
                    JettraClusterEventBus.getInstance().publish(
                        ClusterLiveEvent.TYPE_DOCUMENT_REPLICATED,
                        frame.senderNodeId(),
                        server != null ? server.getConfig().getNodeId() : "local",
                        String.format("Documento '%s' en colección '%s' de base '%s' replicado exitosamente", id, colName, dbName),
                        "db=" + dbName + ",col=" + colName + ",id=" + id
                    );
                    JettraClusterEventBus.getInstance().publish(
                        ClusterLiveEvent.TYPE_DATA_TRANSFER,
                        frame.senderNodeId(),
                        server != null ? server.getConfig().getNodeId() : "local",
                        String.format("Transferencia de documento '%s' en '%s' de base '%s' completada", id, colName, dbName),
                        "db=" + dbName + ",col=" + colName + ",id=" + id
                    );
                    return JettraRaftFrame.ack(frame.term(), frame.logIndex(), 
                        server != null ? server.getConfig().getNodeId() : "local", "Document replicated");
                } catch (Exception ex) {
                    return JettraRaftFrame.nack(frame.term(), frame.logIndex(), 
                        server != null ? server.getConfig().getNodeId() : "local", ex.getMessage());
                }
            }

            case JettraRaftFrame.TYPE_DELETE_DOCUMENT -> {
                String dbName = frame.databaseName();
                String colName = frame.bucketName();
                String id = frame.key();
                try {
                    if (server != null) {
                        JettraDatabase db = server.getOrCreateDatabaseInternal(dbName, false);
                        if (db != null) {
                            db.getDocumentEngine(colName).applyReplicatedDelete(id);
                            db.getIndexManager().onDocumentDelete(colName, id, null);
                            db.flushPersistentStorage();
                            server.recordSyncProcess("Transferring .jettra page", dbName + "/" + colName,
                                    "DELETE doc=" + id + " desde " + frame.senderNodeId(), 100);
                        }
                        if (("jettra-explorer".equalsIgnoreCase(frame.senderNodeId())
                                || "jettra-client".equalsIgnoreCase(frame.senderNodeId()))
                                && server.getConfig().getNodeRole() == ClusterNode.Role.PRIMARY) {
                            server.replicateDeleteDocument(dbName, colName, id);
                        }
                    }
                    JettraClusterEventBus.getInstance().publish(
                        ClusterLiveEvent.TYPE_DATA_TRANSFER,
                        frame.senderNodeId(),
                        server != null ? server.getConfig().getNodeId() : "local",
                        String.format("Eliminación de documento '%s' en '%s' de base '%s' replicada", id, colName, dbName),
                        "db=" + dbName + ",col=" + colName + ",id=" + id
                    );
                    return JettraRaftFrame.ack(frame.term(), frame.logIndex(), 
                        server != null ? server.getConfig().getNodeId() : "local", "Document deleted");
                } catch (Exception ex) {
                    return JettraRaftFrame.nack(frame.term(), frame.logIndex(), 
                        server != null ? server.getConfig().getNodeId() : "local", ex.getMessage());
                }
            }

            case JettraRaftFrame.TYPE_CREATE_INDEX -> {
                String dbName = frame.databaseName();
                String colName = frame.bucketName();
                String indexName = frame.key();
                String meta = frame.getPayloadAsString(); // field:type:unique
                try {
                    if (server != null) {
                        JettraDatabase db = server.getOrCreateDatabaseInternal(dbName, false);
                        if (db != null) {
                            String[] parts = meta.split(":", 3);
                            String field = parts.length > 0 ? parts[0] : indexName;
                            String type = parts.length > 1 ? parts[1] : "BTREE";
                            boolean unique = parts.length > 2 && Boolean.parseBoolean(parts[2]);
                            if (db.getIndexManager().getIndex(indexName) == null) {
                                db.getIndexManager().applyReplicatedIndex(colName, indexName, field, type, unique, db.getDocumentEngine(colName));
                            }
                            db.flushPersistentStorage();
                            server.recordSyncProcess("Replicating Index", dbName + "/" + colName + "." + indexName,
                                    "Índice " + type + " desde " + frame.senderNodeId(), 100);
                            if (("jettra-explorer".equalsIgnoreCase(frame.senderNodeId())
                                    || "jettra-client".equalsIgnoreCase(frame.senderNodeId()))
                                    && server.getConfig().getNodeRole() == ClusterNode.Role.PRIMARY) {
                                server.replicateCreateIndex(dbName, colName, indexName, field, type, unique);
                            }
                        }
                    }
                    JettraClusterEventBus.getInstance().publish(
                        ClusterLiveEvent.TYPE_INDEX_CREATED,
                        frame.senderNodeId(),
                        server != null ? server.getConfig().getNodeId() : "local",
                        String.format("Índice '%s' en colección '%s' de base '%s' replicado exitosamente", indexName, colName, dbName),
                        "db=" + dbName + ",col=" + colName + ",index=" + indexName
                    );
                    return JettraRaftFrame.ack(frame.term(), frame.logIndex(), 
                        server != null ? server.getConfig().getNodeId() : "local", "Index created");
                } catch (Exception ex) {
                    return JettraRaftFrame.nack(frame.term(), frame.logIndex(), 
                        server != null ? server.getConfig().getNodeId() : "local", ex.getMessage());
                }
            }

            case JettraRaftFrame.TYPE_DROP_INDEX -> {
                String dbName = frame.databaseName();
                String indexName = frame.key();
                try {
                    if (server != null) {
                        JettraDatabase db = server.getOrCreateDatabaseInternal(dbName, false);
                        if (db != null) {
                            db.getIndexManager().applyReplicatedDropIndex(indexName);
                            db.saveToDisk();
                            if (("jettra-explorer".equalsIgnoreCase(frame.senderNodeId())
                                    || "jettra-client".equalsIgnoreCase(frame.senderNodeId()))
                                    && server.getConfig().getNodeRole() == ClusterNode.Role.PRIMARY) {
                                server.replicateDropIndex(dbName, indexName);
                            }
                        }
                    }
                    JettraClusterEventBus.getInstance().publish(
                        ClusterLiveEvent.TYPE_INDEX_DROPPED,
                        frame.senderNodeId(),
                        server != null ? server.getConfig().getNodeId() : "local",
                        String.format("Índice '%s' en base '%s' eliminado por replicación", indexName, dbName),
                        "db=" + dbName + ",index=" + indexName
                    );
                    return JettraRaftFrame.ack(frame.term(), frame.logIndex(), 
                        server != null ? server.getConfig().getNodeId() : "local", "Index dropped");
                } catch (Exception ex) {
                    return JettraRaftFrame.nack(frame.term(), frame.logIndex(), 
                        server != null ? server.getConfig().getNodeId() : "local", ex.getMessage());
                }
            }

            case JettraRaftFrame.TYPE_SYNC_USERS -> {
                String localId = server != null ? server.getConfig().getNodeId() : "local";
                try {
                    if (server != null && frame.payload() != null && frame.payload().length > 0) {
                        server.getSecurityManager().importUsersSnapshotBytes(frame.payload(), false);
                        server.recordSyncProcess("Replicating Users", localId,
                            "Usuarios y roles asignados sincronizados desde " + frame.senderNodeId(), 100);
                    }
                    JettraClusterEventBus.getInstance().publish(
                        ClusterLiveEvent.TYPE_DATA_TRANSFER,
                        frame.senderNodeId(),
                        localId,
                        "Usuarios y asignaciones de roles replicados en el clúster",
                        "users=synced"
                    );
                    return JettraRaftFrame.ack(frame.term(), frame.logIndex(), localId, "Users synced");
                } catch (Exception ex) {
                    return JettraRaftFrame.nack(frame.term(), frame.logIndex(), localId, ex.getMessage());
                }
            }

            case JettraRaftFrame.TYPE_GET_USERS_REQ -> {
                String localId = server != null ? server.getConfig().getNodeId() : "local";
                byte[] usersBytes = server != null ? server.getSecurityManager().exportUsersSnapshotBytes() : new byte[0];
                return JettraRaftFrame.getUsersResp(currentTerm.get(), localId, usersBytes);
            }

            case JettraRaftFrame.TYPE_SYNC_DATA_REQ -> {
                String dbName = frame.databaseName();
                try {
                    byte[] bytes = new byte[0];
                    if (server != null) {
                        bytes = server.getDatabaseSnapshotBytes(dbName);
                    }
                    if (bytes == null || bytes.length == 0) {
                        Path metaFile = JettraDatabase.resolveMetaFile(dbName, server != null ? server.getConfig() : null);
                        bytes = (metaFile != null && Files.exists(metaFile)) ? Files.readAllBytes(metaFile) : new byte[0];
                    }
                    return JettraRaftFrame.syncDataResp(frame.term(), 
                        server != null ? server.getConfig().getNodeId() : "local", dbName, bytes);
                } catch (Exception ex) {
                    return JettraRaftFrame.syncDataResp(frame.term(), 
                        server != null ? server.getConfig().getNodeId() : "local", dbName, new byte[0]);
                }
            }

            case JettraRaftFrame.TYPE_NODE_STOPPING -> {
                String sender = frame.senderNodeId();
                String msg = frame.getPayloadAsString();
                System.out.printf("[JettraClusterTransport] ⚠️ Nodo '%s' notifica parada controlada (%s)%n", sender, msg);
                if (server != null) {
                    if (msg != null && msg.startsWith("LIFECYCLE_SHUTDOWN:")) {
                        String targetId = msg.substring("LIFECYCLE_SHUTDOWN:".length()).trim();
                        if (targetId.isEmpty() || targetId.equalsIgnoreCase(server.getConfig().getNodeId())) {
                            String selfId = server.getConfig().getNodeId();
                            Thread.startVirtualThread(() -> {
                                try {
                                    Thread.sleep(80);
                                    server.stop();
                                } catch (Exception ignored) {}
                            });
                            return JettraRaftFrame.ack(frame.term(), frame.logIndex(), selfId, "Lifecycle shutdown initiated");
                        }
                    }
                    server.handleNodeStopping(sender, msg);
                }
                return JettraRaftFrame.ack(frame.term(), frame.logIndex(), 
                    server != null ? server.getConfig().getNodeId() : "local", "Node stop acknowledged");
            }

            case JettraRaftFrame.TYPE_NEW_LEADER_PROMOTED -> {
                String newLeader = frame.senderNodeId();
                synchronized (sequenceLock) {
                    if (frame.term() > currentTerm.get()) {
                        currentTerm.set(frame.term());
                    }
                    if (frame.logIndex() > lastAppliedSeq.get()) {
                        lastAppliedSeq.set(frame.logIndex());
                    }
                    persistCheckpointAtomically();
                }
                System.out.printf("[JettraClusterTransport] ⚡ Nodo '%s' ha sido promovido a nuevo PRIMARY (Term %d)%n",
                    newLeader, frame.term());
                if (server != null) {
                    server.handleNewLeaderPromoted(newLeader, frame.term());
                }
                return JettraRaftFrame.ack(currentTerm.get(), lastAppliedSeq.get(),
                    server != null ? server.getConfig().getNodeId() : "local", "Leader promotion accepted");
            }

            case JettraRaftFrame.TYPE_CLUSTER_LIVE_EVENT -> {
                String json = frame.getPayloadAsString();
                if (server != null) {
                    server.handleLiveEvent(json);
                }
                return JettraRaftFrame.ack(frame.term(), frame.logIndex(), 
                    server != null ? server.getConfig().getNodeId() : "local", "Live event received");
            }

            case JettraRaftFrame.TYPE_LEADER_ELECTION -> {
                String requester = frame.senderNodeId();
                String localId = server != null ? server.getConfig().getNodeId() : "local";
                if (frame.term() > currentTerm.get()) {
                    currentTerm.set(frame.term());
                }
                if (server != null) {
                    server.handleLeaderElectionTrigger(requester, frame.term());
                }
                return JettraRaftFrame.ack(currentTerm.get(), lastAppliedSeq.get(), localId, "ELECTION_TRIGGER_ACK");
            }

            case JettraRaftFrame.TYPE_SYNC_CATALOG_REQ -> {
                List<String> dbs = server != null ? server.listDatabaseNames() : List.of();
                String csv = String.join(",", dbs);
                String role = server != null
                    ? (server.getConfig().isStandbyMode() ? "STANDBY" : server.getConfig().getNodeRole().name())
                    : "SECONDARY";
                String nodeId = server != null ? server.getConfig().getNodeId() : "local";
                return JettraRaftFrame.syncCatalogResp(frame.term(), nodeId, role, csv);
            }

            case JettraRaftFrame.TYPE_SYNC_CLUSTER_CONFIG -> {
                clusterConfigSyncReceivedCount.incrementAndGet();
                byte[] cfgBytes = frame.payload();
                if (cfgBytes != null && cfgBytes.length > 0) {
                    try {
                        io.jettra.store.core.JettraConfigValidator.ValidationResult integrity =
                            io.jettra.store.core.JettraConfigValidator.validateClusterConfigIntegrity(cfgBytes);
                        if (!integrity.isValid()) {
                            System.err.printf("[JettraClusterTransport] ❌ Rechazado TYPE_SYNC_CLUSTER_CONFIG inválido desde '%s': %s%n",
                                frame.senderNodeId(), integrity.getSummary());
                            return JettraRaftFrame.nack(frame.term(), frame.logIndex(),
                                server != null ? server.getConfig().getNodeId() : "local",
                                "INVALID_CLUSTER_CONFIG: " + integrity.getSummary());
                        }
                        Path target = server != null
                            ? server.resolveClusterStateFile()
                            : io.jettra.store.core.JettraConfigValidator.resolveClusterStateFile();
                        java.util.Properties syncedProps = new java.util.Properties();
                        try (var bais = new java.io.ByteArrayInputStream(cfgBytes)) {
                            syncedProps.load(bais);
                        }
                        List<io.jettra.store.core.JettraConfigValidator.ClusterNodeInfo> parsedNodes =
                            io.jettra.store.core.JettraConfigValidator.parseExplicitClusterNodes(syncedProps);
                        if (!parsedNodes.isEmpty()) {
                            String localIdPre = server != null ? server.getConfig().getNodeId() : "local";
                            String senderId = frame.senderNodeId() != null ? frame.senderNodeId().trim() : "";
                            boolean senderIsClusterPeer = parsedNodes.stream().anyMatch(n -> n.id().equalsIgnoreCase(senderId));
                            boolean senderIsExternalClient = !senderIsClusterPeer
                                && !"cluster-master".equalsIgnoreCase(senderId)
                                && !localIdPre.equalsIgnoreCase(senderId);

                            // Ruta autoritativa PRIMARY-first para mutaciones provenientes de clientes externos
                            // (Driver / Explorer / Shell / reenviadas por un SECONDARY):
                            if (server != null && senderIsExternalClient) {
                                if (!server.getConfig().isStandbyMode()
                                        && server.getConfig().getNodeRole() == ClusterNode.Role.PRIMARY) {
                                    server.applyAuthoritativeClusterStateUpdate(cfgBytes, senderId);
                                    return JettraRaftFrame.ack(frame.term(), frame.logIndex(),
                                        localIdPre, "CLUSTER_CONFIG_SYNCED");
                                }
                                if (!server.getConfig().isStandbyMode()
                                        && server.getConfig().getNodeRole() == ClusterNode.Role.SECONDARY) {
                                    if (server.forwardClusterStateUpdateToActivePrimary(cfgBytes, senderId)) {
                                        return JettraRaftFrame.ack(frame.term(), frame.logIndex(),
                                            localIdPre, "CLUSTER_CONFIG_FORWARDED_TO_PRIMARY");
                                    }
                                }
                                if (server.getConfig().isStandbyMode()) {
                                    // Si el PRIMARY declarado en la topología ya posee una copia canónica que incluye a este nodo,
                                    // preferir siempre la copia exacta del PRIMARY.
                                    var declaredPrimary = parsedNodes.stream()
                                        .filter(n -> "PRIMARY".equalsIgnoreCase(n.role()) && !n.id().equalsIgnoreCase(localIdPre))
                                        .findFirst().orElse(null);
                                    if (declaredPrimary != null && declaredPrimary.ip() != null
                                            && !declaredPrimary.ip().isBlank() && declaredPrimary.grpcPort() > 0) {
                                        try {
                                            byte[] authSecret = ReplicationChannelSecurity.resolveAuthSecretBytes(server.getConfig());
                                            try (Socket ps = ReplicationChannelSecurity.createClientSocket(
                                                        declaredPrimary.ip().trim(), declaredPrimary.grpcPort(), 600, 1200, server.getConfig());
                                                 BufferedOutputStream pbos = new BufferedOutputStream(ps.getOutputStream(), 8192);
                                                 BufferedInputStream pbis = new BufferedInputStream(ps.getInputStream(), 8192)) {
                                                JettraClusterProtocol.writeFrameV2(
                                                    pbos,
                                                    JettraRaftFrame.getClusterConfigReq(frame.term(), localIdPre),
                                                    server.getConfig().isReplicationCompressionEnabled(),
                                                    server.getConfig().getReplicationCompressionThresholdBytes(),
                                                    authSecret, true);
                                                JettraRaftFrame presp = JettraClusterProtocol.readFrame(pbis, authSecret);
                                                if (presp != null && presp.frameType() == JettraRaftFrame.TYPE_GET_CLUSTER_CONFIG_RESP
                                                        && presp.payload() != null && presp.payload().length > 0
                                                        && io.jettra.store.core.JettraConfigValidator.validateClusterConfigIntegrity(presp.payload()).isValid()) {
                                                    java.util.Properties pProps = new java.util.Properties();
                                                    try (var pbais = new java.io.ByteArrayInputStream(presp.payload())) {
                                                        pProps.load(pbais);
                                                    }
                                                    var pNodes = io.jettra.store.core.JettraConfigValidator.parseExplicitClusterNodes(pProps);
                                                    if (pNodes.stream().anyMatch(n -> n.id().equalsIgnoreCase(localIdPre))) {
                                                        cfgBytes = presp.payload();
                                                        syncedProps = pProps;
                                                        parsedNodes = pNodes;
                                                        server.setLastAuthoritativePrimaryId(presp.senderNodeId());
                                                    }
                                                }
                                            }
                                        } catch (Exception ignored) {}
                                    }
                                }
                            }

                            long incomingVersion = io.jettra.store.core.JettraConfigValidator.parseClusterStateVersion(syncedProps);
                            long localVersion = server != null ? server.getConfig().getClusterStateVersion() : 0L;
                            boolean localFileExists = target != null && Files.exists(target) && Files.size(target) > 0;
                            boolean senderIsDeclaredPrimary = parsedNodes.stream()
                                .anyMatch(n -> n.id().equalsIgnoreCase(senderId) && "PRIMARY".equalsIgnoreCase(n.role()));
                            boolean sameAuthoritativePrimary = server != null
                                && senderId.equalsIgnoreCase(server.getLastAuthoritativePrimaryId());
                            if (server != null && localFileExists && localVersion > 0L && incomingVersion > 0L && incomingVersion < localVersion
                                    && !senderIsDeclaredPrimary) {
                                System.out.printf("[JettraClusterTransport] ⏭️ Ignorado cluster-state.config obsoleto (v%d < local v%d) desde '%s'.%n",
                                    incomingVersion, localVersion, frame.senderNodeId());
                                return JettraRaftFrame.ack(frame.term(), frame.logIndex(),
                                    server.getConfig().getNodeId(), "Ignored stale cluster state version");
                            }

                            java.util.Map<String, String> syncedStatuses =
                                io.jettra.store.core.JettraConfigValidator.parseClusterNodeStatuses(syncedProps);
                            String remotePrimaryId = parsedNodes.stream()
                                .filter(n -> "PRIMARY".equalsIgnoreCase(n.role())
                                    && !n.id().equalsIgnoreCase(localIdPre)
                                    && !"STOPPED".equalsIgnoreCase(syncedStatuses.get(n.id().toLowerCase(java.util.Locale.ROOT))))
                                .map(io.jettra.store.core.JettraConfigValidator.ClusterNodeInfo::id)
                                .findFirst()
                                .orElse(null);
                            boolean selfMarkedSecondaryPre = parsedNodes.stream()
                                .anyMatch(n -> n.id().equalsIgnoreCase(localIdPre) && !"PRIMARY".equalsIgnoreCase(n.role()));

                            if (server != null && !server.getConfig().isStandbyMode()
                                    && server.getConfig().getNodeRole() == ClusterNode.Role.PRIMARY
                                    && remotePrimaryId != null && selfMarkedSecondaryPre) {
                                boolean remoteWins = (incomingVersion > localVersion)
                                    || (incomingVersion == localVersion && localIdPre.compareToIgnoreCase(remotePrimaryId) > 0);
                                if (!remoteWins) {
                                    server.resolveDualPrimaryConflict(remotePrimaryId, frame.term(), cfgBytes);
                                    return JettraRaftFrame.ack(frame.term(), frame.logIndex(),
                                        localIdPre, "Retained higher-priority PRIMARY state");
                                }
                            }

                            boolean written = io.jettra.store.core.JettraConfigValidator.writeClusterConfigAtomically(target, cfgBytes);
                            if (written) {
                                if (server != null) {
                                    server.invalidateClusterStateSignatureCache();
                                    if (senderIsDeclaredPrimary) {
                                        server.setLastAuthoritativePrimaryId(senderId);
                                    }
                                }
                                System.out.printf("[JettraClusterTransport] ✅ Archivo cluster-state.config sincronizado atómicamente (%d bytes, %d nodos) en '%s' desde '%s'.%n",
                                    cfgBytes.length, parsedNodes.size(), target.toAbsolutePath().normalize(), frame.senderNodeId());
                            }
                            if (server != null) {
                                String localId = server.getConfig().getNodeId();
                                boolean wasStandby = server.getConfig().isStandbyMode();

                                // 1. Conciliar rol local con el cluster-state.config canónico ganador para evitar split-brain,
                                // pero NUNCA degradar un PRIMARY activo si el otro PRIMARY figura STOPPED o tiene menor prioridad.
                                boolean otherActivePrimaryExists = (remotePrimaryId != null);
                                if (otherActivePrimaryExists && selfMarkedSecondaryPre
                                        && server.getConfig().getNodeRole() == ClusterNode.Role.PRIMARY) {
                                    server.getConfig().setNodeRole(ClusterNode.Role.SECONDARY);
                                    server.recordLeaderHeartbeat(remotePrimaryId);
                                    server.startFailoverWatchdog();
                                    System.out.printf("[JettraClusterTransport] 🔄 Rol local de '%s' conciliado a SECONDARY según cluster-state.config canónico.%n", localId);
                                }

                                List<ClusterNode> newlyAddedPeers = server.handleClusterStateSynchronized(parsedNodes, syncedProps);

                                // 2. Idempotencia estricta: si cluster-state.config ya era idéntico y no hay nuevos peers,
                                // evitar re-difusiones o tormentas de sincronización (Broadcast Storm).
                                if (!written && !wasStandby && newlyAddedPeers.isEmpty()) {
                                    return JettraRaftFrame.ack(frame.term(), frame.logIndex(),
                                        localId, "Cluster state already up to date");
                                }

                                JettraClusterEventBus.getInstance().publish(
                                    ClusterLiveEvent.TYPE_DATA_TRANSFER,
                                    frame.senderNodeId(),
                                    localId,
                                    String.format("Archivo cluster-state.config actualizado (%d nodos, %d bytes)", parsedNodes.size(), cfgBytes.length),
                                    "cluster-state.config"
                                );

                                if (!server.getConfig().isStandbyMode()
                                        && server.getConfig().getNodeRole() == ClusterNode.Role.SECONDARY) {
                                    // Sincronizar de forma coalescida (sin apilar hilos) solo si cambió el estado
                                    server.triggerAsyncSynchronizeFromPrimary();
                                }
                            }
                        }
                    } catch (Exception ex) {
                        System.err.printf("[JettraClusterTransport] ❌ Error sincronizando cluster-state.config desde '%s': %s%n",
                            frame.senderNodeId(), ex.getMessage());
                        return JettraRaftFrame.nack(frame.term(), frame.logIndex(),
                            server != null ? server.getConfig().getNodeId() : "local",
                            "SYNC_CLUSTER_CONFIG_ERROR: " + ex.getMessage());
                    }
                }
                return JettraRaftFrame.ack(frame.term(), frame.logIndex(),
                    server != null ? server.getConfig().getNodeId() : "local", "CLUSTER_CONFIG_SYNCED");
            }

            case JettraRaftFrame.TYPE_JOIN_CLUSTER_REQ -> {
                if (server == null || server.getConfig().getNodeRole() != ClusterNode.Role.PRIMARY) {
                    return JettraRaftFrame.nack(frame.term(), frame.logIndex(),
                        server != null ? server.getConfig().getNodeId() : "local", "NOT_PRIMARY");
                }
                try {
                    java.util.Properties joinProps = new java.util.Properties();
                    if (frame.payload() != null && frame.payload().length > 0) {
                        try (var bais = new java.io.ByteArrayInputStream(frame.payload())) {
                            joinProps.load(bais);
                        }
                    }
                    String jId = joinProps.getProperty("id", frame.senderNodeId());
                    String jRole = joinProps.getProperty("role", "SECONDARY");
                    String jIp = joinProps.getProperty("ip", "127.0.0.1");
                    int jGrpc = Integer.parseInt(joinProps.getProperty("grpc.port", "9091"));
                    int jRest = Integer.parseInt(joinProps.getProperty("rest.port", "8082"));

                    byte[] canonicalCfg = server.handleJoinClusterRequest(jId, jRole, jIp, jGrpc, jRest);
                    if (canonicalCfg != null && canonicalCfg.length > 0) {
                        return JettraRaftFrame.joinClusterResp(frame.term(), server.getConfig().getNodeId(), canonicalCfg);
                    }
                    return JettraRaftFrame.nack(frame.term(), frame.logIndex(), server.getConfig().getNodeId(), "JOIN_FAILED");
                } catch (Exception ex) {
                    return JettraRaftFrame.nack(frame.term(), frame.logIndex(), server.getConfig().getNodeId(), ex.getMessage());
                }
            }

            case JettraRaftFrame.TYPE_GET_CLUSTER_CONFIG_REQ -> {
                String nodeId = server != null ? server.getConfig().getNodeId() : "local";
                try {
                    byte[] bytes = null;
                    if (server != null) {
                        bytes = server.readLiveClusterStateBytes();
                    } else {
                        Path stateTarget = io.jettra.store.core.JettraConfigValidator.resolveClusterStateFile();
                        if (stateTarget != null && java.nio.file.Files.exists(stateTarget) && java.nio.file.Files.size(stateTarget) > 0) {
                            bytes = java.nio.file.Files.readAllBytes(stateTarget);
                        } else {
                            Path seed = io.jettra.store.core.JettraConfigValidator.locateOptionalClusterSeedFile();
                            if (seed != null && java.nio.file.Files.exists(seed)) {
                                bytes = java.nio.file.Files.readAllBytes(seed);
                            }
                        }
                    }
                    return JettraRaftFrame.getClusterConfigResp(frame.term(), nodeId, bytes != null ? bytes : new byte[0]);
                } catch (Exception ex) {
                    return JettraRaftFrame.nack(frame.term(), frame.logIndex(), nodeId, "GET_CLUSTER_CONFIG_ERROR: " + ex.getMessage());
                }
            }

            default -> {
                return JettraRaftFrame.ack(frame.term(), frame.logIndex(), 
                    server != null ? server.getConfig().getNodeId() : "local", "OK");
            }
        }
    }

    public void stop() {
        ACTIVE_TRANSPORTS.remove(this);
        if (running.compareAndSet(true, false)) {
            persistCheckpointAtomically();
            try {
                if (serverSocket != null && !serverSocket.isClosed()) {
                    serverSocket.close();
                }
            } catch (Exception ignored) {}
            serverSocket = null;
            for (Socket client : activeClientSockets) {
                try {
                    client.close();
                } catch (Exception ignored) {}
            }
            activeClientSockets.clear();
            if (listenerThread != null) {
                listenerThread.interrupt();
                try {
                    listenerThread.join(500);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                }
                listenerThread = null;
            }
            if (virtualThreadExecutor != null) {
                virtualThreadExecutor.shutdownNow();
                try {
                    virtualThreadExecutor.awaitTermination(500, java.util.concurrent.TimeUnit.MILLISECONDS);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                }
                virtualThreadExecutor = null;
            }
            System.out.printf("[JettraClusterTransport] Servidor TCP de Replicación Raft en puerto %d detenido.%n", port);
        }
    }

    @Override
    public void close() {
        stop();
    }

    public boolean isRunning() {
        return running.get();
    }

    /**
     * Aplica un conjunto de entradas obtenidas por resincronización incremental (catch-up)
     * respetando estrictamente la secuencia monotónica y el modo de durabilidad.
     */
    public int applyCatchUpEntries(List<JettraRaftFrame> entries) throws IOException {
        if (entries == null || entries.isEmpty()) return 0;
        Set<JettraDatabase> touchedDbs = new LinkedHashSet<>();
        int applied = 0;
        synchronized (sequenceLock) {
            for (JettraRaftFrame entry : entries) {
                if (entry.term() > currentTerm.get()) {
                    currentTerm.set(entry.term());
                }
                long seq = entry.logIndex();
                if (seq > 0L && seq <= lastAppliedSeq.get()) {
                    duplicateFramesIgnored.incrementAndGet();
                    continue;
                }
                applyBatchEntryToStorage(entry, touchedDbs);
                if (seq > lastAppliedSeq.get()) {
                    lastAppliedSeq.set(seq);
                }
                applied++;
                totalAppliedOps.incrementAndGet();
            }
            for (JettraDatabase db : touchedDbs) {
                db.flushPersistentStorage();
            }
            persistCheckpointAtomically();
        }
        return applied;
    }

    private void applyBatchEntryToStorage(JettraRaftFrame entry, Set<JettraDatabase> touchedDbs) throws IOException {
        if (server == null) return;
        switch (entry.frameType()) {
            case JettraRaftFrame.TYPE_PUT_DOCUMENT -> {
                JettraDatabase db = server.getOrCreateDatabaseInternal(entry.databaseName(), false);
                if (db != null) {
                    String colName = entry.bucketName();
                    String id = entry.key();
                    Map<String, Object> doc = parseDocumentPayloadToMap(entry.getPayloadAsString(), id);
                    db.getDocumentEngine(colName).applyReplicatedInsert(id, doc);
                    db.getIndexManager().onDocumentInsert(colName, id, doc);
                    touchedDbs.add(db);
                }
            }
            case JettraRaftFrame.TYPE_DELETE_DOCUMENT -> {
                JettraDatabase db = server.getOrCreateDatabaseInternal(entry.databaseName(), false);
                if (db != null) {
                    db.getDocumentEngine(entry.bucketName()).applyReplicatedDelete(entry.key());
                    db.getIndexManager().onDocumentDelete(entry.bucketName(), entry.key(), null);
                    touchedDbs.add(db);
                }
            }
            case JettraRaftFrame.TYPE_PUT_RECORD -> {
                JettraDatabase db = server.getOrCreateDatabaseInternal(entry.databaseName(), false);
                if (db != null) {
                    String colName = (entry.bucketName() != null && !entry.bucketName().isEmpty()) ? entry.bucketName() : "default";
                    db.getKeyValueEngine(colName).applyReplicatedPut(entry.key(), entry.payload());
                    touchedDbs.add(db);
                }
            }
            case JettraRaftFrame.TYPE_DELETE_RECORD -> {
                JettraDatabase db = server.getOrCreateDatabaseInternal(entry.databaseName(), false);
                if (db != null) {
                    String colName = (entry.bucketName() != null && !entry.bucketName().isEmpty()) ? entry.bucketName() : "default";
                    db.getKeyValueEngine(colName).applyReplicatedRemove(entry.key());
                    touchedDbs.add(db);
                }
            }
            case JettraRaftFrame.TYPE_CREATE_DATABASE, JettraRaftFrame.TYPE_DISTRIBUTE_DATABASE -> {
                String dbName = entry.databaseName();
                byte[] payload = entry.payload();
                Path storageDir = Path.of(server.getConfig().getStoragePath());
                Files.createDirectories(storageDir);
                Path targetMeta = storageDir.resolve(dbName + "_meta.json");
                if (payload != null && payload.length > 0) {
                    Files.write(targetMeta, payload, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE);
                }
                JettraDatabase db = server.getOrCreateDatabaseInternal(dbName, false);
                if (db != null) {
                    if (payload != null && payload.length > 0) {
                        db.loadFromSnapshotBytes(payload);
                    } else if (Files.exists(targetMeta)) {
                        db.loadFromDisk(targetMeta);
                    }
                    if (db.isPersistentDiskMode()) {
                        Files.createDirectories(storageDir.resolve(dbName));
                        touchedDbs.add(db);
                    } else {
                        Files.deleteIfExists(targetMeta);
                    }
                }
            }
            case JettraRaftFrame.TYPE_CREATE_ENGINE -> {
                JettraDatabase db = server.getOrCreateDatabaseInternal(entry.databaseName(), false);
                if (db != null) {
                    String engineName = entry.bucketName();
                    String engineType = entry.key();
                    String payloadStr = entry.getPayloadAsString();
                    boolean bucketRegistered = false;
                    if (payloadStr != null) {
                        String trimmedPayload = payloadStr.trim();
                        if (trimmedPayload.startsWith("[") || trimmedPayload.startsWith("{")) {
                            String arrayJson = trimmedPayload.startsWith("{") ? "[" + trimmedPayload + "]" : trimmedPayload;
                            var parsedBuckets = io.jettra.store.core.JettraBucketSchema.parseBucketsCatalogJson(arrayJson);
                            for (var bm : parsedBuckets) {
                                db.applyReplicatedBucket(bm.engineType(), bm.bucketName(), bm.structureType(), bm.attributes());
                                bucketRegistered = true;
                            }
                        }
                    }
                    if (!bucketRegistered) {
                        db.ensureEngineInternal(engineType, engineName, entry.payload());
                        if (db.getBucketMetadata(engineType, engineName) == null) {
                            db.applyReplicatedBucket(engineType, engineName,
                                io.jettra.store.core.JettraBucketSchema.StructureType.NONE, List.of());
                        }
                    }
                    touchedDbs.add(db);
                }
            }
            case JettraRaftFrame.TYPE_DROP_ENGINE -> {
                JettraDatabase db = server.getOrCreateDatabaseInternal(entry.databaseName(), false);
                if (db != null) {
                    db.dropBucket(entry.key(), entry.bucketName());
                    touchedDbs.add(db);
                }
            }
            case JettraRaftFrame.TYPE_CREATE_INDEX -> {
                JettraDatabase db = server.getOrCreateDatabaseInternal(entry.databaseName(), false);
                if (db != null) {
                    String meta = entry.getPayloadAsString();
                    String[] parts = meta.split(":", 3);
                    String field = parts.length > 0 ? parts[0] : entry.key();
                    String type = parts.length > 1 ? parts[1] : "BTREE";
                    boolean unique = parts.length > 2 && Boolean.parseBoolean(parts[2]);
                    if (db.getIndexManager().getIndex(entry.key()) == null) {
                        db.getIndexManager().applyReplicatedIndex(entry.bucketName(), entry.key(), field, type, unique, db.getDocumentEngine(entry.bucketName()));
                    }
                    touchedDbs.add(db);
                }
            }
            case JettraRaftFrame.TYPE_DROP_DATABASE -> {
                server.dropDatabaseInternal(entry.databaseName(), false);
            }
            case JettraRaftFrame.TYPE_SYNC_USERS -> {
                if (entry.payload() != null && entry.payload().length > 0) {
                    server.getSecurityManager().importUsersSnapshotBytes(entry.payload(), false);
                }
            }
            case JettraRaftFrame.TYPE_DROP_INDEX -> {
                JettraDatabase db = server.getOrCreateDatabaseInternal(entry.databaseName(), false);
                if (db != null) {
                    db.getIndexManager().applyReplicatedDropIndex(entry.key());
                    touchedDbs.add(db);
                }
            }
            default -> {
                // Otros tipos de control no modifican storage dentro de un batch
            }
        }
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> parseDocumentPayloadToMap(String jsonStr, String id) {
        Map<String, Object> out = new java.util.LinkedHashMap<>();
        if (jsonStr != null && !jsonStr.isBlank()) {
            try {
                io.jettra.json.JettraJson parser = new io.jettra.json.JettraJson();
                Object parsed = parser.parse(jsonStr.trim());
                if (parsed instanceof io.jettra.json.JsonObject jo && jo.getMap() != null) {
                    jo.getMap().forEach((k, v) -> out.put(String.valueOf(k), v));
                } else if (parsed instanceof Map<?, ?> m) {
                    m.forEach((k, v) -> out.put(String.valueOf(k), v));
                } else {
                    Map<String, Object> legacy = parser.fromJson(jsonStr, Map.class);
                    if (legacy != null) {
                        out.putAll(legacy);
                    }
                }
            } catch (Exception ignored) {
                try {
                    Map<String, Object> legacy = new io.jettra.json.JettraJson().fromJson(jsonStr, Map.class);
                    if (legacy != null) {
                        out.putAll(legacy);
                    }
                } catch (Exception ignored2) {}
            }
        }
        if (id != null && !id.isBlank()) {
            out.putIfAbsent("_id", id.trim());
        }
        return out;
    }
}
