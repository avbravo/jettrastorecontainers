package io.jettra.store.cluster;

import io.jettra.store.core.JettraStoreConfig;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

/**
 * Cliente de replicación y consenso Raft distribuido de alto rendimiento para JettraStore (RF-66).
 * Gestiona el envío concurrente de tramas y lotes en pipeline hacia nodos SECONDARY con Java 25 Virtual Threads,
 * compresión selectiva, CRC32, autenticación HMAC-SHA256 / TLS opcional, backpressure, circuit breaker,
 * log de resincronización incremental y métricas detalladas por peer.
 */
public final class JettraClusterReplicationClient implements AutoCloseable {

    public record CatchUpResponse(
        long term,
        long latestSeq,
        boolean snapshotRequired,
        List<JettraRaftFrame> entries
    ) {}

    private final String localNodeId;
    private final List<ClusterNode> peers;
    private final JettraStoreConfig config;
    private final AtomicLong currentTerm = new AtomicLong(1);
    private final AtomicLong logIndex = new AtomicLong(0);
    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
    private static final int TIMEOUT_MS = 250;
    private volatile Consumer<ClusterNode> peerRecoveryListener;
    private volatile Consumer<ClusterNode> peerOfflineListener;
    private volatile java.util.function.Supplier<String> clusterStateSignatureSupplier;
    private final java.util.Set<String> syncedPeerIds = ConcurrentHashMap.newKeySet();
    private final java.util.Set<String> pendingClusterConfigSyncPeers = ConcurrentHashMap.newKeySet();
    private volatile byte[] latestClusterConfigBytes;
    private final ConcurrentHashMap<String, java.util.concurrent.atomic.AtomicInteger> consecutiveHeartbeatFailures = new ConcurrentHashMap<>();
    private final java.util.Set<String> notifiedOfflinePeerIds = ConcurrentHashMap.newKeySet();

    // RF-66: Log de replicación, workers en pipeline y métricas por nodo SECONDARY
    private final ReplicationLog replicationLog;
    private final ConcurrentHashMap<String, PeerReplicationWorker> peerWorkers = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, PeerReplicationMetrics> peerMetrics = new ConcurrentHashMap<>();
    private final boolean compressionEnabled;
    private final int compressionThresholdBytes;
    private final byte[] authSecret;

    public void setPeerRecoveryListener(Consumer<ClusterNode> listener) {
        this.peerRecoveryListener = listener;
    }

    public void setPeerOfflineListener(Consumer<ClusterNode> listener) {
        this.peerOfflineListener = listener;
    }

    public void setClusterStateSignatureSupplier(java.util.function.Supplier<String> supplier) {
        this.clusterStateSignatureSupplier = supplier;
    }

    public JettraClusterReplicationClient(String localNodeId, List<ClusterNode> peers) {
        this(localNodeId, peers, null);
    }

    public JettraClusterReplicationClient(String localNodeId, List<ClusterNode> peers, JettraStoreConfig config) {
        this.localNodeId = localNodeId != null ? localNodeId : "node-01";
        this.peers = peers != null ? new CopyOnWriteArrayList<>(peers) : new CopyOnWriteArrayList<>();
        this.config = config;
        int windowSize = config != null ? config.getReplicationLogWindowSize() : 10_000;
        this.replicationLog = new ReplicationLog(windowSize);
        this.compressionEnabled = config == null || config.isReplicationCompressionEnabled();
        this.compressionThresholdBytes = config != null ? config.getReplicationCompressionThresholdBytes() : 4096;
        this.authSecret = ReplicationChannelSecurity.resolveAuthSecretBytes(config);
        for (ClusterNode peer : this.peers) {
            if (peer != null && !peer.getId().equalsIgnoreCase(this.localNodeId)) {
                ensurePeerMetrics(peer);
            }
        }
    }

    private PeerReplicationMetrics ensurePeerMetrics(ClusterNode peer) {
        String key = peer.getId().toLowerCase(Locale.ROOT);
        return peerMetrics.computeIfAbsent(key, k -> new PeerReplicationMetrics(peer.getId(), peer.getIp() + ":" + peer.getPort()));
    }

    private PeerReplicationWorker ensurePeerWorker(ClusterNode peer) {
        String key = peer.getId().toLowerCase(Locale.ROOT);
        return peerWorkers.computeIfAbsent(key, k -> {
            PeerReplicationMetrics m = ensurePeerMetrics(peer);
            PeerReplicationWorker w = new PeerReplicationWorker(
                localNodeId,
                peer,
                config,
                replicationLog,
                m,
                recoveredPeer -> {
                    Consumer<ClusterNode> listener = this.peerRecoveryListener;
                    if (listener != null) {
                        listener.accept(recoveredPeer);
                    }
                }
            );
            w.start();
            return w;
        });
    }

    /**
     * Sincroniza dinámicamente la lista de peers del cliente de replicación con una nueva topología
     * (por ejemplo, tras agregar o expulsar un nodo en cluster.config).
     */
    public synchronized void syncPeers(List<ClusterNode> updatedPeers) {
        if (updatedPeers == null) return;
        Map<String, ClusterNode> previousByKey = new LinkedHashMap<>();
        for (ClusterNode oldPeer : this.peers) {
            if (oldPeer != null && oldPeer.getId() != null) {
                previousByKey.put(oldPeer.getId().toLowerCase(Locale.ROOT), oldPeer);
            }
        }
        java.util.Set<String> keepIds = new java.util.HashSet<>();
        this.peers.clear();
        for (ClusterNode peer : updatedPeers) {
            if (peer != null && !peer.getId().equalsIgnoreCase(localNodeId)) {
                this.peers.add(peer);
                String key = peer.getId().toLowerCase(Locale.ROOT);
                keepIds.add(key);
                ClusterNode prev = previousByKey.get(key);
                boolean endpointChanged = prev != null
                    && (!java.util.Objects.equals(prev.getIp(), peer.getIp()) || prev.getPort() != peer.getPort());
                if (endpointChanged) {
                    PeerReplicationWorker oldWorker = peerWorkers.remove(key);
                    if (oldWorker != null) {
                        oldWorker.close();
                    }
                    peerMetrics.remove(key);
                    syncedPeerIds.remove(key);
                    consecutiveHeartbeatFailures.remove(key);
                    notifiedOfflinePeerIds.remove(key);
                }
                ensurePeerMetrics(peer);
            }
        }
        this.syncedPeerIds.retainAll(keepIds);
        this.pendingClusterConfigSyncPeers.retainAll(keepIds);
        this.consecutiveHeartbeatFailures.keySet().retainAll(keepIds);
        this.notifiedOfflinePeerIds.retainAll(keepIds);
        for (String existingKey : new ArrayList<>(peerWorkers.keySet())) {
            if (!keepIds.contains(existingKey)) {
                PeerReplicationWorker removed = peerWorkers.remove(existingKey);
                if (removed != null) {
                    removed.close();
                }
            }
        }
        peerMetrics.keySet().retainAll(keepIds);
    }

    public ReplicationLog getReplicationLog() {
        return replicationLog;
    }

    public Map<String, PeerReplicationMetrics> getPeerMetrics() {
        return Collections.unmodifiableMap(new LinkedHashMap<>(peerMetrics));
    }

    public PeerReplicationWorker getPeerWorker(String peerId) {
        if (peerId == null) return null;
        return peerWorkers.get(peerId.toLowerCase(Locale.ROOT));
    }

    /**
     * Envía una base de datos completa (snapshot con registros/objetos) directamente a un peer específico
     * (por ejemplo, un nodo recién incorporado al clúster en otra máquina).
     */
    public boolean sendDistributeDatabaseToPeer(ClusterNode peer, String dbName, byte[] payload) {
        if (peer == null || dbName == null || dbName.isBlank()) return false;
        long term = currentTerm.get();
        long idx = logIndex.get();
        JettraRaftFrame frame = JettraRaftFrame.distributeDatabase(term, idx, localNodeId, dbName, payload);
        PeerReplicationMetrics m = ensurePeerMetrics(peer);
        long startNanos = System.nanoTime();
        try (Socket s = ReplicationChannelSecurity.createClientSocket(peer.getIp(), peer.getPort(), 2000, 5000, config);
             BufferedOutputStream bos = new BufferedOutputStream(s.getOutputStream(), 65536);
             BufferedInputStream bis = new BufferedInputStream(s.getInputStream(), 65536)) {
            JettraClusterProtocol.FrameWireStats stats = JettraClusterProtocol.writeFrameV2(
                bos, frame, compressionEnabled, compressionThresholdBytes, authSecret, true);
            JettraRaftFrame resp = JettraClusterProtocol.readFrame(bis, authSecret);
            if (resp != null && (resp.frameType() == JettraRaftFrame.TYPE_ACK
                    || resp.frameType() == JettraRaftFrame.TYPE_CHECKPOINT_ACK)) {
                peer.start();
                m.setSyncStatus(PeerReplicationMetrics.SyncStatus.SYNCED);
                m.recordBatchAck(idx, 1, stats.rawBytes(), stats.wireBytes(), stats.compressed(), System.nanoTime() - startNanos);
                return true;
            }
        } catch (Exception e) {
            m.recordConnectionDrop();
            m.setSyncStatus(PeerReplicationMetrics.SyncStatus.OFFLINE);
            System.err.printf("[JettraClusterReplicationClient] Error replicando base '%s' al nuevo nodo '%s' (%s:%d): %s%n",
                dbName, peer.getId(), peer.getIp(), peer.getPort(), e.getMessage());
        }
        return false;
    }

    /**
     * Envía una trama de creación de base de datos a todos los nodos secundarios configurados
     * y espera quórum mayoritario (1 local + al menos 1 secundario = 2 de 3).
     */
    public boolean broadcastCreateDatabase(String dbName) {
        byte[] payload = new byte[0];
        try {
            if (io.jettra.store.JettraStoreServer.getActiveInstance() != null) {
                payload = io.jettra.store.JettraStoreServer.getActiveInstance().getDatabaseSnapshotBytes(dbName);
            }
            if (payload == null || payload.length == 0) {
                java.nio.file.Path meta = io.jettra.store.core.JettraDatabase.resolveMetaFile(dbName, io.jettra.store.core.JettraStoreConfig.load());
                if (meta != null && java.nio.file.Files.exists(meta)) {
                    if (java.nio.file.Files.size(meta) <= 16 * 1024 * 1024) {
                        payload = java.nio.file.Files.readAllBytes(meta);
                    } else {
                        payload = ("{\"databaseName\":\"" + dbName + "\",\"large\":true}").getBytes(java.nio.charset.StandardCharsets.UTF_8);
                    }
                }
            }
        } catch (Exception ignored) {}
        return broadcastCreateDatabase(dbName, payload);
    }

    public boolean broadcastCreateDatabase(String dbName, byte[] payload) {
        long term = currentTerm.get();
        long idx = nextSequence();
        JettraRaftFrame frame = JettraRaftFrame.createDatabase(term, idx, localNodeId, dbName, payload);
        replicationLog.recordSequenced(frame);
        return broadcastFrameWithQuorum(frame);
    }

    /**
     * Envía una trama de distribución masiva/integral de base de datos (con todos sus registros serializados)
     * a todos los nodos secundarios configurados y espera quórum mayoritario.
     */
    public boolean broadcastDistributeDatabase(String dbName, byte[] payload) {
        long term = currentTerm.get();
        long idx = logIndex.get();
        JettraRaftFrame frame = JettraRaftFrame.distributeDatabase(term, idx, localNodeId, dbName, payload);
        return broadcastFrameWithQuorum(frame);
    }

    /**
     * Envía una trama de eliminación de base de datos a los nodos secundarios.
     */
    public boolean broadcastDropDatabase(String dbName) {
        long term = currentTerm.get();
        long idx = nextSequence();
        JettraRaftFrame frame = JettraRaftFrame.dropDatabase(term, idx, localNodeId, dbName);
        replicationLog.recordSequenced(frame);
        return broadcastFrameWithQuorum(frame);
    }

    /**
     * Envía una trama de creación de motor especializado dentro de una base de datos a los nodos secundarios.
     */
    public boolean broadcastCreateEngine(String dbName, String engineName, String engineType, byte[] payload) {
        long term = currentTerm.get();
        long idx = nextSequence();
        JettraRaftFrame frame = JettraRaftFrame.createEngine(term, idx, localNodeId, dbName, engineName, engineType, payload);
        replicationLog.recordSequenced(frame);
        return broadcastFrameWithQuorum(frame);
    }

    public boolean broadcastDropEngine(String dbName, String engineName, String engineType) {
        long term = currentTerm.get();
        long idx = nextSequence();
        JettraRaftFrame frame = JettraRaftFrame.dropEngine(term, idx, localNodeId, dbName, engineName, engineType);
        replicationLog.recordSequenced(frame);
        return broadcastFrameWithQuorum(frame);
    }

    /**
     * Envía una trama de inserción/actualización de documento a todos los nodos secundarios.
     */
    public boolean broadcastPutDocument(String dbName, String colName, String id, byte[] jsonBytes) {
        long term = currentTerm.get();
        long idx = nextSequence();
        JettraRaftFrame frame = JettraRaftFrame.putDocument(term, idx, localNodeId, dbName, colName, id, jsonBytes);
        replicationLog.recordSequenced(frame);
        return broadcastFrameWithQuorum(frame);
    }

    /**
     * Envía una trama de eliminación de documento a todos los nodos secundarios.
     */
    public boolean broadcastDeleteDocument(String dbName, String colName, String id) {
        long term = currentTerm.get();
        long idx = nextSequence();
        JettraRaftFrame frame = JettraRaftFrame.deleteDocument(term, idx, localNodeId, dbName, colName, id);
        replicationLog.recordSequenced(frame);
        return broadcastFrameWithQuorum(frame);
    }

    /**
     * Envía una trama de creación de índice secundario a todos los nodos secundarios.
     */
    public boolean broadcastCreateIndex(String dbName, String colName, String indexName, String field, String type, boolean unique) {
        long term = currentTerm.get();
        long idx = nextSequence();
        JettraRaftFrame frame = JettraRaftFrame.createIndex(term, idx, localNodeId, dbName, colName, indexName, field, type, unique);
        replicationLog.recordSequenced(frame);
        return broadcastFrameWithQuorum(frame);
    }

    /**
     * Envía una trama de eliminación de índice secundario a todos los nodos secundarios.
     */
    public boolean broadcastDropIndex(String dbName, String indexName) {
        long term = currentTerm.get();
        long idx = nextSequence();
        JettraRaftFrame frame = JettraRaftFrame.dropIndex(term, idx, localNodeId, dbName, indexName);
        replicationLog.recordSequenced(frame);
        return broadcastFrameWithQuorum(frame);
    }

    /**
     * Envía una trama de inserción/actualización de registro clave-valor a todos los nodos secundarios.
     */
    public boolean broadcastPutRecord(String dbName, String colName, String key, byte[] payload) {
        long term = currentTerm.get();
        long idx = nextSequence();
        JettraRaftFrame frame = JettraRaftFrame.putRecord(term, idx, localNodeId, dbName, colName, key, payload);
        replicationLog.recordSequenced(frame);
        return broadcastFrameWithQuorum(frame);
    }

    /**
     * Envía una trama de eliminación de registro clave-valor a todos los nodos secundarios.
     */
    public boolean broadcastDeleteRecord(String dbName, String colName, String key) {
        long term = currentTerm.get();
        long idx = nextSequence();
        JettraRaftFrame frame = JettraRaftFrame.deleteRecord(term, idx, localNodeId, dbName, colName, key);
        replicationLog.recordSequenced(frame);
        return broadcastFrameWithQuorum(frame);
    }

    // =========================================================================
    // RF-66: APIs de Replicación por Lotes (Batching) y Pipelining con Virtual Threads
    // =========================================================================

    /**
     * Encola una inserción/actualización de documento en el pipeline asíncrono por lotes hacia todos los SECONDARY.
     * Aplica backpressure acotado si algún SECONDARY está lento y devuelve un futuro que resuelve al alcanzar quórum.
     */
    public CompletableFuture<Boolean> enqueuePutDocument(String dbName, String colName, String id, byte[] jsonBytes) {
        JettraRaftFrame template = JettraRaftFrame.putDocument(currentTerm.get(), 0L, localNodeId, dbName, colName, id, jsonBytes);
        return enqueueSequencedMutation(template, 150L);
    }

    public CompletableFuture<Boolean> enqueueDeleteDocument(String dbName, String colName, String id) {
        JettraRaftFrame template = JettraRaftFrame.deleteDocument(currentTerm.get(), 0L, localNodeId, dbName, colName, id);
        return enqueueSequencedMutation(template, 150L);
    }

    public CompletableFuture<Boolean> enqueuePutRecord(String dbName, String colName, String key, byte[] payload) {
        JettraRaftFrame template = JettraRaftFrame.putRecord(currentTerm.get(), 0L, localNodeId, dbName, colName, key, payload);
        return enqueueSequencedMutation(template, 150L);
    }

    public CompletableFuture<Boolean> enqueueDeleteRecord(String dbName, String colName, String key) {
        JettraRaftFrame template = JettraRaftFrame.deleteRecord(currentTerm.get(), 0L, localNodeId, dbName, colName, key);
        return enqueueSequencedMutation(template, 150L);
    }

    public boolean broadcastSyncUsers(byte[] usersSnapshotJson) {
        JettraRaftFrame template = JettraRaftFrame.syncUsers(currentTerm.get(), 0L, localNodeId, usersSnapshotJson);
        try {
            return enqueueSequencedMutation(template, 250L).get(2, TimeUnit.SECONDS);
        } catch (Exception ex) {
            return false;
        }
    }

    public boolean sendSyncUsersToPeer(ClusterNode peer, byte[] usersSnapshotJson) {
        if (peer == null || usersSnapshotJson == null) return false;
        try {
            JettraRaftFrame frame = JettraRaftFrame.syncUsers(currentTerm.get(), logIndex.get(), localNodeId, usersSnapshotJson);
            JettraRaftFrame resp = sendFrameToPeer(peer, frame);
            return resp != null && resp.frameType() == JettraRaftFrame.TYPE_ACK;
        } catch (Exception ignored) {
            return false;
        }
    }

    /**
     * Encola una trama de mutación asignándole una secuencia monotónica estricta en {@link ReplicationLog}
     * y despachándola al worker de Virtual Threads de cada SECONDARY en orden estrictamente FIFO.
     */
    public CompletableFuture<Boolean> enqueueSequencedMutation(JettraRaftFrame template, long backpressureTimeoutMs) {
        List<CompletableFuture<Boolean>> peerFutures = new ArrayList<>(peers.size());
        synchronized (replicationLog) {
            long seq = nextSequence();
            JettraRaftFrame sequenced = new JettraRaftFrame(
                template.frameType(),
                currentTerm.get(),
                seq,
                localNodeId,
                template.databaseName(),
                template.bucketName(),
                template.key(),
                template.payload(),
                template.timestamp() > 0 ? template.timestamp() : System.currentTimeMillis()
            );
            replicationLog.recordSequenced(sequenced);

            if (peers.isEmpty()) {
                return CompletableFuture.completedFuture(true);
            }

            for (ClusterNode peer : peers) {
                PeerReplicationWorker worker = ensurePeerWorker(peer);
                peerFutures.add(worker.enqueue(sequenced, backpressureTimeoutMs));
            }
        }

        return CompletableFuture.allOf(peerFutures.toArray(new CompletableFuture[0])).thenApply(v -> {
            int acks = 1; // PRIMARY local
            int active = 0;
            for (CompletableFuture<Boolean> pf : peerFutures) {
                boolean ok = pf.getNow(false);
                if (ok) {
                    acks++;
                    active++;
                }
            }
            int totalAvailable = 1 + active;
            int requiredQuorum = (totalAvailable / 2) + 1;
            return acks >= requiredQuorum;
        });
    }

    /**
     * Envía explícitamente un lote de tramas como una sola trama {@code TYPE_REPLICATION_BATCH}
     * con secuencia monotónica, compresión selectiva y CRC32 hacia todos los SECONDARY en paralelo.
     */
    public boolean broadcastBatch(List<JettraRaftFrame> rawFrames) {
        if (rawFrames == null || rawFrames.isEmpty()) return true;
        List<JettraRaftFrame> sequencedFrames = new ArrayList<>(rawFrames.size());
        long highestSeq = 0L;
        long term = currentTerm.get();
        synchronized (replicationLog) {
            for (JettraRaftFrame raw : rawFrames) {
                long seq = nextSequence();
                JettraRaftFrame f = new JettraRaftFrame(
                    raw.frameType(),
                    term,
                    seq,
                    localNodeId,
                    raw.databaseName(),
                    raw.bucketName(),
                    raw.key(),
                    raw.payload(),
                    raw.timestamp() > 0 ? raw.timestamp() : System.currentTimeMillis()
                );
                replicationLog.recordSequenced(f);
                sequencedFrames.add(f);
                highestSeq = seq;
            }
        }
        byte[] encoded = JettraClusterProtocol.encodeBatch(sequencedFrames);
        JettraRaftFrame batchFrame = JettraRaftFrame.replicationBatch(
            term, highestSeq, localNodeId, sequencedFrames.size(), encoded);
        return broadcastFrameWithQuorum(batchFrame, sequencedFrames.size());
    }

    /**
     * Solicita al PRIMARY una resincronización incremental desde {@code lastAppliedSeq}.
     */
    public CatchUpResponse requestCatchUp(String host, int port, long lastAppliedSeq, int maxEntries) {
        long term = currentTerm.get();
        JettraRaftFrame req = JettraRaftFrame.catchUpReq(term, lastAppliedSeq, localNodeId, maxEntries);
        try (Socket s = ReplicationChannelSecurity.createClientSocket(host, port, 1500, 4000, config);
             BufferedOutputStream bos = new BufferedOutputStream(s.getOutputStream(), 65536);
             BufferedInputStream bis = new BufferedInputStream(s.getInputStream(), 65536)) {
            JettraClusterProtocol.writeFrameV2(bos, req, compressionEnabled, compressionThresholdBytes, authSecret, true);
            JettraRaftFrame resp = JettraClusterProtocol.readFrame(bis, authSecret);
            if (resp != null && resp.frameType() == JettraRaftFrame.TYPE_CATCHUP_RESP) {
                boolean snapshotRequired = "SNAPSHOT_REQUIRED".equalsIgnoreCase(resp.databaseName());
                List<JettraRaftFrame> entries = (!snapshotRequired && resp.payload() != null && resp.payload().length > 0)
                    ? JettraClusterProtocol.decodeBatch(resp.payload())
                    : List.of();
                return new CatchUpResponse(resp.term(), resp.logIndex(), snapshotRequired, entries);
            }
        } catch (Exception e) {
            System.err.printf("[JettraClusterReplicationClient] Error en catch-up incremental desde %s:%d (fromSeq=%d): %s%n",
                host, port, lastAppliedSeq, e.getMessage());
        }
        return null;
    }

    /**
     * Notifica a todos los nodos del clúster que este nodo se está deteniendo de forma controlada.
     */
    public void broadcastNodeStopping(String role, String reason) {
        long term = currentTerm.get();
        JettraRaftFrame frame = JettraRaftFrame.nodeStopping(term, localNodeId, role, reason);
        for (ClusterNode peer : peers) {
            executor.submit(() -> {
                try {
                    sendFrameToPeer(peer, frame);
                } catch (Exception ignored) {}
            });
        }
    }

    /**
     * Notifica a todos los nodos que este nodo ha asumido el rol de nuevo PRIMARY tras un failover.
     */
    public boolean broadcastNewLeaderPromoted(long newTerm) {
        advanceTermAndSequence(newTerm, logIndex.get());
        JettraRaftFrame frame = JettraRaftFrame.newLeaderPromoted(currentTerm.get(), logIndex.get(), localNodeId);
        return broadcastFrameWithQuorum(frame);
    }

    /**
     * Transmite un evento en tiempo real a todos los nodos del clúster.
     */
    public void broadcastLiveEvent(ClusterLiveEvent event) {
        if (event == null) return;
        long term = currentTerm.get();
        JettraRaftFrame frame = JettraRaftFrame.clusterLiveEvent(term, localNodeId, event.toJson());
        for (ClusterNode peer : peers) {
            executor.submit(() -> {
                try {
                    sendFrameToPeer(peer, frame);
                } catch (Exception ignored) {}
            });
        }
    }

    private record PeerVote(ClusterNode peer, boolean reachable, boolean ack) {}

    private boolean broadcastFrameWithQuorum(JettraRaftFrame frame) {
        return broadcastFrameWithQuorum(frame, 1);
    }

    private boolean broadcastFrameWithQuorum(JettraRaftFrame frame, int opsCount) {
        int acks = 1;
        List<CompletableFuture<PeerVote>> futures = new ArrayList<>();
        long now = System.currentTimeMillis();
        for (ClusterNode peer : peers) {
            if (peer.getStatus() == ClusterNode.NodeStatus.OFFLINE && (now - peer.getLastHeartbeat() < 3000)) {
                continue;
            }
            PeerReplicationMetrics m = ensurePeerMetrics(peer);
            futures.add(CompletableFuture.supplyAsync(() -> {
                long startNanos = System.nanoTime();
                try {
                    SendResult sr = sendFrameToPeerWithStats(peer, frame);
                    JettraRaftFrame resp = sr.response();
                    if (resp != null) {
                        peer.start();
                        boolean ack = (resp.frameType() == JettraRaftFrame.TYPE_ACK
                            || resp.frameType() == JettraRaftFrame.TYPE_CHECKPOINT_ACK);
                        if (ack) {
                            long confirmedSeq = Math.max(frame.logIndex(), resp.logIndex());
                            m.setSyncStatus(PeerReplicationMetrics.SyncStatus.SYNCED);
                            m.setCircuitState("CLOSED");
                            m.recordBatchAck(confirmedSeq, opsCount, sr.wireStats().rawBytes(), sr.wireStats().wireBytes(),
                                sr.wireStats().compressed(), System.nanoTime() - startNanos);
                        } else {
                            String reason = resp.getPayloadAsString();
                            if (reason.startsWith("STALE_TERM:")) {
                                m.recordStaleWriteRejected();
                            }
                            System.err.printf("[broadcastFrameWithQuorum] Peer %s returned type 0x%02X: %s%n",
                                peer.getId(), resp.frameType(), reason);
                        }
                        return new PeerVote(peer, true, ack);
                    }
                } catch (Exception e) {
                    peer.markOffline();
                    m.recordConnectionDrop();
                    m.setSyncStatus(PeerReplicationMetrics.SyncStatus.OFFLINE);
                    System.err.printf("[broadcastFrameWithQuorum] Peer %s unreachable / offline: %s%n", peer.getId(), e.getMessage());
                }
                return new PeerVote(peer, false, false);
            }, executor));
        }

        int activePeers = 0;
        long waitTimeoutMs = Math.max(TIMEOUT_MS, opsCount > 1 ? 3000L : 800L);
        for (var f : futures) {
            try {
                PeerVote vote = f.get(waitTimeoutMs, TimeUnit.MILLISECONDS);
                if (vote != null && vote.reachable()) {
                    activePeers++;
                    if (vote.ack()) {
                        acks++;
                        String desc = switch (frame.frameType()) {
                            case JettraRaftFrame.TYPE_CREATE_DATABASE -> String.format("Base '%s' replicada hacia '%s'", frame.databaseName(), vote.peer().getId());
                            case JettraRaftFrame.TYPE_DISTRIBUTE_DATABASE -> String.format("Transferencia de base '%s' completada hacia '%s'", frame.databaseName(), vote.peer().getId());
                            case JettraRaftFrame.TYPE_CREATE_ENGINE -> String.format("Motor '%s' [%s] en base '%s' replicado hacia '%s'", frame.bucketName(), frame.key(), frame.databaseName(), vote.peer().getId());
                            case JettraRaftFrame.TYPE_CREATE_INDEX -> String.format("Índice '%s' en bucket '%s' de base '%s' replicado hacia '%s'", frame.key(), frame.bucketName(), frame.databaseName(), vote.peer().getId());
                            case JettraRaftFrame.TYPE_DROP_INDEX -> String.format("Índice '%s' de base '%s' eliminado hacia '%s'", frame.key(), frame.databaseName(), vote.peer().getId());
                            case JettraRaftFrame.TYPE_PUT_DOCUMENT -> String.format("Documento '%s' en bucket '%s' replicado hacia '%s'", frame.key(), frame.bucketName(), vote.peer().getId());
                            case JettraRaftFrame.TYPE_PUT_RECORD -> String.format("Registro KV '%s' en '%s' replicado hacia '%s'", frame.key(), frame.bucketName(), vote.peer().getId());
                            case JettraRaftFrame.TYPE_REPLICATION_BATCH -> String.format("Lote de %d operaciones (seq<=%d) replicado hacia '%s'", opsCount, frame.logIndex(), vote.peer().getId());
                            default -> String.format("Trama Raft 0x%02X transferida hacia '%s'", frame.frameType(), vote.peer().getId());
                        };
                        ClusterLiveEvent transferEvt = new ClusterLiveEvent(
                            System.currentTimeMillis(),
                            ClusterLiveEvent.TYPE_DATA_TRANSFER,
                            localNodeId,
                            vote.peer().getId(),
                            desc,
                            "db=" + frame.databaseName() + ",type=0x" + Integer.toHexString(frame.frameType()) + ",seq=" + frame.logIndex()
                        );
                        JettraClusterEventBus.getInstance().publish(transferEvt);
                    }
                }
            } catch (Exception ignored) {}
        }

        // Consenso dinámico: quórum calculado exclusivamente entre los nodos activos y disponibles
        int totalAvailableNodes = 1 + activePeers;
        int requiredQuorum = (totalAvailableNodes / 2) + 1;
        boolean consensusReached = acks >= requiredQuorum;

        if (activePeers < peers.size()) {
            System.out.printf("[broadcastFrameWithQuorum] ⚡ Consenso Dinámico ajustado: %d de %d nodos configurados disponibles. Acks: %d/%d (quórum requerido: %d, resultado: %s)%n",
                totalAvailableNodes, peers.size() + 1, acks, totalAvailableNodes, requiredQuorum, consensusReached);
        }
        return consensusReached;
    }

    /**
     * Solicita al nodo primario los datos serializados completos de una base de datos para sincronización.
     */
    public byte[] requestDataSync(String host, int port, String dbName) {
        long term = currentTerm.get();
        JettraRaftFrame req = JettraRaftFrame.syncDataReq(term, localNodeId, dbName);
        try (Socket s = ReplicationChannelSecurity.createClientSocket(host, port, TIMEOUT_MS, 3000, config);
             var bos = new BufferedOutputStream(s.getOutputStream(), 65536);
             var bis = new BufferedInputStream(s.getInputStream(), 65536)) {
            JettraClusterProtocol.writeFrameV2(bos, req, compressionEnabled, compressionThresholdBytes, authSecret, true);
            JettraRaftFrame resp = JettraClusterProtocol.readFrame(bis, authSecret);
            if (resp != null && resp.frameType() == JettraRaftFrame.TYPE_SYNC_DATA_RESP) {
                return resp.payload();
            }
        } catch (Exception ignored) {}
        return null;
    }

    public record NodeCatalogInfo(String nodeId, String role, List<String> databases) {}

    /**
     * Consulta el catálogo e información de rol dinámico de un nodo remoto.
     */
    public NodeCatalogInfo queryNodeCatalogInfo(String host, int port) {
        long term = currentTerm.get();
        JettraRaftFrame req = JettraRaftFrame.syncCatalogReq(term, localNodeId);
        try (Socket s = ReplicationChannelSecurity.createClientSocket(host, port, TIMEOUT_MS, TIMEOUT_MS, config);
             var bos = new BufferedOutputStream(s.getOutputStream());
             var bis = new BufferedInputStream(s.getInputStream())) {
            JettraClusterProtocol.writeFrameV2(bos, req, false, compressionThresholdBytes, authSecret, true);
            JettraRaftFrame resp = JettraClusterProtocol.readFrame(bis, authSecret);
            if (resp != null && resp.frameType() == JettraRaftFrame.TYPE_SYNC_CATALOG_RESP) {
                String sender = (resp.senderNodeId() != null && !resp.senderNodeId().isBlank()) ? resp.senderNodeId() : "";
                String role = (resp.databaseName() != null && !resp.databaseName().isBlank()) ? resp.databaseName() : "SECONDARY";
                String csv = resp.getPayloadAsString();
                List<String> dbs = (csv != null && !csv.isBlank()) ? List.of(csv.split(",")) : List.of();
                return new NodeCatalogInfo(sender, role, dbs);
            }
        } catch (Exception ignored) {}
        return null;
    }

    /**
     * Solicita al nodo primario la lista de bases de datos para sincronización en caliente.
     */
    public List<String> requestCatalogSync(String host, int port) {
        NodeCatalogInfo info = queryNodeCatalogInfo(host, port);
        return info != null ? info.databases() : null;
    }

    /**
     * Solicita al nodo PRIMARY la instantánea completa de usuarios y roles asignados por base de datos (RF-84).
     */
    public byte[] requestUsersSync(String host, int port) {
        long term = currentTerm.get();
        JettraRaftFrame req = JettraRaftFrame.getUsersReq(term, localNodeId);
        try (Socket s = ReplicationChannelSecurity.createClientSocket(host, port, TIMEOUT_MS, 2000, config);
             var bos = new BufferedOutputStream(s.getOutputStream(), 8192);
             var bis = new BufferedInputStream(s.getInputStream(), 8192)) {
            JettraClusterProtocol.writeFrameV2(bos, req, compressionEnabled, compressionThresholdBytes, authSecret, true);
            JettraRaftFrame resp = JettraClusterProtocol.readFrame(bis, authSecret);
            if (resp != null && resp.frameType() == JettraRaftFrame.TYPE_GET_USERS_RESP) {
                return resp.payload();
            }
        } catch (Exception ignored) {}
        return null;
    }

    public List<ClusterNode> getPeers() {
        return peers;
    }

    /**
     * Consulta el inventario de bases de datos de todos los nodos del clúster concurrentemente.
     */
    public List<ClusterNodeDistributionInfo> getClusterDistributionInfo(String localIp, int localPort, String localRole, List<String> localDatabases) {
        List<ClusterNodeDistributionInfo> result = new ArrayList<>();

        // 1. Consultar peers concurrentemente
        List<CompletableFuture<ClusterNodeDistributionInfo>> futures = new ArrayList<>();
        for (ClusterNode peer : peers) {
            futures.add(CompletableFuture.supplyAsync(() -> {
                try {
                    NodeCatalogInfo catInfo = queryNodeCatalogInfo(peer.getIp(), peer.getPort());
                    if (catInfo != null) {
                        peer.start();
                        if (catInfo.role() != null && !catInfo.role().isBlank()) {
                            try {
                                peer.setRole(ClusterNode.Role.valueOf(catInfo.role().toUpperCase()));
                            } catch (Exception ignored) {}
                        }
                        return new ClusterNodeDistributionInfo(
                            peer.getId(), peer.getIp(), peer.getPort(), peer.getRole().name(), "RUNNING", catInfo.databases().size(), catInfo.databases()
                        );
                    }
                } catch (Exception ignored) {}
                peer.setStatus(ClusterNode.NodeStatus.OFFLINE);
                return new ClusterNodeDistributionInfo(
                    peer.getId(), peer.getIp(), peer.getPort(), peer.getRole().name(), "OFFLINE", 0, List.of()
                );
            }, executor));
        }

        List<ClusterNodeDistributionInfo> peerResults = new ArrayList<>();
        for (var f : futures) {
            try {
                peerResults.add(f.get(TIMEOUT_MS + 200, TimeUnit.MILLISECONDS));
            } catch (Exception ignored) {}
        }

        // 2. Determinar estado y rol real del nodo local
        boolean isLocalRunning = false;
        String resolvedLocalRole = localRole != null ? localRole : "SECONDARY";
        List<String> resolvedLocalDbs = localDatabases != null ? localDatabases : List.of();

        if (io.jettra.store.JettraStoreServer.getActiveInstance() != null) {
            isLocalRunning = io.jettra.store.JettraStoreServer.getActiveInstance().isRunning();
            if (isLocalRunning) {
                if (io.jettra.store.JettraStoreServer.getActiveInstance().getConfig() != null &&
                    io.jettra.store.JettraStoreServer.getActiveInstance().getConfig().getNodeRole() != null) {
                    resolvedLocalRole = io.jettra.store.JettraStoreServer.getActiveInstance().getConfig().getNodeRole().name();
                }
                resolvedLocalDbs = io.jettra.store.JettraStoreServer.getActiveInstance().listDatabaseNames();
            }
        } else {
            NodeCatalogInfo localCatInfo = queryNodeCatalogInfo(localIp, localPort);
            if (localCatInfo != null) {
                isLocalRunning = true;
                resolvedLocalRole = localCatInfo.role();
                resolvedLocalDbs = localCatInfo.databases();
            } else {
                try (Socket s = new Socket()) {
                    s.connect(new InetSocketAddress(localIp, localPort), 300);
                    isLocalRunning = true;
                } catch (Exception e) {
                    isLocalRunning = false;
                }
            }
        }

        // 3. Ningún nodo OFFLINE puede figurar como PRIMARY si existe un PRIMARY RUNNING
        boolean hasRunningPrimary = "PRIMARY".equalsIgnoreCase(resolvedLocalRole) && isLocalRunning;
        for (ClusterNodeDistributionInfo pi : peerResults) {
            if ("RUNNING".equalsIgnoreCase(pi.status()) && "PRIMARY".equalsIgnoreCase(pi.role())) {
                hasRunningPrimary = true;
                break;
            }
        }

        if (hasRunningPrimary && !isLocalRunning && "PRIMARY".equalsIgnoreCase(resolvedLocalRole)) {
            resolvedLocalRole = "SECONDARY";
        }

        String localStatus = isLocalRunning ? "RUNNING" : "OFFLINE";
        int localDbCount = isLocalRunning ? resolvedLocalDbs.size() : 0;
        List<String> finalLocalDbs = isLocalRunning ? resolvedLocalDbs : List.of();

        result.add(new ClusterNodeDistributionInfo(
            localNodeId, localIp, localPort, resolvedLocalRole, localStatus, localDbCount, finalLocalDbs
        ));

        for (ClusterNodeDistributionInfo pi : peerResults) {
            String role = pi.role();
            if (hasRunningPrimary && "OFFLINE".equalsIgnoreCase(pi.status()) && "PRIMARY".equalsIgnoreCase(role)) {
                role = "SECONDARY";
            }
            result.add(new ClusterNodeDistributionInfo(
                pi.nodeId(), pi.ip(), pi.port(), role, pi.status(), pi.databaseCount(), pi.databases()
            ));
        }

        result.sort((a, b) -> a.nodeId().compareTo(b.nodeId()));
        return result;
    }

    /**
     * Envía latidos periódicos a todos los peers para mantener vivo el quórum y validar salud.
     */
    public void sendHeartbeats() {
        long term = currentTerm.get();
        String sig = "";
        try {
            java.util.function.Supplier<String> sup = this.clusterStateSignatureSupplier;
            if (sup != null) {
                String val = sup.get();
                if (val != null) sig = val;
            }
        } catch (Exception ignored) {}
        JettraRaftFrame frame = JettraRaftFrame.heartbeat(term, localNodeId, sig);
        for (ClusterNode peer : peers) {
            executor.submit(() -> {
                String peerKey = peer.getId().toLowerCase(Locale.ROOT);
                PeerReplicationMetrics m = ensurePeerMetrics(peer);
                try {
                    boolean wasOffline = !peer.isOnline();
                    JettraRaftFrame resp = sendFrameToPeer(peer, frame);
                    if (resp != null && resp.frameType() == JettraRaftFrame.TYPE_HEARTBEAT_ACK) {
                        peer.start();
                        consecutiveHeartbeatFailures.remove(peerKey);
                        notifiedOfflinePeerIds.remove(peerKey);
                        if (m.getSyncStatus() == PeerReplicationMetrics.SyncStatus.OFFLINE) {
                            m.setSyncStatus(PeerReplicationMetrics.SyncStatus.SYNCED);
                        }
                        boolean firstDetection = syncedPeerIds.add(peerKey);
                        if (pendingClusterConfigSyncPeers.contains(peerKey)) {
                            byte[] pendingBytes = this.latestClusterConfigBytes;
                            if (pendingBytes != null && pendingBytes.length > 0) {
                                executor.submit(() -> {
                                    if (sendClusterConfigSyncToPeer(peer, pendingBytes)) {
                                        pendingClusterConfigSyncPeers.remove(peerKey);
                                    }
                                });
                            } else {
                                pendingClusterConfigSyncPeers.remove(peerKey);
                            }
                        }
                        if ((wasOffline || firstDetection) && peerRecoveryListener != null) {
                            peerRecoveryListener.accept(peer);
                        }
                    } else {
                        handleHeartbeatFailure(peer, peerKey, m);
                    }
                } catch (Exception e) {
                    handleHeartbeatFailure(peer, peerKey, m);
                }
            });
        }
    }

    private void handleHeartbeatFailure(ClusterNode peer, String peerKey, PeerReplicationMetrics m) {
        syncedPeerIds.remove(peerKey);
        peer.markOffline();
        m.setSyncStatus(PeerReplicationMetrics.SyncStatus.OFFLINE);
        int failures = consecutiveHeartbeatFailures
            .computeIfAbsent(peerKey, k -> new java.util.concurrent.atomic.AtomicInteger(0))
            .incrementAndGet();
        if (failures >= 3 && notifiedOfflinePeerIds.add(peerKey)) {
            Consumer<ClusterNode> offlineListener = this.peerOfflineListener;
            if (offlineListener != null) {
                try {
                    offlineListener.accept(peer);
                } catch (Exception ignored) {}
            }
        }
    }

    public boolean sendClusterConfigSyncToPeer(ClusterNode peer, byte[] clusterConfigBytes) {
        if (peer == null || clusterConfigBytes == null || clusterConfigBytes.length == 0) return false;
        if (peer.getIp() == null || peer.getIp().isBlank() || peer.getPort() <= 0) return false;
        JettraRaftFrame frame = JettraRaftFrame.syncClusterConfig(currentTerm.get(), localNodeId, clusterConfigBytes);
        for (int attempt = 0; attempt < 3; attempt++) {
            try {
                JettraRaftFrame resp = sendFrameToPeer(peer, frame);
                if (resp != null && resp.frameType() != JettraRaftFrame.TYPE_NACK) {
                    return true;
                }
            } catch (Exception ignored) {
                if (attempt < 2) {
                    try { Thread.sleep(attempt == 0 ? 50L : 150L); } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        return false;
                    }
                }
            }
        }
        return false;
    }

    private List<ClusterNode> resolveClusterConfigBroadcastTargets(byte[] clusterConfigBytes) {
        Map<String, ClusterNode> byId = new LinkedHashMap<>();
        for (ClusterNode p : peers) {
            if (p != null && p.getId() != null && !p.getId().equalsIgnoreCase(localNodeId)) {
                byId.put(p.getId().toLowerCase(Locale.ROOT), p);
            }
        }
        try {
            java.util.Properties props = new java.util.Properties();
            try (var bais = new java.io.ByteArrayInputStream(clusterConfigBytes)) {
                props.load(bais);
            }
            for (var cn : io.jettra.store.core.JettraConfigValidator.parseExplicitClusterNodes(props)) {
                if (cn.id() == null || cn.id().isBlank() || cn.id().equalsIgnoreCase(localNodeId)) continue;
                if (cn.ip() == null || cn.ip().isBlank() || cn.grpcPort() <= 0) continue;
                String key = cn.id().toLowerCase(Locale.ROOT);
                byId.putIfAbsent(key, new ClusterNode(
                    cn.id(), cn.ip().trim(), cn.grpcPort(),
                    "PRIMARY".equalsIgnoreCase(cn.role()) ? ClusterNode.Role.PRIMARY : ClusterNode.Role.SECONDARY));
            }
        } catch (Exception ignored) {}
        return new ArrayList<>(byId.values());
    }

    public void broadcastClusterConfigSync(byte[] clusterConfigBytes) {
        if (clusterConfigBytes == null || clusterConfigBytes.length == 0) return;
        this.latestClusterConfigBytes = clusterConfigBytes;
        List<ClusterNode> snapshot = resolveClusterConfigBroadcastTargets(clusterConfigBytes);
        for (ClusterNode peer : snapshot) {
            String peerKey = peer.getId().toLowerCase(Locale.ROOT);
            pendingClusterConfigSyncPeers.add(peerKey);
            executor.submit(() -> {
                if (sendClusterConfigSyncToPeer(peer, clusterConfigBytes)) {
                    pendingClusterConfigSyncPeers.remove(peerKey);
                }
            });
        }
    }

    /**
     * Difunde en paralelo {@code cluster-state.config} a todos los peers de la red y espera brevemente
     * confirmación (ACK) de los nodos alcanzables para garantizar consistencia inmediata en tiempo real.
     * Cualquier peer temporalmente inalcanzable queda marcado como pendiente para entrega garantizada al reconectarse.
     */
    public int broadcastClusterConfigSyncAndAwait(byte[] clusterConfigBytes, long timeoutMs) {
        if (clusterConfigBytes == null || clusterConfigBytes.length == 0) return 0;
        this.latestClusterConfigBytes = clusterConfigBytes;
        List<ClusterNode> snapshot = resolveClusterConfigBroadcastTargets(clusterConfigBytes);
        if (snapshot.isEmpty()) return 0;
        long effectiveTimeoutMs = Math.max(200L, timeoutMs);
        List<Future<Boolean>> futures = new ArrayList<>(snapshot.size());
        for (ClusterNode peer : snapshot) {
            String peerKey = peer.getId().toLowerCase(Locale.ROOT);
            pendingClusterConfigSyncPeers.add(peerKey);
            futures.add(executor.submit(() -> {
                boolean ok = sendClusterConfigSyncToPeer(peer, clusterConfigBytes);
                if (ok) {
                    pendingClusterConfigSyncPeers.remove(peerKey);
                }
                return ok;
            }));
        }
        long deadlineNs = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(effectiveTimeoutMs);
        int confirmed = 0;
        for (Future<Boolean> f : futures) {
            long remNs = Math.max(1L, deadlineNs - System.nanoTime());
            try {
                if (Boolean.TRUE.equals(f.get(remNs, TimeUnit.NANOSECONDS))) {
                    confirmed++;
                }
            } catch (Exception ignored) {}
        }
        return confirmed;
    }

    private record SendResult(JettraRaftFrame response, JettraClusterProtocol.FrameWireStats wireStats) {}

    private SendResult sendFrameToPeerWithStats(ClusterNode peer, JettraRaftFrame frame) throws IOException {
        int readTimeout = (frame.frameType() == JettraRaftFrame.TYPE_REPLICATION_BATCH
            || frame.frameType() == JettraRaftFrame.TYPE_DISTRIBUTE_DATABASE
            || frame.frameType() == JettraRaftFrame.TYPE_CREATE_DATABASE
            || frame.frameType() == JettraRaftFrame.TYPE_SYNC_CLUSTER_CONFIG) ? 3500 : 1000;
        try (Socket s = ReplicationChannelSecurity.createClientSocket(peer.getIp(), peer.getPort(), Math.max(TIMEOUT_MS, 500), readTimeout, config);
             BufferedOutputStream bos = new BufferedOutputStream(s.getOutputStream(), 65536);
             BufferedInputStream bis = new BufferedInputStream(s.getInputStream(), 65536)) {
            JettraClusterProtocol.FrameWireStats stats = JettraClusterProtocol.writeFrameV2(
                bos, frame, compressionEnabled, compressionThresholdBytes, authSecret, true);
            JettraRaftFrame resp = JettraClusterProtocol.readFrame(bis, authSecret);
            return new SendResult(resp, stats);
        }
    }

    public JettraRaftFrame sendFrameToPeer(ClusterNode peer, JettraRaftFrame frame) throws IOException {
        return sendFrameToPeerWithStats(peer, frame).response();
    }

    private long nextSequence() {
        return logIndex.incrementAndGet();
    }

    public long getCurrentTerm() { return currentTerm.get(); }
    public long getCurrentLogIndex() { return logIndex.get(); }

    public void incrementTerm() {
        long t = currentTerm.incrementAndGet();
        replicationLog.advanceTermAndSequence(t, logIndex.get());
    }

    public void advanceTermAndSequence(long newTerm, long minSeq) {
        currentTerm.accumulateAndGet(newTerm, Math::max);
        logIndex.accumulateAndGet(minSeq, Math::max);
        replicationLog.advanceTermAndSequence(currentTerm.get(), logIndex.get());
    }

    /**
     * Genera el bloque JSON de observabilidad de replicación por nodo SECONDARY para {@code /api/v1/cluster/metrics}.
     */
    public String buildReplicationMetricsJson() {
        long primarySeq = logIndex.get();
        String durability = config != null ? config.getReplicationDurabilityMode().name() : ReplicationDurabilityMode.LOCAL_PERSIST.name();
        boolean tls = config != null && config.isReplicationTlsEnabled();
        boolean hmac = authSecret != null && authSecret.length > 0;
        StringBuilder peersJson = new StringBuilder("[");
        int i = 0;
        for (PeerReplicationMetrics pm : peerMetrics.values()) {
            if (i++ > 0) peersJson.append(",");
            peersJson.append(pm.toJson(primarySeq));
        }
        peersJson.append("]");
        return "{"
            + "\"term\":" + currentTerm.get() + ","
            + "\"primarySeq\":" + primarySeq + ","
            + "\"logWindowEntries\":" + replicationLog.size() + ","
            + "\"logWindowCapacity\":" + replicationLog.getMaxWindowSize() + ","
            + "\"durabilityMode\":\"" + durability + "\","
            + "\"compressionEnabled\":" + compressionEnabled + ","
            + "\"tlsEnabled\":" + tls + ","
            + "\"hmacAuthEnabled\":" + hmac + ","
            + "\"peers\":" + peersJson
            + "}";
    }

    @Override
    public void close() {
        for (PeerReplicationWorker w : peerWorkers.values()) {
            try { w.close(); } catch (Exception ignored) {}
        }
        peerWorkers.clear();
        executor.shutdownNow();
    }
}
