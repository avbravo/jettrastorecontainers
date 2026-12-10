package io.jettra.driver;

import io.jettra.driver.admin.JettraAdminClient;
import io.jettra.driver.config.JettraClientConfig;
import io.jettra.driver.query.JettraSqlCommand;
import io.jettra.driver.query.JettraResultSet;
import io.jettra.driver.query.JettraFluentQuery;
import io.jettra.driver.query.JettraResults;
import io.jettra.driver.version.JettraVersionManager;
import io.jettra.driver.version.RecordVersion;
import io.jettra.driver.version.VersionOperation;
import io.jettra.store.cluster.ClusterNode;
import io.jettra.store.cluster.ClusterNodeDistributionInfo;
import io.jettra.store.cluster.DynamicRingEngine;
import io.jettra.store.core.JettraDatabase;
import io.jettra.store.core.StorageMode;
import com.jettra.memory.api.JettraMemoryEngine;
import com.jettra.memory.engine.StorageMetrics;
import io.jettra.store.police.JettraPolice;
import io.jettra.store.core.JettraStoreConfig;
import io.jettra.store.engine.index.JettraIndexManager;
import io.jettra.store.engine.models.*;
import io.jettra.store.engine.query.JettraSQLProcessor;
import io.jettra.driver.listener.JettraPoliceEventListener;
import io.jettra.store.core.StreamResponse;
import io.jettra.store.police.JettraPoliceNotification;
import io.jettra.store.security.JettraSecurityManager;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;
import java.util.function.Supplier;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

public final class JettraClient implements AutoCloseable {
    private final JettraClientConfig config;
    private final ConcurrentHashMap<String, JettraDatabase> databases = new ConcurrentHashMap<>();
    private final JettraAdminClient adminClient;
    private final String sessionToken;
    private final JettraSecurityManager securityManager = new JettraSecurityManager();
    private final DynamicRingEngine ringEngine;
    private final List<JettraPoliceEventListener> policeListeners = new CopyOnWriteArrayList<>();
    private final Consumer<JettraPoliceNotification> policeNotificationListener;
    private final JettraVersionManager versionManager = new JettraVersionManager();
    private final List<String> activeConnectionEndpoints = new CopyOnWriteArrayList<>();
    private final List<Consumer<String>> connectionNotificationListeners = new CopyOnWriteArrayList<>();
    private volatile String activeConnectionName;
    private volatile Path activeConnectionStateFile;
    private volatile boolean clusterConnectionUnavailable = false;
    private volatile String lastConnectionNotification;

    public record ConnectionSyncResult(
            boolean connected,
            String connectionName,
            String primaryHost,
            int primaryPort,
            Path stateFile,
            boolean syncedFromPrimary,
            List<String> attemptedNodes,
            String message
    ) {}

    public JettraClient(JettraClientConfig config) {
        this.config = config;
        this.sessionToken = securityManager.authenticate(config.getUsername(), config.getPassword());
        this.adminClient = new JettraAdminClient(sessionToken, this);
        JettraStoreConfig storeCfg = null;
        try {
            storeCfg = JettraStoreConfig.load();
        } catch (Exception ignored) {}

        String localNodeId = (storeCfg != null) ? storeCfg.getNodeId() : "node-01";
        double satThreshold = (storeCfg != null) ? (storeCfg.getRingSaturationThresholdPercent() / 100.0) : 0.85;
        double relThreshold = (storeCfg != null) ? (storeCfg.getRingReleaseTargetPercent() / 100.0) : 0.45;
        this.ringEngine = new DynamicRingEngine(localNodeId, satThreshold, relThreshold, config.isClusterMultinodeActive());

        // Registrar nodos pares desde jettra.config si cluster.multinode.active está habilitado (on)
        if (config.isClusterMultinodeActive()) {
            if (storeCfg != null && !storeCfg.getParsedPeers().isEmpty()) {
                for (ClusterNode peer : storeCfg.getParsedPeers()) {
                    this.ringEngine.registerPeer(peer);
                }
            } else {
                this.ringEngine.registerPeer(new ClusterNode("node-02", "127.0.0.1", 9091, ClusterNode.Role.SECONDARY));
                this.ringEngine.registerPeer(new ClusterNode("node-03", "127.0.0.1", 9091, ClusterNode.Role.SECONDARY));
            }
        }

        this.policeNotificationListener = this::dispatchPoliceEvent;
        JettraPolice.getInstance().addNotificationListener(this.policeNotificationListener);
        registerAutoFailoverHandler();

        if (config.getClusterEndpoints() != null && !config.getClusterEndpoints().isEmpty()) {
            this.activeConnectionEndpoints.addAll(config.getClusterEndpoints());
        }
        if (config.getConnectionName() != null && !config.getConnectionName().isBlank()) {
            connectToConnectionProfile(config.getConnectionName(), config.getClusterEndpoints());
        } else if (config.isRequireClusterConnection()) {
            verifyClusterAvailabilityOrMarkUnavailable("init", null);
        }
    }

    public static JettraClient connect(String host, int port, String user, String pass) {
        boolean multinode = true;
        try {
            multinode = JettraStoreConfig.load().isClusterMultinodeActive();
        } catch (Exception ignored) {}
        return connect(host, port, user, pass, multinode);
    }

    /**
     * Crea una instancia {@link JettraClient} sin releer {@code microprofile-config.properties} ni validar disco,
     * reduciendo latencia al conmutar de conexión en tiempo real (RF-87).
     */
    public static JettraClient connect(String host, int port, String user, String pass, boolean clusterMultinodeActive) {
        JettraClientConfig cfg = JettraClientConfig.builder()
            .addClusterNode(host, port)
            .credentials(user, pass)
            .clusterMultinodeActive(clusterMultinodeActive)
            .build();
        return new JettraClient(cfg);
    }

    public static JettraClient connect(JettraClientConfig config) {
        return new JettraClient(config);
    }

    public static JettraClient connectToConnection(String connectionName, String user, String pass) {
        return connectToConnection(connectionName, user, pass, null);
    }

    public static JettraClient connectToConnection(
            String connectionName, String user, String pass, Path connectionsDirectory) {
        boolean multinode = true;
        try {
            multinode = JettraStoreConfig.load().isClusterMultinodeActive();
        } catch (Exception ignored) {}
        JettraClientConfig.Builder b = JettraClientConfig.builder()
                .connectionName(connectionName)
                .credentials(user, pass)
                .clusterMultinodeActive(multinode);
        if (connectionsDirectory != null) {
            b.connectionsDirectory(connectionsDirectory);
        }
        return new JettraClient(b.build());
    }

    public static JettraClient connect(String connectionName, JettraClientConfig baseConfig) {
        JettraClientConfig.Builder b = JettraClientConfig.builder()
                .connectionName(connectionName);
        if (baseConfig != null) {
            if (baseConfig.getClusterEndpoints() != null) {
                for (String ep : baseConfig.getClusterEndpoints()) {
                    if (ep == null || ep.isBlank()) continue;
                    int c = ep.lastIndexOf(':');
                    if (c > 0) {
                        try {
                            b.addClusterNode(ep.substring(0, c).trim(), Integer.parseInt(ep.substring(c + 1).trim()));
                        } catch (Exception ignored) {}
                    }
                }
            }
            b.credentials(baseConfig.getUsername(), baseConfig.getPassword())
             .role(baseConfig.getRole())
             .connectionTimeout(baseConfig.getConnectionTimeout())
             .enableVirtualThreads(baseConfig.isEnableVirtualThreads())
             .clusterMultinodeActive(baseConfig.isClusterMultinodeActive())
             .storageMode(baseConfig.getDefaultStorageMode())
             .defaultDatabase(baseConfig.getDefaultDatabase())
             .connectionsDirectory(baseConfig.getConnectionsDirectory());
        }
        return new JettraClient(b.build());
    }

    public ConnectionSyncResult connect(String connectionName) {
        return connectToConnectionProfile(connectionName, null);
    }

    /**
     * RF-76: Crea/lee {@code /connection/<nombre-coneccion>/cluster-state.config},
     * intenta conectar primero al nodo {@code PRIMARY} y luego secuencialmente a los nodos
     * {@code SECONDARY} hasta encontrar un nodo activo; si lo encuentra descarga
     * {@code cluster-state.config} del {@code PRIMARY} vigente y reemplaza el archivo local.
     * Si ningún nodo responde, marca el cliente como sin conexión y emite notificación.
     */
    public synchronized ConnectionSyncResult connectToConnectionProfile(
            String connectionName, Collection<String> seedEndpoints) {
        if (connectionName == null || connectionName.isBlank()) {
            String msg = "[ERROR] El nombre de conexión no puede estar vacío.";
            emitConnectionNotification(msg, true);
            return new ConnectionSyncResult(false, "", null, -1, null, false, List.of(), msg);
        }
        String cleanName = connectionName.trim();
        this.activeConnectionName = cleanName;
        Path overrideDir = config != null ? config.getConnectionsDirectory() : null;
        Path stateFile = io.jettra.driver.config.JettraConnectionConfigManager
                .resolveConnectionClusterStateFile(cleanName, overrideDir);

        List<String> providedSeeds = new ArrayList<>();
        if (seedEndpoints != null) {
            for (String ep : seedEndpoints) {
                if (ep != null && !ep.isBlank() && !providedSeeds.contains(ep.trim())) {
                    providedSeeds.add(ep.trim());
                }
            }
        }
        try {
            if (stateFile == null || !Files.exists(stateFile) || Files.size(stateFile) == 0) {
                stateFile = io.jettra.driver.config.JettraConnectionConfigManager
                        .ensureConnectionClusterStateFile(cleanName, providedSeeds, overrideDir, false);
            }
        } catch (Exception ex) {
            String err = "[ERROR] No se pudo inicializar cluster-state.config para '" + cleanName + "': " + ex.getMessage();
            this.clusterConnectionUnavailable = true;
            emitConnectionNotification(err, true);
            return new ConnectionSyncResult(false, cleanName, null, -1, stateFile, false, List.of(), err);
        }
        this.activeConnectionStateFile = stateFile;

        List<io.jettra.store.core.JettraConfigValidator.ClusterNodeInfo> fileNodes =
                io.jettra.driver.config.JettraConnectionConfigManager.parseOrderedNodesFromConnectionStateFile(stateFile);
        List<ClusterProbeTarget> orderedCandidates = new ArrayList<>();
        Set<String> seenKeys = new LinkedHashSet<>();

        for (var cn : fileNodes) {
            if (cn.ip() != null && !cn.ip().isBlank() && cn.grpcPort() > 0) {
                String k = cn.ip().trim().toLowerCase(Locale.ROOT) + ":" + cn.grpcPort();
                if (seenKeys.add(k)) {
                    int rp = cn.restPort() > 0 ? cn.restPort() : deriveRestPortForNode(cn.grpcPort());
                    orderedCandidates.add(new ClusterProbeTarget(cn.ip().trim(), cn.grpcPort(), rp));
                }
            }
        }
        for (String rawEp : providedSeeds) {
            for (var ep : io.jettra.driver.config.JettraConnectionConfigManager.parseEndpoints(rawEp)) {
                String k = ep.host().toLowerCase(Locale.ROOT) + ":" + ep.port();
                if (seenKeys.add(k)) {
                    orderedCandidates.add(new ClusterProbeTarget(ep.host(), ep.port(), deriveRestPortForNode(ep.port())));
                }
            }
        }

        int probeTimeoutMs = Math.max(150, Math.min(800,
                config != null ? (int) config.getConnectionTimeout().toMillis() : 350));
        List<String> attempted = new ArrayList<>();
        ClusterProbeTarget reachableTarget = null;
        PrimaryClusterStatusSnapshot resolvedSnap = null;
        byte[] downloadedPrimaryBytes = null;

        for (ClusterProbeTarget target : orderedCandidates) {
            String hp = target.host() + ":" + target.grpcPort();
            attempted.add(hp);
            NodeProbeResult probe = probeJettraNode(target.host(), target.grpcPort(), target.restPort(), probeTimeoutMs);
            PrimaryClusterStatusSnapshot candidateSnap = null;
            if (!probe.alive()) {
                candidateSnap = fetchPrimaryClusterStatus(List.of(hp), probeTimeoutMs + 100, 700);
                if (candidateSnap == null) {
                    continue;
                }
            }
            reachableTarget = target;
            resolvedSnap = (candidateSnap != null)
                    ? candidateSnap
                    : fetchPrimaryClusterStatus(List.of(hp), probeTimeoutMs + 150, 900);
            if (resolvedSnap != null && resolvedSnap.rawContent() != null && !resolvedSnap.rawContent().isBlank()) {
                byte[] bytes = resolvedSnap.rawContent().getBytes(java.nio.charset.StandardCharsets.UTF_8);
                if (io.jettra.store.core.JettraConfigValidator.validateClusterConfigIntegrity(bytes).isValid()) {
                    downloadedPrimaryBytes = bytes;
                }
            } else {
                var cfg = readPrimaryClusterConfigFrom(target.host(), target.grpcPort(), probeTimeoutMs + 150, 700);
                if (cfg != null && cfg.rawBytes() != null && cfg.rawBytes().length > 0
                        && io.jettra.store.core.JettraConfigValidator.validateClusterConfigIntegrity(cfg.rawBytes()).isValid()) {
                    downloadedPrimaryBytes = cfg.rawBytes();
                }
            }
            break;
        }

        if (reachableTarget == null) {
            this.clusterConnectionUnavailable = true;
            this.activeConnectionEndpoints.clear();
            String msg = String.format(
                    "[ERROR] No hay conexión al clúster '%s': ningún nodo disponible en %s (%s). "
                    + "No se permiten operaciones ni visualización de nodos mientras no haya nodos activos en el clúster.",
                    cleanName, stateFile, String.join(", ", attempted));
            emitConnectionNotification(msg, true);
            return new ConnectionSyncResult(false, cleanName, null, -1, stateFile, false, List.copyOf(attempted), msg);
        }

        String primaryHost = reachableTarget.host();
        int primaryPort = reachableTarget.grpcPort();
        if (resolvedSnap != null && resolvedSnap.primaryHost() != null && !resolvedSnap.primaryHost().isBlank()
                && resolvedSnap.primaryGrpcPort() > 0) {
            primaryHost = resolvedSnap.primaryHost().trim();
            primaryPort = resolvedSnap.primaryGrpcPort();
        } else if (downloadedPrimaryBytes != null) {
            try {
                Properties p = new Properties();
                try (var bais = new java.io.ByteArrayInputStream(downloadedPrimaryBytes)) {
                    p.load(bais);
                }
                for (var cn : io.jettra.store.core.JettraConfigValidator.parseExplicitClusterNodes(p)) {
                    if ("PRIMARY".equalsIgnoreCase(cn.role()) && cn.ip() != null && !cn.ip().isBlank() && cn.grpcPort() > 0) {
                        primaryHost = cn.ip().trim();
                        primaryPort = cn.grpcPort();
                        break;
                    }
                }
            } catch (Exception ignored) {}
        }

        // Asegurar descarga directa desde el PRIMARY vigente si alcanzamos primero un SECONDARY
        if (!primaryHost.equalsIgnoreCase(reachableTarget.host()) || primaryPort != reachableTarget.grpcPort() || downloadedPrimaryBytes == null) {
            var directSnap = fetchPrimaryClusterStatus(List.of(primaryHost + ":" + primaryPort), probeTimeoutMs + 150, 900);
            if (directSnap != null && directSnap.rawContent() != null && !directSnap.rawContent().isBlank()) {
                byte[] freshBytes = directSnap.rawContent().getBytes(java.nio.charset.StandardCharsets.UTF_8);
                if (io.jettra.store.core.JettraConfigValidator.validateClusterConfigIntegrity(freshBytes).isValid()) {
                    downloadedPrimaryBytes = freshBytes;
                }
                resolvedSnap = directSnap;
            } else {
                var directCfg = readPrimaryClusterConfigFrom(primaryHost, primaryPort, probeTimeoutMs + 150, 700);
                if (directCfg != null && directCfg.rawBytes() != null && directCfg.rawBytes().length > 0
                        && io.jettra.store.core.JettraConfigValidator.validateClusterConfigIntegrity(directCfg.rawBytes()).isValid()) {
                    downloadedPrimaryBytes = directCfg.rawBytes();
                }
            }
        }

        boolean replaced = false;
        if (downloadedPrimaryBytes != null) {
            replaced = io.jettra.driver.config.JettraConnectionConfigManager
                    .replaceConnectionClusterStateAtomically(stateFile, downloadedPrimaryBytes);
        }

        List<String> updatedEndpoints = new ArrayList<>();
        updatedEndpoints.add(primaryHost + ":" + primaryPort);
        List<io.jettra.store.core.JettraConfigValidator.ClusterNodeInfo> refreshedNodes =
                io.jettra.driver.config.JettraConnectionConfigManager.parseOrderedNodesFromConnectionStateFile(stateFile);
        if (ringEngine != null && !refreshedNodes.isEmpty()) {
            Set<String> liveIds = new HashSet<>();
            for (var cn : refreshedNodes) {
                if (cn.id() != null) liveIds.add(cn.id().toLowerCase(Locale.ROOT));
            }
            for (ClusterNode existing : new ArrayList<>(ringEngine.getPeers())) {
                if (existing.getId() != null && !liveIds.contains(existing.getId().toLowerCase(Locale.ROOT))) {
                    ringEngine.removePeer(existing.getId());
                }
            }
            for (var cn : refreshedNodes) {
                if (cn.ip() != null && !cn.ip().isBlank() && cn.grpcPort() > 0) {
                    ClusterNode.Role r = "PRIMARY".equalsIgnoreCase(cn.role()) ? ClusterNode.Role.PRIMARY : ClusterNode.Role.SECONDARY;
                    ringEngine.registerPeer(new ClusterNode(cn.id(), cn.ip().trim(), cn.grpcPort(), r));
                    String hp = cn.ip().trim() + ":" + cn.grpcPort();
                    if (!updatedEndpoints.contains(hp)) {
                        updatedEndpoints.add(hp);
                    }
                }
            }
        }

        this.activeConnectionEndpoints.clear();
        this.activeConnectionEndpoints.addAll(updatedEndpoints);
        this.clusterConnectionUnavailable = false;
        int primaryRestPort = (resolvedSnap != null && resolvedSnap.primaryRestPort() > 0)
                ? resolvedSnap.primaryRestPort()
                : deriveRestPortForNode(primaryPort);
        ensureDriverClusterStateAutoSync(primaryHost, primaryRestPort);
        String okMsg = String.format(
                "[CONNECTED] Conexión '%s' activa en PRIMARY %s:%d (%s: %s).",
                cleanName, primaryHost, primaryPort,
                replaced ? "cluster-state.config actualizado desde PRIMARY" : "en línea",
                stateFile);
        emitConnectionNotification(okMsg, false);
        return new ConnectionSyncResult(
                true, cleanName, primaryHost, primaryPort, stateFile, replaced, List.copyOf(attempted), okMsg);
    }

    private volatile AutoCloseable driverClusterStateSseSub;
    private volatile String driverClusterStateSseEndpoint = "";
    private final java.util.concurrent.atomic.AtomicBoolean driverStateSyncInProgress =
            new java.util.concurrent.atomic.AtomicBoolean(false);
    private final java.util.concurrent.atomic.AtomicBoolean driverStateSyncPending =
            new java.util.concurrent.atomic.AtomicBoolean(false);
    private volatile boolean clientClosed = false;

    /**
     * Mantiene una suscripción SSE en segundo plano (Virtual Thread) hacia el {@code PRIMARY} activo
     * para sincronizar automáticamente {@code /connection/<id>/cluster-state.config} y los peers en memoria
     * del driver ante eventos {@code NODE_ADDED}, {@code NODE_EDITED}, {@code NODE_REMOVED},
     * {@code NODE_STOPPED} o {@code LEADER_PROMOTED}.
     */
    public synchronized void ensureDriverClusterStateAutoSync(String host, int restPort) {
        if (clientClosed || host == null || host.isBlank() || restPort <= 0) {
            return;
        }
        String endpoint = host.trim() + ":" + restPort;
        if (endpoint.equals(this.driverClusterStateSseEndpoint) && this.driverClusterStateSseSub != null) {
            return;
        }
        stopDriverClusterStateAutoSync();
        this.driverClusterStateSseEndpoint = endpoint;
        this.driverClusterStateSseSub = subscribeReplicationEvents(host.trim(), restPort, json -> {
            if (clientClosed || json == null || json.isBlank()) {
                return;
            }
            if (json.contains("NODE_ADDED") || json.contains("NODE_EDITED") || json.contains("NODE_REMOVED")
                    || json.contains("NODE_ONLINE") || json.contains("NODE_OFFLINE") || json.contains("NODE_STOPPED")
                    || json.contains("LEADER_PROMOTED") || json.contains("LEADER_ELECTION")
                    || json.contains("cluster-state.config")) {
                triggerAsyncDriverClusterStateSync();
            }
        });
    }

    public synchronized void stopDriverClusterStateAutoSync() {
        AutoCloseable sub = this.driverClusterStateSseSub;
        this.driverClusterStateSseSub = null;
        this.driverClusterStateSseEndpoint = "";
        if (sub != null) {
            try {
                sub.close();
            } catch (Exception ignored) {}
        }
    }

    public void triggerAsyncDriverClusterStateSync() {
        if (clientClosed) {
            return;
        }
        driverStateSyncPending.set(true);
        if (!driverStateSyncInProgress.compareAndSet(false, true)) {
            return;
        }
        Thread.ofVirtual().name("jettra-driver-realtime-state-sync").start(() -> {
            try {
                while (!clientClosed && driverStateSyncPending.getAndSet(false)) {
                    syncActiveConnectionStateFromPrimary();
                }
            } catch (Throwable ignored) {
            } finally {
                driverStateSyncInProgress.set(false);
                if (!clientClosed && driverStateSyncPending.get()) {
                    triggerAsyncDriverClusterStateSync();
                }
            }
        });
    }

    /**
     * Descarga el {@code cluster-state.config} vigente desde el {@code PRIMARY} activo, reemplaza
     * atómicamente el archivo de conexión local en el lugar (sin copias secuenciales) y actualiza los
     * peers en memoria del driver.
     */
    public boolean syncActiveConnectionStateFromPrimary() {
        if (clientClosed) {
            return false;
        }
        List<String> seeds = new ArrayList<>();
        Path stateFile = this.activeConnectionStateFile;
        if (stateFile != null && Files.exists(stateFile)) {
            for (var cn : io.jettra.driver.config.JettraConnectionConfigManager
                    .parseOrderedNodesFromConnectionStateFile(stateFile)) {
                if (cn.ip() != null && !cn.ip().isBlank() && cn.grpcPort() > 0) {
                    String hp = cn.ip().trim() + ":" + cn.grpcPort();
                    if (!seeds.contains(hp)) seeds.add(hp);
                }
            }
        }
        for (String ep : this.activeConnectionEndpoints) {
            if (ep != null && !ep.isBlank() && !seeds.contains(ep.trim())) {
                seeds.add(ep.trim());
            }
        }
        if (config != null) {
            for (String ep : config.getClusterEndpoints()) {
                if (ep != null && !ep.isBlank() && !seeds.contains(ep.trim())) {
                    seeds.add(ep.trim());
                }
            }
        }
        if (seeds.isEmpty()) {
            return false;
        }
        PrimaryClusterStatusSnapshot snap = fetchPrimaryClusterStatus(seeds, 450, 900);
        if (snap == null || snap.rawContent() == null || snap.rawContent().isBlank()) {
            return false;
        }
        byte[] bytes = snap.rawContent().getBytes(java.nio.charset.StandardCharsets.UTF_8);
        if (!io.jettra.store.core.JettraConfigValidator.validateClusterConfigIntegrity(bytes).isValid()) {
            return false;
        }
        if (stateFile != null) {
            io.jettra.driver.config.JettraConnectionConfigManager
                    .replaceConnectionClusterStateAtomically(stateFile, bytes);
        }
        if (snap.nodes() != null && !snap.nodes().isEmpty()) {
            List<String> updatedEndpoints = new ArrayList<>();
            if (snap.primaryHost() != null && !snap.primaryHost().isBlank() && snap.primaryGrpcPort() > 0) {
                updatedEndpoints.add(snap.primaryHost().trim() + ":" + snap.primaryGrpcPort());
            }
            if (ringEngine != null) {
                Set<String> liveIds = new HashSet<>();
                for (var cn : snap.nodes()) {
                    if (cn.id() != null) liveIds.add(cn.id().toLowerCase(Locale.ROOT));
                }
                for (ClusterNode existing : new ArrayList<>(ringEngine.getPeers())) {
                    if (existing.getId() != null && !liveIds.contains(existing.getId().toLowerCase(Locale.ROOT))) {
                        ringEngine.removePeer(existing.getId());
                    }
                }
                for (var cn : snap.nodes()) {
                    if (cn.ip() != null && !cn.ip().isBlank() && cn.grpcPort() > 0) {
                        ClusterNode.Role r = "PRIMARY".equalsIgnoreCase(cn.role())
                                ? ClusterNode.Role.PRIMARY : ClusterNode.Role.SECONDARY;
                        ringEngine.registerPeer(new ClusterNode(cn.id(), cn.ip().trim(), cn.grpcPort(), r));
                        String hp = cn.ip().trim() + ":" + cn.grpcPort();
                        if (!updatedEndpoints.contains(hp)) updatedEndpoints.add(hp);
                    }
                }
            }
            if (!updatedEndpoints.isEmpty()) {
                this.activeConnectionEndpoints.clear();
                this.activeConnectionEndpoints.addAll(updatedEndpoints);
            }
        }
        if (snap.primaryHost() != null && !snap.primaryHost().isBlank() && snap.primaryRestPort() > 0) {
            ensureDriverClusterStateAutoSync(snap.primaryHost(), snap.primaryRestPort());
        }
        return true;
    }

    public boolean isClusterConnectionUnavailable() {
        return clusterConnectionUnavailable;
    }

    public String getLastConnectionNotification() {
        return lastConnectionNotification;
    }

    public String getActiveConnectionName() {
        return activeConnectionName;
    }

    public Path getActiveConnectionStateFile() {
        return activeConnectionStateFile;
    }

    public void addConnectionNotificationListener(Consumer<String> listener) {
        if (listener != null) {
            connectionNotificationListeners.add(listener);
        }
    }

    private void emitConnectionNotification(String message, boolean error) {
        this.lastConnectionNotification = message;
        if (error) {
            System.err.println(message);
        }
        for (Consumer<String> listener : connectionNotificationListeners) {
            try {
                listener.accept(message);
            } catch (Exception ignored) {}
        }
    }

    private boolean hasReachableConnectionNodeRealtime() {
        List<ClusterProbeTarget> targets = new ArrayList<>();
        Set<String> seen = new LinkedHashSet<>();
        if (activeConnectionStateFile != null && Files.exists(activeConnectionStateFile)) {
            for (var cn : io.jettra.driver.config.JettraConnectionConfigManager
                    .parseOrderedNodesFromConnectionStateFile(activeConnectionStateFile)) {
                if (cn.ip() != null && !cn.ip().isBlank() && cn.grpcPort() > 0) {
                    String k = cn.ip().trim().toLowerCase(Locale.ROOT) + ":" + cn.grpcPort();
                    if (seen.add(k)) {
                        int rp = cn.restPort() > 0 ? cn.restPort() : deriveRestPortForNode(cn.grpcPort());
                        targets.add(new ClusterProbeTarget(cn.ip().trim(), cn.grpcPort(), rp));
                    }
                }
            }
        }
        for (String ep : activeConnectionEndpoints) {
            for (var parsed : io.jettra.driver.config.JettraConnectionConfigManager.parseEndpoints(ep)) {
                String k = parsed.host().toLowerCase(Locale.ROOT) + ":" + parsed.port();
                if (seen.add(k)) {
                    targets.add(new ClusterProbeTarget(parsed.host(), parsed.port(), deriveRestPortForNode(parsed.port())));
                }
            }
        }
        if (targets.isEmpty() && config != null && config.getClusterEndpoints() != null) {
            for (String ep : config.getClusterEndpoints()) {
                for (var parsed : io.jettra.driver.config.JettraConnectionConfigManager.parseEndpoints(ep)) {
                    String k = parsed.host().toLowerCase(Locale.ROOT) + ":" + parsed.port();
                    if (seen.add(k)) {
                        targets.add(new ClusterProbeTarget(parsed.host(), parsed.port(), deriveRestPortForNode(parsed.port())));
                    }
                }
            }
        }
        for (ClusterProbeTarget t : targets) {
            if (probeJettraNode(t.host(), t.grpcPort(), t.restPort(), 250).alive()) {
                return true;
            }
        }
        return false;
    }

    private String buildNoClusterNodesNotification(String operation) {
        if (this.lastConnectionNotification != null && !this.lastConnectionNotification.isBlank()
                && this.clusterConnectionUnavailable) {
            return this.lastConnectionNotification;
        }
        String connLabel = (this.activeConnectionName != null && !this.activeConnectionName.isBlank())
                ? "'" + this.activeConnectionName + "'"
                : "activo";
        String msg = String.format(
                "[ERROR] No hay ningún nodo disponible en el clúster %s%s. No se permiten operaciones%s mientras no existan nodos activos.",
                connLabel,
                this.activeConnectionStateFile != null ? " (" + this.activeConnectionStateFile + ")" : "",
                (operation != null && !operation.isBlank()) ? " (" + operation + ")" : "");
        emitConnectionNotification(msg, true);
        return msg;
    }

    private boolean verifyClusterAvailabilityOrMarkUnavailable(String operation, List<String> overrideEndpoints) {
        boolean reachable = hasReachableConnectionNodeRealtime();
        if (!reachable) {
            this.clusterConnectionUnavailable = true;
            buildNoClusterNodesNotification(operation);
            return false;
        }
        return true;
    }

    private boolean isClusterOperationBlocked() {
        if (this.clusterConnectionUnavailable) {
            return true;
        }
        if (config != null && config.isRequireClusterConnection()) {
            if (!hasReachableConnectionNodeRealtime()) {
                this.clusterConnectionUnavailable = true;
                buildNoClusterNodesNotification("cluster-check");
                return true;
            }
        }
        return false;
    }

    public void assertClusterAvailable(String operation) {
        if (this.clusterConnectionUnavailable) {
            throw new IllegalStateException(buildNoClusterNodesNotification(operation));
        }
        if (config != null && config.isRequireClusterConnection() && !hasReachableConnectionNodeRealtime()) {
            this.clusterConnectionUnavailable = true;
            throw new IllegalStateException(buildNoClusterNodesNotification(operation));
        }
    }

    /**
     * Lista los nodos del clúster para la conexión activa; cuando no existe ningún nodo disponible
     * en el clúster no muestra nodos y devuelve la notificación correspondiente (RF-76).
     */
    public String showNodes() {
        if (this.clusterConnectionUnavailable) {
            return buildNoClusterNodesNotification("SHOW NODES");
        }
        if ((config != null && config.isRequireClusterConnection()) || this.activeConnectionName != null) {
            if (!hasReachableConnectionNodeRealtime()) {
                this.clusterConnectionUnavailable = true;
                return buildNoClusterNodesNotification("SHOW NODES");
            }
        }
        List<io.jettra.store.core.JettraConfigValidator.ClusterNodeInfo> nodes = List.of();
        PrimaryClusterStatusSnapshot snap = fetchPrimaryClusterStatus(
                !activeConnectionEndpoints.isEmpty()
                        ? activeConnectionEndpoints
                        : (config != null ? config.getClusterEndpoints() : List.of()),
                350, 900);
        if (snap != null && !snap.nodes().isEmpty()) {
            nodes = snap.nodes();
        } else if (activeConnectionStateFile != null && Files.exists(activeConnectionStateFile)) {
            nodes = io.jettra.driver.config.JettraConnectionConfigManager
                    .parseOrderedNodesFromConnectionStateFile(activeConnectionStateFile);
        }
        if (nodes.isEmpty()) {
            return buildNoClusterNodesNotification("SHOW NODES");
        }
        StringBuilder sb = new StringBuilder();
        sb.append("================================================================================\n");
        sb.append("                    JETTRASTORE CLUSTER NODES").append(
                activeConnectionName != null ? " [" + activeConnectionName + "]" : "").append("\n");
        sb.append("================================================================================\n");
        int activeCount = 0;
        for (var cn : nodes) {
            int rp = cn.restPort() > 0 ? cn.restPort() : deriveRestPortForNode(cn.grpcPort());
            NodeProbeResult probe = probeJettraNode(cn.ip(), cn.grpcPort(), rp, 250);
            if (probe.alive()) activeCount++;
            String effectiveRole = (probe.alive() && !probe.reportedRole().isBlank())
                    ? probe.reportedRole()
                    : cn.role();
            sb.append(String.format(" - %s | %s:%d | %s | %s%n",
                    cn.id(), cn.ip(), cn.grpcPort(), effectiveRole, probe.alive() ? "RUNNING" : "STOPPED"));
        }
        if (activeCount == 0) {
            this.clusterConnectionUnavailable = true;
            return buildNoClusterNodesNotification("SHOW NODES");
        }
        sb.append("Total activos: ").append(activeCount).append("/").append(nodes.size()).append('\n');
        return sb.toString();
    }

    private io.jettra.store.JettraStoreServer resolveActiveServer() {
        if (this.clusterConnectionUnavailable) {
            return null;
        }
        List<String> eps = !this.activeConnectionEndpoints.isEmpty()
                ? this.activeConnectionEndpoints
                : (config != null ? config.getClusterEndpoints() : java.util.List.of());
        if ((config != null && config.isRequireClusterConnection()) || this.activeConnectionName != null) {
            if (eps.isEmpty()) {
                return null;
            }
            io.jettra.store.JettraStoreServer matched = io.jettra.store.JettraStoreServer.resolveActiveInstance(eps);
            if (matched != null && matched.isRunning()) {
                int gp = matched.getConfig() != null ? matched.getConfig().getGrpcPort() : -1;
                int rp = matched.getBoundRestPort();
                for (String ep : eps) {
                    int colon = ep.lastIndexOf(':');
                    if (colon > 0) {
                        try {
                            int p = Integer.parseInt(ep.substring(colon + 1).trim());
                            if (p == gp || p == rp) {
                                return matched;
                            }
                        } catch (Exception ignored) {}
                    }
                }
            }
            return null;
        }
        return io.jettra.store.JettraStoreServer.resolveActiveInstance(eps);
    }

    public java.util.List<String> listDatabases() {
        assertClusterAvailable("listDatabases");
        // 1. Si existe una instancia embebida activa del servidor, consultar directamente su catálogo
        io.jettra.store.JettraStoreServer activeSrv = resolveActiveServer();
        if (activeSrv != null) {
            return activeSrv.listDatabaseNames();
        }

        // 2. Consultar directamente las bases de datos almacenadas en el nodo PRIMARY remoto vía TCP (TYPE_SYNC_CATALOG_REQ)
        java.util.List<String> primaryDbs = fetchDatabasesFromPrimaryNode();
        if (primaryDbs != null) {
            return primaryDbs;
        }

        // 3. Fallback local únicamente si el nodo PRIMARY no está alcanzable (modo offline / pruebas unitarias)
        Set<String> result = new TreeSet<>(databases.keySet());
        JettraStoreConfig cfg = JettraStoreConfig.load();
        scanDatabasesFromPath(cfg.getStoragePath(), result);
        scanDatabasesFromPath(cfg.getConfiguredStoragePath(), result);
        return new ArrayList<>(result);
    }

    /**
     * Consulta directamente al nodo PRIMARY del clúster (mediante trama Raft TYPE_SYNC_CATALOG_REQ)
     * para obtener el listado exacto de bases de datos almacenadas en el PRIMARY.
     * Retorna null si no se logra contactar al nodo PRIMARY.
     */
    /**
     * Consulta la lista de bases de datos directamente en un nodo PRIMARY específico vía transporte Raft.
     * Retorna {@code null} si el nodo no responde.
     */
    public java.util.List<String> fetchDatabasesFromPrimaryNode(String host, int port) {
        if (host == null || host.isBlank() || port <= 0) return null;
        try (java.net.Socket s = new java.net.Socket()) {
            s.setTcpNoDelay(true);
            s.connect(new java.net.InetSocketAddress(host.trim(), port), 1200);
            s.setSoTimeout(2000);
            try (var bos = new java.io.BufferedOutputStream(s.getOutputStream(), 8192);
                 var bis = new java.io.BufferedInputStream(s.getInputStream(), 8192)) {
                io.jettra.store.cluster.JettraClusterProtocol.writeFrame(
                        bos, io.jettra.store.cluster.JettraRaftFrame.syncCatalogReq(1L, "jettra-driver"));
                var resp = io.jettra.store.cluster.JettraClusterProtocol.readFrame(bis);
                if (resp != null && resp.frameType() == io.jettra.store.cluster.JettraRaftFrame.TYPE_SYNC_CATALOG_RESP) {
                    String payload = resp.getPayloadAsString();
                    List<String> parsed = new ArrayList<>();
                    if (payload != null && !payload.isBlank()) {
                        for (String db : payload.split(",")) {
                            String clean = db.trim();
                            if (!clean.isEmpty() && !parsed.contains(clean)) {
                                parsed.add(clean);
                            }
                        }
                    }
                    return parsed;
                }
            }
        } catch (Exception ignored) {}
        return null;
    }

    public java.util.List<String> fetchDatabasesFromPrimaryNode() {
        List<String> candidates = new ArrayList<>();
        // 1. Endpoint al que el cliente se conectó explícitamente
        if (!this.activeConnectionEndpoints.isEmpty()) {
            for (String ep : this.activeConnectionEndpoints) {
                if (ep != null && !ep.isBlank() && !candidates.contains(ep.trim())) {
                    candidates.add(ep.trim());
                }
            }
        }
        if (config != null && !config.getClusterEndpoints().isEmpty()) {
            for (String ep : config.getClusterEndpoints()) {
                if (ep != null && !ep.isBlank() && !candidates.contains(ep.trim())) {
                    candidates.add(ep.trim());
                }
            }
        }
        // 2. Nodos marcados como PRIMARY en el ringEngine
        if (ringEngine != null) {
            for (ClusterNode peer : ringEngine.getPeers()) {
                if (peer.getRole() == ClusterNode.Role.PRIMARY && peer.getIp() != null && peer.getPort() > 0) {
                    String ep = peer.getIp().trim() + ":" + peer.getPort();
                    if (!candidates.contains(ep)) candidates.add(ep);
                }
            }
        }
        // 3. Nodo PRIMARY declarado en cluster-state.config o cluster.config opcional
        try {
            Path clusterCfg = io.jettra.store.core.JettraConfigValidator.locateActiveClusterStateOrSeedFile();
            if (clusterCfg != null && Files.exists(clusterCfg)) {
                Properties props = io.jettra.store.core.JettraConfigValidator.loadProperties(clusterCfg);
                for (var cn : io.jettra.store.core.JettraConfigValidator.parseExplicitClusterNodes(props)) {
                    if ("PRIMARY".equalsIgnoreCase(cn.role()) && cn.ip() != null && cn.grpcPort() > 0) {
                        String ep = cn.ip().trim() + ":" + cn.grpcPort();
                        if (!candidates.contains(ep)) candidates.add(ep);
                    }
                }
            }
        } catch (Exception ignored) {}

        List<String> secondaryFallback = null;
        for (String ep : candidates) {
            String host = ep;
            int port = 50001;
            int idx = ep.lastIndexOf(':');
            if (idx > 0) {
                host = ep.substring(0, idx).trim();
                try { port = Integer.parseInt(ep.substring(idx + 1).trim()); } catch (Exception ignored) {}
            }
            if (host.isBlank() || port <= 0) continue;

            try (java.net.Socket s = new java.net.Socket()) {
                s.setTcpNoDelay(true);
                s.connect(new java.net.InetSocketAddress(host, port), 600);
                s.setSoTimeout(1200);
                try (java.io.BufferedOutputStream bos = new java.io.BufferedOutputStream(s.getOutputStream(), 8192);
                     java.io.BufferedInputStream bis = new java.io.BufferedInputStream(s.getInputStream(), 8192)) {
                    io.jettra.store.cluster.JettraRaftFrame req =
                            io.jettra.store.cluster.JettraRaftFrame.syncCatalogReq(1L, "jettra-client");
                    io.jettra.store.cluster.JettraClusterProtocol.writeFrame(bos, req);
                    io.jettra.store.cluster.JettraRaftFrame resp =
                            io.jettra.store.cluster.JettraClusterProtocol.readFrame(bis);
                    if (resp != null && resp.frameType() == io.jettra.store.cluster.JettraRaftFrame.TYPE_SYNC_CATALOG_RESP) {
                        String csv = resp.payload() != null
                                ? new String(resp.payload(), java.nio.charset.StandardCharsets.UTF_8).trim()
                                : "";
                        Set<String> dbs = new TreeSet<>();
                        if (!csv.isBlank()) {
                            for (String part : csv.split(",")) {
                                String n = part.trim();
                                if (!n.isBlank()) dbs.add(n);
                            }
                        }
                        String responderRole = resp.databaseName() != null ? resp.databaseName().trim() : "";
                        if ("PRIMARY".equalsIgnoreCase(responderRole) || "LEADER".equalsIgnoreCase(responderRole)) {
                            return new ArrayList<>(dbs);
                        }
                        if (secondaryFallback == null) {
                            secondaryFallback = new ArrayList<>(dbs);
                        }
                    }
                }
            } catch (Exception ignored) {}
        }
        return secondaryFallback;
    }

    private void scanDatabasesFromPath(String pathStr, Set<String> target) {
        if (pathStr == null || pathStr.isBlank()) return;
        try {
            Path p = Path.of(pathStr);
            if (Files.exists(p) && Files.isDirectory(p)) {
                try (var stream = Files.list(p)) {
                    stream.forEach(entry -> {
                        String name = entry.getFileName().toString();
                        if (Files.isDirectory(entry)) {
                            if (!name.startsWith(".")) {
                                target.add(name);
                            }
                        } else if (name.endsWith("_sstable.jettra")) {
                            target.add(name.substring(0, name.indexOf("_sstable.jettra")));
                        } else if (name.endsWith(".jettra") && !name.contains("_wal")) {
                            target.add(name.substring(0, name.indexOf(".jettra")));
                        } else if (name.endsWith("_meta.json")) {
                            target.add(name.substring(0, name.indexOf("_meta.json")));
                        }
                    });
                }
            }
        } catch (Exception ignored) {}
    }

    public boolean dropDatabase(String name) {
        assertClusterAvailable("dropDatabase");
        if (name == null || name.isBlank()) return false;
        JettraStoreConfig scfg = JettraStoreConfig.load();
        if (scfg.isClusterMultinodeActive() && scfg.getNodeRole() == io.jettra.store.cluster.ClusterNode.Role.SECONDARY) {
            throw new UnsupportedOperationException(String.format(
                "[READ-ONLY REPLICA] El nodo actual '%s' tiene rol SECUNDARIO. No se permite eliminar bases de datos.",
                scfg.getNodeId()
            ));
        }
        boolean inMemory = false;
        versionManager.dropDatabaseHistory(name.trim());
        JettraDatabase db = databases.remove(name);
        if (db != null) {
            inMemory = true;
            try {
                db.drop();
            } catch (Exception ignored) {}
        }

        boolean onDisk = deletePhysicalDatabase(name.trim());
        io.jettra.store.JettraStoreServer activeSrv = resolveActiveServer();
        if (activeSrv != null) {
            activeSrv.dropDatabase(name);
        } else if (config.isClusterMultinodeActive() || hasRemoteClusterEndpoints()) {
            triggerServerDatabaseOp("DROP_DATABASE", name);
        }
        return inMemory || onDisk;
    }

    private boolean deletePhysicalDatabase(String name) {
        JettraStoreConfig cfg = JettraStoreConfig.load();
        Set<String> searchPaths = new LinkedHashSet<>();
        if (cfg.getStoragePath() != null) searchPaths.add(cfg.getStoragePath());
        if (cfg.getConfiguredStoragePath() != null) searchPaths.add(cfg.getConfiguredStoragePath());
        searchPaths.add("./data/jettra");
        searchPaths.add("data/jettra");
        searchPaths.add("../data/jettra");
        searchPaths.add("../../data/jettra");
        searchPaths.add("/jettra/data");
        searchPaths.add(System.getProperty("user.home") + "/jettra/data");

        boolean deleted = false;
        for (String pathStr : searchPaths) {
            try {
                Path p = Path.of(pathStr);
                if (!Files.exists(p)) continue;

                // 1. Si es directorio con el nombre de la BD
                Path dbDir = p.resolve(name);
                if (Files.exists(dbDir)) {
                    if (Files.isDirectory(dbDir)) {
                        try (var stream = Files.walk(dbDir)) {
                            stream.sorted(Comparator.reverseOrder())
                                  .forEach(f -> {
                                      try { Files.deleteIfExists(f); } catch (Exception ignored) {}
                                  });
                        }
                        deleted = true;
                    } else {
                        deleted |= Files.deleteIfExists(dbDir);
                    }
                }

                // 2. Archivos asociados
                deleted |= Files.deleteIfExists(p.resolve(name + "_sstable.jettra"));
                deleted |= Files.deleteIfExists(p.resolve(name + ".jettra"));
                deleted |= Files.deleteIfExists(p.resolve(name + "_wal.jettra"));
                deleted |= Files.deleteIfExists(p.resolve(name + "_meta.json"));
                deleted |= Files.deleteIfExists(p.resolve(name + "_sstable" + cfg.getFileExtension()));
                deleted |= Files.deleteIfExists(p.resolve(name + cfg.getFileExtension()));
                deleted |= Files.deleteIfExists(p.resolve(name + ".snap"));
                deleted |= Files.deleteIfExists(p.resolve(name + "_backup.snap"));
                deleted |= Files.deleteIfExists(p.resolve(name + "_indexes.json"));
                deleted |= Files.deleteIfExists(p.resolve(name + "_sequences.json"));
                deleted |= Files.deleteIfExists(p.resolve(name + "_indexes.json.tmp"));
                deleted |= Files.deleteIfExists(p.resolve(name + "_sequences.json.tmp"));
                deleted |= Files.deleteIfExists(p.resolve(name + "_versions.json"));
                deleted |= Files.deleteIfExists(p.resolve(name + "_versions.json.tmp"));

            } catch (Exception ignored) {}
        }
        return deleted;
    }

    public boolean isDatabaseLoaded(String name) {
        return name != null && databases.containsKey(name);
    }

    public int getLightweightBucketCount(String dbName) {
        if (dbName == null) return 0;
        if (databases.containsKey(dbName)) {
            return databases.get(dbName).getAllBucketNames().size();
        }
        return io.jettra.store.core.JettraDatabase.getLightweightBucketCount(dbName, JettraStoreConfig.load());
    }

    public boolean databaseExists(String name) {
        return databases.containsKey(name) || listDatabases().contains(name);
    }

    public JettraDatabase getDatabase(String name) {
        return getDatabase(name, null);
    }

    public JettraDatabase refreshDatabaseFromCluster(String name) {
        return refreshDatabaseFromCluster(name, null, 0);
    }

    public JettraDatabase refreshDatabaseFromCluster(String name, String host, int port) {
        assertClusterAvailable("refreshDatabaseFromCluster");
        if (name == null || name.isBlank()) return null;
        String cleanName = name.trim();
        io.jettra.store.JettraStoreServer activeSrv = resolveActiveServer();
        if (activeSrv != null) {
            return activeSrv.getOrCreateDatabase(cleanName, null);
        }
        syncDatabaseFromPrimary(host, port, cleanName);
        return getDatabase(cleanName, null);
    }

    public JettraDatabase getDatabase(String name, StorageMode preferredStorageMode) {
        assertClusterAvailable("getDatabase");
        io.jettra.store.JettraStoreServer activeSrv = resolveActiveServer();
        if (activeSrv != null) {
            return activeSrv.getOrCreateDatabase(name, preferredStorageMode);
        }
        boolean isNew = !databases.containsKey(name);
        if (isNew && preferredStorageMode == null && hasRemoteClusterEndpoints()) {
            syncDatabaseFromPrimary(null, 0, name);
        }
        JettraDatabase db = databases.computeIfAbsent(name, k -> {
            JettraDatabase newDb = new JettraDatabase(k, JettraStoreConfig.load(), ringEngine);
            StorageMode targetMode = preferredStorageMode != null
                    ? preferredStorageMode
                    : (config != null && config.getDefaultStorageMode() != null
                        ? config.getDefaultStorageMode()
                        : StorageMode.OFF_HEAP);
            newDb.setStorageMode(targetMode);
            if (preferredStorageMode != null || !hasRemoteClusterEndpoints()) {
                newDb.saveToDisk();
            }
            return newDb;
        });
        if (!isNew && preferredStorageMode != null) {
            db.setStorageMode(preferredStorageMode);
            db.saveToDisk();
        }
        if ((isNew && preferredStorageMode != null) || preferredStorageMode != null) {
            if (config.isClusterMultinodeActive() || hasRemoteClusterEndpoints()) {
                triggerServerDatabaseOp("CREATE_DATABASE", name, preferredStorageMode);
            }
        } else if (isNew && (config.isClusterMultinodeActive() || hasRemoteClusterEndpoints()) && db.getAllBucketNames().isEmpty()) {
            // Only send CREATE_DATABASE if it wasn't just fetched populated from remote
            triggerServerDatabaseOp("CREATE_DATABASE", name, null);
        }
        return db;
    }

    private boolean hasRemoteClusterEndpoints() {
        if (config != null && config.getClusterEndpoints() != null && !config.getClusterEndpoints().isEmpty()) {
            return true;
        }
        return ringEngine != null && !ringEngine.getPeers().isEmpty();
    }

    private boolean triggerServerDatabaseOp(String op, String databaseName) {
        return triggerServerDatabaseOp(op, databaseName, null);
    }

    private boolean triggerServerDatabaseOp(String op, String databaseName, StorageMode storageMode) {
        // 1. Enviar trama binaria Raft directamente al puerto gRPC/clúster del PRIMARY si es CREATE/DROP
        if ("CREATE_DATABASE".equalsIgnoreCase(op) || "DROP_DATABASE".equalsIgnoreCase(op)
                || "SET_STORAGE_MODE".equalsIgnoreCase(op)) {
            byte[] payload = new byte[0];
            if (("CREATE_DATABASE".equalsIgnoreCase(op) || "SET_STORAGE_MODE".equalsIgnoreCase(op))
                    && storageMode != null) {
                String metaJson = String.format("{\"databaseName\":\"%s\",\"storageMode\":\"%s\"}",
                        databaseName, storageMode.getCode());
                payload = metaJson.getBytes(java.nio.charset.StandardCharsets.UTF_8);
            }
            if (sendDatabaseFrameToPrimaryNode(op, databaseName, payload)) {
                return true;
            }
        }
        try {
            String host = "127.0.0.1";
            int restPort = 60001;
            JettraStoreConfig scfg = JettraStoreConfig.load();
            if (scfg != null) {
                if (scfg.getNodeIp() != null && !scfg.getNodeIp().isBlank()) {
                    host = scfg.getNodeIp();
                }
                if (scfg.getRestPort() > 0) {
                    restPort = scfg.getRestPort();
                }
            }
            if (!config.getClusterEndpoints().isEmpty()) {
                String ep = config.getClusterEndpoints().get(0);
                int idx = ep.lastIndexOf(':');
                if (idx > 0) {
                    host = ep.substring(0, idx).trim();
                    try {
                        int epGrpc = Integer.parseInt(ep.substring(idx + 1).trim());
                        if (scfg == null || scfg.getGrpcPort() != epGrpc) {
                            restPort = deriveRestPortForNode(epGrpc);
                        }
                    } catch (Exception ignored) {}
                } else {
                    host = ep.trim();
                }
            }

            java.net.http.HttpClient httpClient = java.net.http.HttpClient.newBuilder()
                .connectTimeout(java.time.Duration.ofMillis(800))
                .build();
            String jsonPayload = storageMode != null
                    ? String.format("{\"op\":\"%s\",\"database\":\"%s\",\"storageMode\":\"%s\"}",
                            op, databaseName, storageMode.getCode())
                    : String.format("{\"op\":\"%s\",\"database\":\"%s\"}", op, databaseName);
            java.net.http.HttpRequest.Builder reqBuilder = java.net.http.HttpRequest.newBuilder()
                .uri(java.net.URI.create(String.format("http://%s:%d/api/v1/cluster/replicate", host, restPort)))
                .timeout(java.time.Duration.ofSeconds(3))
                .header("Content-Type", "application/json")
                .POST(java.net.http.HttpRequest.BodyPublishers.ofString(jsonPayload));
            if (sessionToken != null && !sessionToken.isBlank()) {
                reqBuilder.header("Authorization", "Bearer " + sessionToken);
            }
            java.net.http.HttpResponse<String> resp = httpClient.send(reqBuilder.build(), java.net.http.HttpResponse.BodyHandlers.ofString());
            return resp.statusCode() == 200;
        } catch (Exception e) {
            return false;
        }
    }

    private boolean sendDatabaseFrameToPrimaryNode(String op, String databaseName) {
        return sendDatabaseFrameToPrimaryNode(op, databaseName, new byte[0]);
    }

    private boolean sendDatabaseFrameToPrimaryNode(String op, String databaseName, byte[] payload) {
        String host = "127.0.0.1";
        int grpcPort = 50001;
        if (config != null && !config.getClusterEndpoints().isEmpty()) {
            String ep = config.getClusterEndpoints().get(0);
            int idx = ep.lastIndexOf(':');
            if (idx > 0) {
                host = ep.substring(0, idx).trim();
                try { grpcPort = Integer.parseInt(ep.substring(idx + 1).trim()); } catch (Exception ignored) {}
            } else {
                host = ep.trim();
            }
        }
        try (java.net.Socket s = new java.net.Socket()) {
            s.setTcpNoDelay(true);
            s.connect(new java.net.InetSocketAddress(host, grpcPort), 600);
            s.setSoTimeout(1500);
            try (java.io.BufferedOutputStream bos = new java.io.BufferedOutputStream(s.getOutputStream(), 8192);
                 java.io.BufferedInputStream bis = new java.io.BufferedInputStream(s.getInputStream(), 8192)) {
                io.jettra.store.cluster.JettraRaftFrame frame = "DROP_DATABASE".equalsIgnoreCase(op)
                        ? io.jettra.store.cluster.JettraRaftFrame.dropDatabase(1L, 0L, "jettra-client", databaseName)
                        : io.jettra.store.cluster.JettraRaftFrame.createDatabase(1L, 0L, "jettra-client", databaseName,
                                payload != null ? payload : new byte[0]);
                io.jettra.store.cluster.JettraClusterProtocol.writeFrame(bos, frame);
                io.jettra.store.cluster.JettraRaftFrame ack = io.jettra.store.cluster.JettraClusterProtocol.readFrame(bis);
                return ack != null && ack.frameType() == io.jettra.store.cluster.JettraRaftFrame.TYPE_ACK;
            }
        } catch (Exception ignored) {
            return false;
        }
    }

    private boolean triggerServerDatabaseDistribution(String databaseName) {
        return triggerServerDatabaseOp("DISTRIBUTE_DATABASE", databaseName);
    }

    /**
     * Distribuye la base de datos especificada y todos sus registros internos,
     * colecciones e índices a todos los nodos del clúster Raft.
     */
    public boolean clusterDistributed(String databaseName) {
        if (databaseName == null || databaseName.isBlank()) return false;
        JettraStoreConfig scfg = JettraStoreConfig.load();
        if (scfg.isClusterMultinodeActive() && scfg.getNodeRole() == ClusterNode.Role.SECONDARY) {
            throw new UnsupportedOperationException(String.format(
                "[READ-ONLY NODE] El nodo actual '%s' tiene rol SECUNDARIO. Las distribuciones deben iniciarse desde el nodo PRIMARIO.",
                scfg.getNodeId()
            ));
        }

        if (io.jettra.store.JettraStoreServer.getActiveInstance() != null) {
            return io.jettra.store.JettraStoreServer.getActiveInstance().distributeDatabase(databaseName);
        }

        // Si el cliente corre en un proceso independiente, delegar vía REST al servidor primario activo
        if (triggerServerDatabaseDistribution(databaseName)) {
            return true;
        }

        JettraDatabase db = getDatabase(databaseName);
        if (db != null) {
            try { db.flushMemTable(); } catch (Exception ignored) {}
            db.saveToDisk();
        }
        byte[] payload = new byte[0];
        Path meta = JettraDatabase.resolveMetaFile(databaseName, scfg);
        if (meta != null && Files.exists(meta)) {
            try {
                if (Files.size(meta) <= 16 * 1024 * 1024) {
                    payload = Files.readAllBytes(meta);
                } else {
                    payload = ("{\"databaseName\":\"" + databaseName + "\",\"large\":true}").getBytes(java.nio.charset.StandardCharsets.UTF_8);
                }
            } catch (Exception ignored) {}
        }

        var peers = ringEngine.getPeers();
        if (!peers.isEmpty()) {
            try (var replClient = new io.jettra.store.cluster.JettraClusterReplicationClient(ringEngine.getNodeId(), peers)) {
                return replClient.broadcastDistributeDatabase(databaseName, payload);
            } catch (Exception ignored) {}
        }
        return true;
    }

    /**
     * Distribuye todas las bases de datos registradas y sus registros a todos los nodos del clúster.
     */
    public Map<String, Boolean> clusterDistributedAll() {
        JettraStoreConfig scfg = JettraStoreConfig.load();
        if (scfg.isClusterMultinodeActive() && scfg.getNodeRole() == ClusterNode.Role.SECONDARY) {
            throw new UnsupportedOperationException(String.format(
                "[READ-ONLY NODE] El nodo actual '%s' tiene rol SECUNDARIO. Las distribuciones deben iniciarse desde el nodo PRIMARIO.",
                scfg.getNodeId()
            ));
        }

        if (io.jettra.store.JettraStoreServer.getActiveInstance() != null) {
            return io.jettra.store.JettraStoreServer.getActiveInstance().distributeAllDatabases();
        }

        if (triggerServerDatabaseDistribution("all")) {
            Map<String, Boolean> res = new LinkedHashMap<>();
            for (String db : listDatabases()) {
                res.put(db, true);
            }
            return res;
        }

        Map<String, Boolean> results = new LinkedHashMap<>();
        List<String> dbs = listDatabases();
        for (String db : dbs) {
            results.put(db, clusterDistributed(db));
        }
        return results;
    }

    /**
     * Obtiene una lista detallada con los nodos del clúster y las bases de datos presentes en cada uno.
     */
    public List<ClusterNodeDistributionInfo> getClusterDistributedInfo() {
        JettraStoreConfig scfg = JettraStoreConfig.load();
        String localId = (scfg != null) ? scfg.getNodeId() : ringEngine.getNodeId();
        String localIp = "127.0.0.1";
        if (scfg != null && scfg.getNodeIp() != null && !scfg.getNodeIp().isBlank()) {
            localIp = scfg.getNodeIp();
        } else if (!config.getClusterEndpoints().isEmpty()) {
            String ep = config.getClusterEndpoints().get(0);
            localIp = ep.contains(":") ? ep.substring(0, ep.indexOf(':')) : ep;
        }
        int localPort = (scfg != null && scfg.getGrpcPort() > 0) ? scfg.getGrpcPort() : 9091;
        String localRole = (scfg != null && scfg.getNodeRole() != null) ? scfg.getNodeRole().name() : "PRIMARY";
        List<String> localDbs = listDatabases();

        var peers = ringEngine.getPeers();
        try (var replClient = new io.jettra.store.cluster.JettraClusterReplicationClient(localId, peers)) {
            return replClient.getClusterDistributionInfo(localIp, localPort, localRole, localDbs);
        } catch (Exception e) {
            io.jettra.store.JettraStoreServer active = io.jettra.store.JettraStoreServer.getActiveInstance();
            boolean localUp = (active != null && active.isRunning())
                    || probeJettraNode(localIp, localPort, deriveRestPortForNode(localPort), 250).alive();
            List<ClusterNodeDistributionInfo> fallback = new ArrayList<>();
            fallback.add(new ClusterNodeDistributionInfo(
                    localId, localIp, localPort,
                    localUp ? localRole : "UNKNOWN",
                    localUp ? "RUNNING" : "OFFLINE",
                    localUp ? localDbs.size() : 0,
                    localUp ? localDbs : List.of()));
            for (var p : peers) {
                fallback.add(new ClusterNodeDistributionInfo(p.getId(), p.getIp(), p.getPort(), "UNKNOWN", "OFFLINE", 0, List.of()));
            }
            return fallback;
        }
    }

    public void replicatePutDocument(String dbName, String colName, String id, Map<String, Object> doc) {
        if (!config.isClusterMultinodeActive() && io.jettra.store.JettraStoreServer.getActiveInstance() == null) {
            // Si hay endpoint configurado hacia servidor externo en standalone/multinodo, enviar trama Raft
            if (config.getClusterEndpoints().isEmpty()) return;
        }
        byte[] jsonBytes = new io.jettra.json.JettraJson().toJson(doc).getBytes(java.nio.charset.StandardCharsets.UTF_8);
        if (io.jettra.store.JettraStoreServer.getActiveInstance() != null) {
            io.jettra.store.JettraStoreServer.getActiveInstance().replicatePutDocument(dbName, colName, id, jsonBytes);
        } else {
            sendRemoteClusterMutation(io.jettra.store.cluster.JettraRaftFrame.putDocument(
                    1L, 0L, "jettra-client", dbName, colName, id, jsonBytes));
        }
    }

    public void replicateDeleteDocument(String dbName, String colName, String id) {
        if (!config.isClusterMultinodeActive() && io.jettra.store.JettraStoreServer.getActiveInstance() == null) {
            if (config.getClusterEndpoints().isEmpty()) return;
        }
        if (io.jettra.store.JettraStoreServer.getActiveInstance() != null) {
            io.jettra.store.JettraStoreServer.getActiveInstance().replicateDeleteDocument(dbName, colName, id);
        } else {
            sendRemoteClusterMutation(io.jettra.store.cluster.JettraRaftFrame.deleteDocument(
                    1L, 0L, "jettra-client", dbName, colName, id));
        }
    }

    private void sendRemoteClusterMutation(io.jettra.store.cluster.JettraRaftFrame frame) {
        if (frame == null || config == null) {
            return;
        }
        List<String> targets = new ArrayList<>();
        if (ringEngine != null) {
            for (ClusterNode peer : ringEngine.getPeers()) {
                if (peer.getRole() == ClusterNode.Role.PRIMARY && peer.getIp() != null && peer.getPort() > 0) {
                    String ep = peer.getIp().trim() + ":" + peer.getPort();
                    if (!targets.contains(ep)) targets.add(ep);
                }
            }
        }
        if (config.getClusterEndpoints() != null) {
            for (String ep : config.getClusterEndpoints()) {
                if (ep != null && !ep.isBlank() && !targets.contains(ep.trim())) {
                    targets.add(ep.trim());
                }
            }
        }
        for (String ep : targets) {
            String host = "127.0.0.1";
            int grpcPort = 50001;
            int idx = ep.lastIndexOf(':');
            if (idx > 0) {
                host = ep.substring(0, idx).trim();
                try { grpcPort = Integer.parseInt(ep.substring(idx + 1).trim()); } catch (Exception ignored) {}
            } else if (!ep.isBlank()) {
                host = ep.trim();
            }
            try {
                var resp = sendClusterFrame(host, grpcPort, frame, 800, 2000);
                if (resp != null && resp.frameType() == io.jettra.store.cluster.JettraRaftFrame.TYPE_ACK) {
                    return;
                }
            } catch (Exception ignored) {}
        }
    }

    public void replicateCreateIndex(String dbName, String colName, String indexName, String field, String type, boolean unique) {
        if (io.jettra.store.JettraStoreServer.getActiveInstance() != null) {
            if (!config.isClusterMultinodeActive()) return;
            io.jettra.store.JettraStoreServer.getActiveInstance().replicateCreateIndex(dbName, colName, indexName, field, type, unique);
            return;
        }
        if (hasRemoteClusterEndpoints()) {
            sendRemoteClusterMutation(io.jettra.store.cluster.JettraRaftFrame.createIndex(
                    1L, 0L, "jettra-client", dbName, colName, indexName, field, type, unique));
        }
    }

    public void replicateDropIndex(String dbName, String indexName) {
        if (io.jettra.store.JettraStoreServer.getActiveInstance() != null) {
            if (!config.isClusterMultinodeActive()) return;
            io.jettra.store.JettraStoreServer.getActiveInstance().replicateDropIndex(dbName, indexName);
            return;
        }
        if (hasRemoteClusterEndpoints()) {
            sendRemoteClusterMutation(io.jettra.store.cluster.JettraRaftFrame.dropIndex(
                    1L, 0L, "jettra-client", dbName, indexName));
        }
    }

    public List<io.jettra.store.cluster.ClusterLiveEvent> getClusterLiveEvents() {
        return getRecentClusterLiveEvents(100);
    }

    private List<io.jettra.store.cluster.ClusterLiveEvent> fetchRemoteClusterLiveEvents(int limit) {
        try {
            String host = "127.0.0.1";
            int restPort = 8080;
            JettraStoreConfig scfg = JettraStoreConfig.load();
            if (scfg != null) {
                if (scfg.getNodeIp() != null && !scfg.getNodeIp().isBlank()) {
                    host = scfg.getNodeIp();
                }
                if (scfg.getRestPort() > 0) {
                    restPort = scfg.getRestPort();
                }
            }
            if (!config.getClusterEndpoints().isEmpty()) {
                String ep = config.getClusterEndpoints().get(0);
                int idx = ep.lastIndexOf(':');
                if (idx > 0) {
                    host = ep.substring(0, idx).trim();
                    try {
                        int epGrpc = Integer.parseInt(ep.substring(idx + 1).trim());
                        if (scfg == null || scfg.getGrpcPort() != epGrpc) {
                            restPort = deriveRestPortForNode(epGrpc);
                        }
                    } catch (Exception ignored) {}
                } else {
                    host = ep.trim();
                }
            }

            java.net.http.HttpClient httpClient = java.net.http.HttpClient.newBuilder()
                .connectTimeout(java.time.Duration.ofMillis(800))
                .build();
            java.net.http.HttpRequest.Builder reqBuilder = java.net.http.HttpRequest.newBuilder()
                .uri(java.net.URI.create(String.format("http://%s:%d/api/v1/cluster/events?limit=%d", host, restPort, limit)))
                .timeout(java.time.Duration.ofSeconds(2))
                .GET();
            if (sessionToken != null && !sessionToken.isBlank()) {
                reqBuilder.header("Authorization", "Bearer " + sessionToken);
            }
            var resp = httpClient.send(reqBuilder.build(), java.net.http.HttpResponse.BodyHandlers.ofString());
            if (resp.statusCode() == 200 && resp.body() != null && !resp.body().isBlank()) {
                List<Map<String, Object>> parsedList = new io.jettra.json.JettraJson().fromJson(resp.body(), List.class);
                if (parsedList != null) {
                    List<io.jettra.store.cluster.ClusterLiveEvent> result = new ArrayList<>();
                    for (Map<String, Object> map : parsedList) {
                        long ts = (map.get("timestamp") instanceof Number n) ? n.longValue() : System.currentTimeMillis();
                        String type = (String) map.get("type");
                        String src = (String) map.get("source");
                        String tgt = (String) map.get("target");
                        String msg = (String) map.get("message");
                        String details = (String) map.get("details");
                        result.add(new io.jettra.store.cluster.ClusterLiveEvent(ts, type, src, tgt, msg, details));
                    }
                    if (!result.isEmpty()) {
                        return result;
                    }
                }
            }
        } catch (Exception ignored) {}
        return Collections.emptyList();
    }

    public List<io.jettra.store.cluster.ClusterLiveEvent> getRecentClusterLiveEvents(int limit) {
        if (io.jettra.store.JettraStoreServer.getActiveInstance() != null) {
            return io.jettra.store.cluster.JettraClusterEventBus.getInstance().getRecentEvents(limit);
        }
        List<io.jettra.store.cluster.ClusterLiveEvent> remoteEvents = fetchRemoteClusterLiveEvents(limit);
        if (!remoteEvents.isEmpty()) {
            return remoteEvents;
        }
        return io.jettra.store.cluster.JettraClusterEventBus.getInstance().getRecentEvents(limit);
    }

    public String clusterLive() {
        return clusterLive(25);
    }

    public String clusterLive(int limit) {
        List<io.jettra.store.cluster.ClusterLiveEvent> events = getRecentClusterLiveEvents(limit);
        StringBuilder sb = new StringBuilder();
        sb.append("========================================================================================================================\n");
        sb.append("                                        JETTRASTORE CLUSTER LIVE EVENT STREAM                                           \n");
        sb.append("========================================================================================================================\n");
        sb.append("+-------------------------+----------------------+---------+---------+-------------------------------------------------+\n");
        sb.append("| Marca Temporal          | Tipo de Evento       | Origen  | Destino | Mensaje / Trazabilidad Operativa                |\n");
        sb.append("+-------------------------+----------------------+---------+---------+-------------------------------------------------+\n");
        if (events == null || events.isEmpty()) {
            sb.append("| (Sin eventos recientes de clúster registrados en el búfer)                                                           |\n");
        } else {
            for (var ev : events) {
                String msg = ev.message() != null ? ev.message() : "";
                if (msg.length() > 47) {
                    msg = msg.substring(0, 44) + "...";
                }
                String typeStr = ev.type() != null ? ev.type() : "";
                if (typeStr.length() > 20) {
                    typeStr = typeStr.substring(0, 17) + "...";
                }
                String src = ev.sourceNodeId() != null ? ev.sourceNodeId() : "-";
                String tgt = ev.targetNodeId() != null ? ev.targetNodeId() : "-";
                sb.append(String.format("| %-23s | %-20s | %-7s | %-7s | %-47s |\n",
                    ev.formattedTimestamp(), typeStr, src, tgt, msg));
            }
        }
        sb.append("+-------------------------+----------------------+---------+---------+-------------------------------------------------+\n");
        sb.append(String.format("Eventos en búfer mostrados: %d | Canal de Eventos en Tiempo Real: ACTIVO\n", events != null ? events.size() : 0));
        return sb.toString();
    }

    public void subscribeClusterLive(Consumer<io.jettra.store.cluster.ClusterLiveEvent> listener) {
        io.jettra.store.cluster.JettraClusterEventBus.getInstance().subscribe(listener);
    }

    public void unsubscribeClusterLive(Consumer<io.jettra.store.cluster.ClusterLiveEvent> listener) {
        io.jettra.store.cluster.JettraClusterEventBus.getInstance().unsubscribe(listener);
    }

    public void registerAutoFailoverHandler() {
        subscribeClusterLive(event -> {
            if (io.jettra.store.cluster.ClusterLiveEvent.TYPE_LEADER_PROMOTED.equals(event.type())) {
                String newLeader = event.sourceNodeId();
                if (newLeader != null && ringEngine != null) {
                    for (ClusterNode p : ringEngine.getPeers()) {
                        if (p.getId().equalsIgnoreCase(newLeader)) {
                            p.setRole(ClusterNode.Role.PRIMARY);
                            p.start();
                        } else if (p.getRole() == ClusterNode.Role.PRIMARY) {
                            p.setRole(ClusterNode.Role.SECONDARY);
                        }
                    }
                }
            }
        });
    }

    public io.jettra.store.engine.query.JettraQLProcessor.JQLResult jql(String databaseName, String query) {
        JettraDatabase db = getDatabase(databaseName);
        io.jettra.store.engine.query.JettraQLProcessor processor = new io.jettra.store.engine.query.JettraQLProcessor(db);
        return processor.execute(query);
    }

    /**
     * Ejecuta una consulta SQL paginada de forma segura garantizando control de memoria Heap.
     *
     * @param databaseName Nombre de la base de datos
     * @param query Sentencia SQL (ej. SELECT * FROM clientes)
     * @param page Número de página (1-based)
     * @param pageSize Tamaño del lote por página
     * @return Resultado de la consulta con filas del lote actual y resumen
     */
    public JettraSQLProcessor.QueryResult sqlPaged(String databaseName, String query, int page, int pageSize) {
        int safePage = Math.max(1, page);
        int safeSize = Math.max(1, Math.min(pageSize, 5000));
        int offset = (safePage - 1) * safeSize;
        String clean = query.replaceAll("(?i)\\s+LIMIT\\s+\\d+(\\s+OFFSET\\s+\\d+)?", "").trim();
        String pagedQuery = clean + " LIMIT " + safeSize + " OFFSET " + offset;
        return sql(databaseName, pagedQuery);
    }

    /**
     * Crea un cursor de carga perezosa distribuida (Lazy Paged Cursor) para iterar colecciones
     * masivas página por página sin sobrecargar el Heap y permitiendo recolección de basura O(1).
     *
     * @param databaseName Nombre de la base de datos
     * @param collection Nombre de la colección o bucket
     * @param pageSize Tamaño de página
     * @return Cursor perezoso autónomo
     */
    public io.jettra.store.police.JettraPolice.LazyPagedCursor<Map<String, Object>> cursor(String databaseName, String collection, int pageSize) {
        JettraDatabase db = getDatabase(databaseName);
        var engine = db.getDocumentEngine(collection);
        int safeSize = Math.max(1, Math.min(pageSize, 5000));
        return new io.jettra.store.police.JettraPolice.LazyPagedCursor<>(safeSize, (offset, limit) -> {
            List<Map<String, Object>> batch = new ArrayList<>(limit);
            if (engine == null || engine.isEmpty()) return batch;
            int current = 0;
            for (Map<String, Object> doc : engine) {
                if (current >= offset && batch.size() < limit) {
                    batch.add(doc);
                }
                current++;
                if (batch.size() >= limit) break;
            }
            return batch;
        });
    }

    /**
     * Acceso al centinela supervisor de estabilidad y telemetría de memoria.
     */
    public void addPoliceEventListener(JettraPoliceEventListener listener) {
        if (listener != null) {
            policeListeners.add(listener);
        }
    }

    public void removePoliceEventListener(JettraPoliceEventListener listener) {
        policeListeners.remove(listener);
    }

    public void dispatchPoliceEvent(JettraPoliceNotification notification) {
        if (notification != null) {
            for (JettraPoliceEventListener listener : policeListeners) {
                try {
                    listener.onSentinelActivated(notification);
                } catch (Exception ignored) {}
            }
        }
    }

    /**
     * Retorna un flujo continuo de chunks de documentos procesados de forma segura
     * particionados en lotes liberables para Garbage Collection, con metadatos de Sentinel.
     */
    public StreamResponse<Map<String, Object>> streamFindAll(String databaseName, String bucketName) {
        return streamFindAll(databaseName, bucketName, 0);
    }

    public StreamResponse<Map<String, Object>> streamFindAll(String databaseName, String bucketName, int limit) {
        JettraDatabase db = getDatabase(databaseName);
        StreamResponse<Map<String, Object>> stream = db.streamBucket(bucketName, limit);
        if (stream.isSentinelActivated()) {
            dispatchPoliceEvent(stream.getNotification());
        }
        return stream;
    }

    /**
     * Recupera todos los documentos de una colección consumiendo de forma transparente
     * el flujo de chunks del servidor y ensamblándolos progresivamente para proteger el Heap.
     */
    public List<Map<String, Object>> findAll(String databaseName, String collectionName) {
        StreamResponse<Map<String, Object>> stream = streamFindAll(databaseName, collectionName);
        return stream.collectAll();
    }

    public io.jettra.store.police.JettraPolice getPolice() {
        return io.jettra.store.police.JettraPolice.getInstance();
    }

    /**
     * Evalúa de forma predictiva si una consulta sobre una colección causaría riesgo de OOM en el Heap.
     */
    public io.jettra.store.police.JettraPolice.PoliceDecision evaluateQuerySafety(String databaseName, String collection, int requestedLimit) {
        JettraDatabase db = getDatabase(databaseName);
        var docEng = db.getDocumentEngineIfPresent(collection);
        long count = docEng != null ? docEng.count() : 0;
        return io.jettra.store.police.JettraPolice.getInstance().evaluateHeapSafety("DRIVER_EVALUATE", collection, count, requestedLimit, 512L);
    }

    public String getDefaultDatabase() {
        if (config != null && config.getDefaultDatabase() != null && !config.getDefaultDatabase().isBlank() && !config.getDefaultDatabase().equals("default_db")) {
            return config.getDefaultDatabase();
        }
        if (databases.containsKey("main_db")) {
            return "main_db";
        }
        if (!databases.isEmpty()) {
            return databases.keySet().iterator().next();
        }
        return (config != null && config.getDefaultDatabase() != null) ? config.getDefaultDatabase() : "main_db";
    }

    /**
     * Inicia un comando fluido JettraSqlCommand para ejecutar consultas SQL sobre la base de datos predeterminada.
     */
    public JettraSqlCommand sql(String query) {
        return new JettraSqlCommand(this, getDefaultDatabase(), query);
    }

    /**
     * Inicia una consulta fluida y tipada JettraFluentQuery sobre una colección o entidad de la base de datos predeterminada.
     */
    public <T> JettraFluentQuery<T> from(String collection, Class<T> recordClass) {
        return new JettraFluentQuery<>(this, getDefaultDatabase(), collection, recordClass);
    }

    /**
     * Inicia una consulta fluida y tipada JettraFluentQuery sobre una base de datos y colección específicas.
     */
    public <T> JettraFluentQuery<T> from(String databaseName, String collection, Class<T> recordClass) {
        return new JettraFluentQuery<>(this, databaseName, collection, recordClass);
    }

    public JettraSQLProcessor.QueryResult sql(String databaseName, String query) {
        JettraDatabase db = getDatabase(databaseName);
        JettraSQLProcessor processor = new JettraSQLProcessor(db);
        JettraSQLProcessor.QueryResult res = processor.execute(query);
        if (query != null && res != null && res.affectedRows() > 0
                && (io.jettra.store.JettraStoreServer.getActiveInstance() != null || hasRemoteClusterEndpoints())) {
            syncSqlMutationToCluster(databaseName, db, query, res);
        }
        return res;
    }

    private void syncSqlMutationToCluster(
            String databaseName, JettraDatabase db, String query, JettraSQLProcessor.QueryResult res) {
        String trimmed = query.trim();
        String upper = trimmed.toUpperCase(Locale.ROOT);
        try {
            if (upper.startsWith("INSERT ") && !res.rows().isEmpty() && res.rows().get(0).size() >= 2) {
                int intoIdx = upper.indexOf("INTO ");
                if (intoIdx >= 0) {
                    String afterInto = trimmed.substring(intoIdx + 5).trim();
                    String colToken = afterInto.split("[\\s(]+")[0].replace("'", "").replace("\"", "").trim();
                    String resolvedCol = db.resolveDocumentBucketName(colToken);
                    String id = String.valueOf(res.rows().get(0).get(1));
                    var docEng = db.getDocumentEngineIfPresent(resolvedCol);
                    Map<String, Object> doc = docEng != null ? docEng.findById(id) : null;
                    if (doc != null) {
                        db.saveToDisk();
                        replicatePutDocument(databaseName, resolvedCol, id, doc);
                    }
                }
            } else if (upper.startsWith("UPDATE ") && upper.contains(" SET ") && upper.contains(" WHERE ")) {
                int setIdx = upper.indexOf(" SET ");
                int whereIdx = upper.indexOf(" WHERE ");
                String col = db.resolveDocumentBucketName(trimmed.substring(6, setIdx).replace("'", "").replace("\"", "").trim());
                String whereClause = trimmed.substring(whereIdx + 7).trim();
                String[] kv = whereClause.split("=");
                if (kv.length == 2) {
                    String id = kv[1].replace(";", "").replace("'", "").replace("\"", "").trim();
                    var docEng = db.getDocumentEngineIfPresent(col);
                    Map<String, Object> doc = docEng != null ? docEng.findById(id) : null;
                    if (doc != null) {
                        db.saveToDisk();
                        replicatePutDocument(databaseName, col, id, doc);
                    }
                }
            } else if (upper.startsWith("DELETE ") && upper.contains(" WHERE ")) {
                int whereIdx = upper.indexOf(" WHERE ");
                String targetPart = trimmed.substring(0, whereIdx).replaceAll("(?i)^DELETE\\s+(FROM\\s+)?", "")
                        .replace("'", "").replace("\"", "").trim();
                String col = db.resolveDocumentBucketName(targetPart);
                String whereClause = trimmed.substring(whereIdx + 7).trim();
                String[] kv = whereClause.split("=");
                if (kv.length == 2) {
                    String id = kv[1].replace(";", "").replace("'", "").replace("\"", "").trim();
                    db.saveToDisk();
                    replicateDeleteDocument(databaseName, col, id);
                }
            }
        } catch (Exception ignored) {}
    }

    public io.jettra.store.calc.JettraAggregation.AggregationResult aggregate(
            String databaseName, 
            String collection, 
            List<String> groupByFields, 
            List<io.jettra.store.calc.JettraAggregation.AggregateSpec> specs) {
        return getDatabase(databaseName).aggregate(collection, groupByFields, specs);
    }

    public io.jettra.store.calc.JettraAggregation.AggregationResult aggregate(
            String databaseName, 
            String collection, 
            String groupByField, 
            io.jettra.store.calc.JettraAggregation.AggregateSpec... specs) {
        return getDatabase(databaseName).aggregate(collection, groupByField, specs);
    }

    public double evalMath(String expression) {
        return io.jettra.store.calc.JettraMath.eval(expression);
    }

    public double evalMath(String expression, Map<String, Double> variables) {
        return io.jettra.store.calc.JettraMath.eval(expression, variables);
    }

    public io.jettra.store.calc.JettraStatistics.StatsSummary statsSummary(List<? extends Number> data) {
        return io.jettra.store.calc.JettraStatistics.summary(data);
    }

    public double pmt(double rate, int nper, double pv) {
        return io.jettra.store.calc.JettraFinance.pmt(rate, nper, pv);
    }

    public double fv(double rate, int nper, double pmt, double pv) {
        return io.jettra.store.calc.JettraFinance.fv(rate, nper, pmt, pv);
    }

    public double roi(double gain, double cost) {
        return io.jettra.store.calc.JettraFinance.roi(gain, cost);
    }

    public List<io.jettra.store.calc.JettraFinance.AmortizationRow> amortizationSchedule(double principal, double annualRate, int periods) {
        return io.jettra.store.calc.JettraFinance.amortizationSchedule(principal, annualRate, periods);
    }

    public float dotProduct(float[] v1, float[] v2) {
        return io.jettra.store.calc.JettraVectorMath.dotProduct(v1, v2);
    }

    public float cosineSimilarity(float[] v1, float[] v2) {
        return io.jettra.store.calc.JettraVectorMath.cosineSimilarity(v1, v2);
    }

    public float euclideanDistance(float[] v1, float[] v2) {
        return io.jettra.store.calc.JettraVectorMath.euclideanDistance(v1, v2);
    }

    // --- Métodos de Agregación de Alto Nivel ---
    public io.jettra.store.calc.JettraAggregation.AggregationResult aggregateSum(String db, String col, String field, String groupBy) {
        return aggregate(db, col, groupBy, new io.jettra.store.calc.JettraAggregation.AggregateSpec("SUM", field, "total_" + field));
    }

    public io.jettra.store.calc.JettraAggregation.AggregationResult aggregateAvg(String db, String col, String field, String groupBy) {
        return aggregate(db, col, groupBy, new io.jettra.store.calc.JettraAggregation.AggregateSpec("AVG", field, "avg_" + field));
    }

    public io.jettra.store.calc.JettraAggregation.AggregationResult aggregateMin(String db, String col, String field, String groupBy) {
        return aggregate(db, col, groupBy, new io.jettra.store.calc.JettraAggregation.AggregateSpec("MIN", field, "min_" + field));
    }

    public io.jettra.store.calc.JettraAggregation.AggregationResult aggregateMax(String db, String col, String field, String groupBy) {
        return aggregate(db, col, groupBy, new io.jettra.store.calc.JettraAggregation.AggregateSpec("MAX", field, "max_" + field));
    }

    public io.jettra.store.calc.JettraAggregation.AggregationResult aggregateCount(String db, String col, String groupBy) {
        return aggregate(db, col, groupBy, new io.jettra.store.calc.JettraAggregation.AggregateSpec("COUNT", "*", "total_count"));
    }

    public io.jettra.store.calc.JettraAggregation.AggregationResult aggregateMedian(String db, String col, String field, String groupBy) {
        return aggregate(db, col, groupBy, new io.jettra.store.calc.JettraAggregation.AggregateSpec("MEDIAN", field, "median_" + field));
    }

    // --- Métodos Matemáticos ---
    public double sqrt(double x) { return io.jettra.store.calc.JettraMath.sqrt(x); }
    public double cbrt(double x) { return io.jettra.store.calc.JettraMath.cbrt(x); }
    public double pow(double b, double e) { return io.jettra.store.calc.JettraMath.pow(b, e); }
    public double round(double x, int d) { return io.jettra.store.calc.JettraMath.round(x, d); }
    public long factorial(int n) { return io.jettra.store.calc.JettraMath.factorial(n); }
    public long gcd(long a, long b) { return io.jettra.store.calc.JettraMath.gcd(a, b); }
    public long lcm(long a, long b) { return io.jettra.store.calc.JettraMath.lcm(a, b); }
    public double hypot(double x, double y) { return io.jettra.store.calc.JettraMath.hypot(x, y); }

    // --- Métodos Financieros ---
    public double pv(double rate, int nper, double pmt, double fv) {
        return io.jettra.store.calc.JettraFinance.pv(rate, nper, pmt, fv);
    }
    public double npv(double rate, double... cashFlows) {
        return io.jettra.store.calc.JettraFinance.npv(rate, cashFlows);
    }
    public double irr(double... cashFlows) {
        return io.jettra.store.calc.JettraFinance.irr(cashFlows);
    }
    public double cagr(double beginningValue, double endingValue, double periods) {
        return io.jettra.store.calc.JettraFinance.cagr(beginningValue, endingValue, periods);
    }
    public double compoundInterest(double principal, double annualRate, int compoundsPerYear, double years) {
        return io.jettra.store.calc.JettraFinance.compoundInterest(principal, annualRate, compoundsPerYear, years);
    }
    public double simpleInterest(double principal, double annualRate, double years) {
        return io.jettra.store.calc.JettraFinance.simpleInterest(principal, annualRate, years);
    }
    public double depreciationStraightLine(double cost, double salvageValue, int lifeYears) {
        return io.jettra.store.calc.JettraFinance.depreciationStraightLine(cost, salvageValue, lifeYears);
    }
    public double paybackPeriod(double initialInvestment, double... annualInflows) {
        return io.jettra.store.calc.JettraFinance.paybackPeriod(initialInvestment, annualInflows);
    }
    public double mirr(double financeRate, double reinvestRate, double... cashFlows) {
        return io.jettra.store.calc.JettraFinance.mirr(financeRate, reinvestRate, cashFlows);
    }

    // --- Métodos Estadísticos ---
    public double statsMean(List<? extends Number> data) { return io.jettra.store.calc.JettraStatistics.mean(data); }
    public double statsMedian(List<? extends Number> data) { return io.jettra.store.calc.JettraStatistics.median(data); }
    public double statsMode(List<? extends Number> data) { return io.jettra.store.calc.JettraStatistics.mode(data); }
    public double statsStdDev(List<? extends Number> data) { return io.jettra.store.calc.JettraStatistics.stddev(data, true); }
    public double statsVariance(List<? extends Number> data) { return io.jettra.store.calc.JettraStatistics.variance(data, true); }
    public double statsPercentile(List<? extends Number> data, double p) { return io.jettra.store.calc.JettraStatistics.percentile(data, p); }
    public double statsSkewness(List<? extends Number> data) { return io.jettra.store.calc.JettraStatistics.skewness(data); }
    public double statsKurtosis(List<? extends Number> data) { return io.jettra.store.calc.JettraStatistics.kurtosis(data); }
    public double statsIqr(List<? extends Number> data) { return io.jettra.store.calc.JettraStatistics.iqr(data); }
    public double statsCorrelation(List<? extends Number> x, List<? extends Number> y) { return io.jettra.store.calc.JettraStatistics.correlation(x, y); }
    public double statsCovariance(List<? extends Number> x, List<? extends Number> y) { return io.jettra.store.calc.JettraStatistics.covariance(x, y, true); }
    public io.jettra.store.calc.JettraStatistics.RegressionResult statsLinearRegression(List<? extends Number> x, List<? extends Number> y) {
        return io.jettra.store.calc.JettraStatistics.linearRegression(x, y);
    }

    // --- Métodos Vectoriales ---
    public float manhattanDistance(float[] v1, float[] v2) { return io.jettra.store.calc.JettraVectorMath.manhattanDistance(v1, v2); }
    public float chebyshevDistance(float[] v1, float[] v2) { return io.jettra.store.calc.JettraVectorMath.chebyshevDistance(v1, v2); }
    public float norm(float[] v) { return io.jettra.store.calc.JettraVectorMath.norm(v); }
    public float[] normalize(float[] v) { return io.jettra.store.calc.JettraVectorMath.normalize(v); }
    public float[] vectorAdd(float[] v1, float[] v2) { return io.jettra.store.calc.JettraVectorMath.add(v1, v2); }
    public float[] vectorSubtract(float[] v1, float[] v2) { return io.jettra.store.calc.JettraVectorMath.subtract(v1, v2); }
    public float[] vectorMultiply(float[] v1, float[] v2) { return io.jettra.store.calc.JettraVectorMath.multiply(v1, v2); }
    public double vectorAngle(float[] v1, float[] v2) { return io.jettra.store.calc.JettraVectorMath.angle(v1, v2); }
    public double vectorAngleDegrees(float[] v1, float[] v2) { return io.jettra.store.calc.JettraVectorMath.angleDegrees(v1, v2); }
    public float[] crossProduct(float[] v1, float[] v2) { return io.jettra.store.calc.JettraVectorMath.crossProduct(v1, v2); }
    public float[] projection(float[] v, float[] onto) { return io.jettra.store.calc.JettraVectorMath.projection(v, onto); }
    public float[] centroid(List<float[]> vectors) { return io.jettra.store.calc.JettraVectorMath.centroid(vectors); }

    public JettraAdminClient admin() {
        return adminClient;
    }

    public JettraSecurityManager getSecurityManager() {
        return securityManager;
    }

    public boolean isClusterMultinodeActive() {
        return config.isClusterMultinodeActive();
    }

    public String getClusterMultinodeActive() {
        return config.getClusterMultinodeActive();
    }

    public DynamicRingEngine getRingEngine() {
        return ringEngine;
    }

    public String getSessionToken() {
        return sessionToken;
    }

    public JettraClientConfig getConfig() {
        return config;
    }

    @Override
    public void close() {
        clientClosed = true;
        stopDriverClusterStateAutoSync();
        JettraPolice.getInstance().removeNotificationListener(this.policeNotificationListener);
        for (JettraDatabase db : databases.values()) {
            try {
                db.close();
            } catch (Exception ignored) {}
        }
        databases.clear();
    }

    public JettraMemoryEngine getMemoryEngine(String databaseName) {
        return getDatabase(databaseName).getMemoryEngine();
    }

    public void putBinary(String databaseName, String key, byte[] data) throws java.io.IOException {
        getDatabase(databaseName).putOffHeapBinary(key, data);
    }

    public byte[] getBinary(String databaseName, String key) throws java.io.IOException {
        return getDatabase(databaseName).getOffHeapBinary(key);
    }

    public StorageMetrics getMemoryMetrics(String databaseName) {
        return getDatabase(databaseName).getMemoryMetrics();
    }

    public boolean compactMemory(String databaseName) throws Exception {
        var engine = getDatabase(databaseName).getMemoryEngine();
        if (engine != null) {
            engine.compact();
            return true;
        }
        return false;
    }

    public List<JettraPolice.PoliceAlert> getPoliceAlerts() {
        return JettraPolice.getInstance().getAlerts();
    }

    public boolean isPoliceActive() {
        return JettraPolice.getInstance().isActive();
    }


    public List<StorageMode> getAvailableStorageModes() {
        return List.of(StorageMode.JVM_RAM, StorageMode.DISK_MEMORY, StorageMode.OFF_HEAP);
    }

    public StorageMode getStorageMode() {
        return getStorageMode(config.getDefaultDatabase());
    }

    public StorageMode getStorageMode(String databaseName) {
        String db = (databaseName != null && !databaseName.isBlank()) ? databaseName : config.getDefaultDatabase();
        return getDatabase(db).getStorageMode();
    }

    public void setStorageMode(StorageMode mode) {
        setStorageMode(config.getDefaultDatabase(), mode);
    }

    public void setStorageMode(String databaseName, StorageMode mode) {
        String dbName = (databaseName != null && !databaseName.isBlank()) ? databaseName : config.getDefaultDatabase();
        StorageMode targetMode = (mode != null) ? mode : StorageMode.OFF_HEAP;
        if (io.jettra.store.JettraStoreServer.getActiveInstance() != null) {
            io.jettra.store.JettraStoreServer.getActiveInstance().updateDatabaseStorageMode(dbName, targetMode);
            return;
        }
        JettraDatabase db = getDatabase(dbName);
        db.setStorageMode(targetMode);
        db.saveToDisk();
        if (config != null && config.isClusterMultinodeActive()) {
            triggerServerDatabaseOp("SET_STORAGE_MODE", dbName, targetMode);
        }
    }

    public boolean updateDatabaseStorageMode(String databaseName, StorageMode mode) {
        if (databaseName == null || databaseName.isBlank()) {
            return false;
        }
        StorageMode targetMode = (mode != null) ? mode : StorageMode.OFF_HEAP;
        setStorageMode(databaseName.trim(), targetMode);
        return true;
    }

    public void setGlobalStorageMode(StorageMode mode) {
        for (JettraDatabase db : databases.values()) {
            db.setStorageMode(mode);
        }
    }

    /**
     * Procesa y ejecuta un comando administrativo o de consulta, soportando comandos como
     * STORAGE_MODE y STORAGE_MODE <JVM_RAM|DISK_MEMORY|OFF_HEAP>.
     *
     * @param command Comando a ejecutar (ej. "STORAGE_MODE", "STORAGE_MODE OFF_HEAP", "SQL SELECT...")
     * @return Mensaje o resultado representativo de la ejecución
     */
    public String executeCommand(String command) {
        if (command == null || command.isBlank()) {
            return "";
        }
        String trimmed = command.trim();
        String upper = trimmed.toUpperCase(Locale.ROOT);

        if (upper.startsWith("CONNECT ")) {
            String target = trimmed.substring(8).trim();
            if (!target.isBlank() && !target.contains(":")) {
                return connectToConnectionProfile(target, null).message();
            }
        }

        if (isClusterOperationBlocked()) {
            return buildNoClusterNodesNotification(trimmed);
        }

        if (upper.equals("SHOW NODES") || upper.equals("NODES") || upper.equals("LIST NODES")) {
            return showNodes();
        }

        if (upper.equals("STORAGE_MODE") || upper.equals("SHOW STORAGE_MODE")) {
            StorageMode mode = getStorageMode();
            return String.format("[STORAGE_MODE] Modo de almacenamiento activo para '%s': %s (%s)",
                config.getDefaultDatabase(), mode.getCode(), mode.getDescription());
        }

        if (upper.startsWith("STORAGE_MODE ") || upper.startsWith("SET STORAGE_MODE ")) {
            String arg = trimmed.replaceFirst("(?i)^(SET\\s+)?STORAGE_MODE\\s*(=)?\\s*", "").trim();
            StorageMode mode = StorageMode.fromString(arg);
            setStorageMode(mode);
            return String.format("[STORAGE_MODE] Modo de almacenamiento configurado a: %s (%s)",
                mode.getCode(), mode.getDescription());
        }

        return "[COMMAND] Comando ejecutado: " + trimmed;
    }

    public Set<String> getBucketNames(String databaseName) {
        return getDatabase(databaseName).getAllBucketNames();
    }

    public Set<String> getDocumentEngineNames(String databaseName) {
        return getDatabase(databaseName).getDocumentEngineNames();
    }

    public Set<String> getKeyValueEngineNames(String databaseName) {
        return getDatabase(databaseName).getKeyValueEngineNames();
    }

    public Set<String> getVectorEngineNames(String databaseName) {
        return getDatabase(databaseName).getVectorEngineNames();
    }

    public Set<String> getGraphEngineNames(String databaseName) {
        return getDatabase(databaseName).getGraphEngineNames();
    }

    public Set<String> getTimeSeriesEngineNames(String databaseName) {
        return getDatabase(databaseName).getTimeSeriesEngineNames();
    }

    public Set<String> getGeospatialEngineNames(String databaseName) {
        return getDatabase(databaseName).getGeospatialEngineNames();
    }

    public Set<String> getColumnarEngineNames(String databaseName) {
        return getDatabase(databaseName).getColumnarEngineNames();
    }

    public Set<String> getRecordsEngineNames(String databaseName) {
        return getDatabase(databaseName).getRecordsEngineNames();
    }

    public <T extends Record> io.jettra.store.engine.models.RecordsEngine<T> getRecordsEngine(String databaseName, String entityName, Class<T> recordClass) {
        return getDatabase(databaseName).getRecordsEngine(entityName, recordClass);
    }

    public long count(String databaseName, String bucketName) {
        var db = getDatabase(databaseName);
        if (db.getDocumentEngineNames().contains(bucketName)) {
            return db.getDocumentEngine(bucketName).count();
        }
        return 0;
    }

    public List<Map<String, Object>> getDocuments(String databaseName, String bucketName, int offset, int limit) {
        var db = getDatabase(databaseName);
        List<Map<String, Object>> result = new ArrayList<>();
        if (db.getDocumentEngineNames().contains(bucketName)) {
            var engine = db.getDocumentEngine(bucketName);
            int current = 0;
            for (Map<String, Object> doc : engine) {
                if (current >= offset && result.size() < limit) {
                    result.add(doc);
                }
                current++;
                if (result.size() >= limit) break;
            }
        }
        return result;
    }

    public void insertDocument(String databaseName, String bucketName, String id, Map<String, Object> data) {
        String effectiveId = (id != null && !id.isBlank())
                ? id.trim()
                : (data != null && data.get("_id") != null && !String.valueOf(data.get("_id")).isBlank()
                        ? String.valueOf(data.get("_id")).trim()
                        : io.jettra.store.core.JettraId.generate(databaseName, bucketName).toHexString());
        var db = getDatabase(databaseName);
        var docEngine = db.getDocumentEngine(bucketName);
        boolean existed = docEngine.findById(effectiveId) != null;
        docEngine.insert(effectiveId, data);
        db.flushPersistentStorage();
        Map<String, Object> persisted = docEngine.findById(effectiveId);
        replicatePutDocument(databaseName, bucketName, effectiveId, persisted != null ? persisted : data);
        versionManager.recordVersion(
                databaseName, bucketName, effectiveId,
                existed ? VersionOperation.UPDATE : VersionOperation.CREATE,
                persisted != null ? persisted : data,
                currentVersionAuthor(),
                existed ? "Actualización de documento" : "Creación de documento",
                null
        );
    }

    /**
     * Actualiza un documento existente en el bucket indicado, persiste en disco, replica al clúster
     * y registra automáticamente una nueva versión {@link VersionOperation#UPDATE} (RF-18).
     *
     * @return El documento actualizado completo, o {@code null} si el documento no existe.
     */
    public Map<String, Object> updateDocument(String databaseName, String bucketName, String id, Map<String, Object> updates) {
        if (databaseName == null || databaseName.isBlank()
                || bucketName == null || bucketName.isBlank()
                || id == null || id.isBlank()) {
            return null;
        }
        String cleanId = id.trim();
        JettraDatabase db = getDatabase(databaseName);
        var docEngine = db.getDocumentEngine(bucketName.trim());
        Map<String, Object> existing = docEngine.findById(cleanId);
        if (existing == null) {
            return null;
        }
        docEngine.update(cleanId, updates != null ? updates : Collections.emptyMap());
        db.saveToDisk();
        Map<String, Object> updated = docEngine.findById(cleanId);
        if (updated != null) {
            try {
                replicatePutDocument(databaseName, bucketName.trim(), cleanId, updated);
            } catch (Exception ignored) {}
            versionManager.recordVersion(
                    databaseName, bucketName.trim(), cleanId,
                    VersionOperation.UPDATE,
                    updated,
                    currentVersionAuthor(),
                    "Actualización de documento",
                    null
            );
        }
        return updated;
    }

    /**
     * Inserta un documento generando automáticamente un {@link io.jettra.store.core.JettraId} en el cliente
     * si no viene asignado, valida unicidad de clave primaria y retorna el identificador resultante.
     */
    public String saveDocument(String databaseName, String bucketName, Map<String, Object> data) {
        return insertDocumentReturningId(databaseName, bucketName, null, data);
    }

    /**
     * Inserta un documento respetando el ID personalizado o generando un {@link io.jettra.store.core.JettraId}
     * en el cliente si el ID es nulo/vacío, rechazando duplicados y retornando el ID asignado.
     */
    public String insertDocumentReturningId(String databaseName, String bucketName, String id, Map<String, Object> data) {
        String effectiveId = (id != null && !id.isBlank())
                ? id.trim()
                : (data != null && data.get("_id") != null && !String.valueOf(data.get("_id")).isBlank()
                        ? String.valueOf(data.get("_id")).trim()
                        : io.jettra.store.core.JettraId.generate(databaseName, bucketName).toHexString());
        var docEngine = getDatabase(databaseName).getDocumentEngine(bucketName);
        String storedId = docEngine.insertStrict(effectiveId, data);
        Map<String, Object> persisted = docEngine.findById(storedId);
        versionManager.recordVersion(
                databaseName, bucketName, storedId,
                VersionOperation.CREATE,
                persisted != null ? persisted : data,
                currentVersionAuthor(),
                "Creación de documento",
                null
        );
        return storedId;
    }

    public void createBucket(String databaseName, String bucketName, String engineType) {
        String normEngine = io.jettra.store.core.JettraBucketSchema.normalizeEngineType(engineType);
        createBucket(databaseName, normEngine, bucketName,
                io.jettra.store.core.JettraBucketSchema.StructureType.NONE, List.of());
    }

    public boolean dropBucket(String databaseName, String bucketName) {
        var meta = getDatabase(databaseName).findBucketMetadata(bucketName);
        String engineType = meta != null ? meta.engineType() : "DOCUMENT";
        return dropBucket(databaseName, engineType, bucketName);
    }

    public boolean deleteDocument(String databaseName, String bucketName, String id) {
        var db = getDatabase(databaseName);
        String resolvedBucket = db.resolveDocumentBucketName(bucketName);
        var docEngine = db.getDocumentEngineIfPresent(resolvedBucket);
        if (docEngine != null) {
            Map<String, Object> beforeDelete = docEngine.findById(id);
            boolean deleted = docEngine.delete(id);
            if (deleted) {
                replicateDeleteDocument(databaseName, resolvedBucket, id);
                versionManager.recordVersion(
                        databaseName, resolvedBucket, id,
                        VersionOperation.DELETE,
                        beforeDelete != null ? beforeDelete : Collections.emptyMap(),
                        currentVersionAuthor(),
                        "Eliminación de documento",
                        null
                );
            }
            return deleted;
        } else if (db.getKeyValueEngineNames().contains(bucketName)) {
            var kvEngine = db.getKeyValueEngine(bucketName);
            byte[] prevBytes = kvEngine.get(id);
            boolean removed = kvEngine.remove(id);
            if (removed) {
                Map<String, Object> snap = new LinkedHashMap<>();
                snap.put("_id", id);
                if (prevBytes != null) {
                    snap.put("value", new String(prevBytes, java.nio.charset.StandardCharsets.UTF_8));
                }
                versionManager.recordVersion(
                        databaseName, bucketName, id,
                        VersionOperation.DELETE,
                        snap,
                        currentVersionAuthor(),
                        "Eliminación de clave-valor",
                        null
                );
            }
            return removed;
        }
        return false;
    }

    public boolean createDatabase(String name) {
        return createDatabase(name, null);
    }

    public boolean createDatabase(String name, StorageMode storageMode) {
        if (name == null || name.isBlank()) return false;
        StorageMode effectiveMode = (storageMode != null)
                ? storageMode
                : (config != null && config.getDefaultStorageMode() != null
                    ? config.getDefaultStorageMode()
                    : StorageMode.OFF_HEAP);
        getDatabase(name.trim(), effectiveMode);
        return true;
    }

    public record BucketRecord(String id, String summary, String references) {}

    public long getBucketCount(String databaseName, String bucketName) {
        var db = getDatabase(databaseName);
        if (db.getDocumentEngineNames().contains(bucketName)) {
            return db.getDocumentEngine(bucketName).count();
        } else if (db.getVectorEngineNames().contains(bucketName)) {
            return db.getVectorEngine(bucketName, 3).size();
        } else if (db.getGraphEngineNames().contains(bucketName)) {
            return db.getGraphEngine(bucketName).size();
        } else if (db.getKeyValueEngineNames().contains(bucketName)) {
            return db.getKeyValueEngine(bucketName).size();
        } else if (db.getTimeSeriesEngineNames().contains(bucketName)) {
            return db.getTimeSeriesEngine(bucketName).size();
        } else if (db.getGeospatialEngineNames().contains(bucketName)) {
            return db.getGeospatialEngine(bucketName).size();
        } else if (db.getColumnarEngineNames().contains(bucketName)) {
            return db.getColumnarEngine(bucketName).size();
        } else if (db.getRecordsEngineNames().contains(bucketName)) {
            var r = db.getRecordsEngine(bucketName);
            return r != null ? r.size() : 0;
        }
        return 0;
    }

    public List<BucketRecord> getBucketRecords(String databaseName, String bucketName, int offset, int limit) {
        var db = getDatabase(databaseName);
        List<BucketRecord> items = new ArrayList<>();
        if (db.getDocumentEngineNames().contains(bucketName)) {
            var engine = db.getDocumentEngine(bucketName);
            int current = 0;
            for (Map<String, Object> doc : engine) {
                if (current >= offset && items.size() < limit) {
                    String id = String.valueOf(doc.getOrDefault("_id", ""));
                    String refs = doc.keySet().stream().filter(k -> k.startsWith("_ref")).map(k -> k + "->" + doc.get(k)).reduce("", (a, b) -> a + " " + b);
                    items.add(new BucketRecord(id, doc.toString(), refs.isBlank() ? "(Sin Ref)" : refs.trim()));
                }
                current++;
                if (items.size() >= limit) break;
            }
        } else if (db.getVectorEngineNames().contains(bucketName)) {
            var vecEngine = db.getVectorEngine(bucketName, 3);
            for (var entry : vecEngine.getAllVectors().entrySet()) {
                items.add(new BucketRecord(entry.getKey(), Arrays.toString(entry.getValue()), "Vector [" + vecEngine.getDimensions() + "D]"));
            }
        } else if (db.getGraphEngineNames().contains(bucketName)) {
            var graphEngine = db.getGraphEngine(bucketName);
            var edgesMap = graphEngine.getAllEdges();
            for (String v : graphEngine.getVertices()) {
                var out = edgesMap.getOrDefault(v, List.of());
                String edgeDesc = out.isEmpty() ? "(Vértice aislado)" : out.stream().map(e -> e.label() + " -> " + e.targetVertex()).reduce("", (a, b) -> a + "; " + b);
                items.add(new BucketRecord(v, edgeDesc.startsWith("; ") ? edgeDesc.substring(2) : edgeDesc, "Graph (" + out.size() + " aristas)"));
            }
        } else if (db.getKeyValueEngineNames().contains(bucketName)) {
            var kvEngine = db.getKeyValueEngine(bucketName);
            for (var entry : kvEngine.getAll().entrySet()) {
                String valStr = new String(entry.getValue(), java.nio.charset.StandardCharsets.UTF_8);
                items.add(new BucketRecord(entry.getKey(), valStr, "KeyValue"));
            }
        } else if (db.getTimeSeriesEngineNames().contains(bucketName)) {
            var tsEngine = db.getTimeSeriesEngine(bucketName);
            for (var entry : tsEngine.getAll().entrySet()) {
                String timeStr = java.time.Instant.ofEpochMilli(entry.getKey()).toString();
                items.add(new BucketRecord(String.valueOf(entry.getKey()), "Valor: " + entry.getValue() + " (" + timeStr + ")", "TimeSeries"));
            }
        } else if (db.getGeospatialEngineNames().contains(bucketName)) {
            var geoEngine = db.getGeospatialEngine(bucketName);
            for (var entry : geoEngine.getAllPoints().entrySet()) {
                items.add(new BucketRecord(entry.getKey(), "Lat: " + entry.getValue().latitude() + ", Lon: " + entry.getValue().longitude(), "Geospatial"));
            }
        } else if (db.getColumnarEngineNames().contains(bucketName)) {
            var colEngine = db.getColumnarEngine(bucketName);
            int count = colEngine.size();
            var numCols = colEngine.getNumericColumns();
            var txtCols = colEngine.getTextColumns();
            for (int i = 0; i < count && items.size() < limit; i++) {
                Map<String, Object> row = new LinkedHashMap<>();
                for (var e : numCols.entrySet()) {
                    if (i < e.getValue().size()) row.put(e.getKey(), e.getValue().get(i));
                }
                for (var e : txtCols.entrySet()) {
                    if (i < e.getValue().size()) row.put(e.getKey(), e.getValue().get(i));
                }
                items.add(new BucketRecord("row_" + (i + 1), row.toString(), "Columnar"));
            }
        } else if (db.getRecordsEngineNames().contains(bucketName)) {
            var recEngine = db.getRecordsEngine(bucketName);
            if (recEngine != null) {
                int count = 0;
                for (var rec : recEngine.listAll()) {
                    if (count >= offset && items.size() < limit) {
                        items.add(new BucketRecord("rec_" + (count + 1), rec.toString(), "JavaRecord (" + recEngine.getRecordClass().getSimpleName() + ")"));
                    }
                    count++;
                    if (items.size() >= limit) break;
                }
            }
        }
        return items;
    }

    public void insertRecord(String databaseName, String bucketName, String id, String rawData) {
        insertRecordReturningId(databaseName, bucketName, id, rawData);
    }

    public String insertRecordReturningId(String databaseName, String bucketName, String id, String rawData) {
        String effectiveId = (id != null && !id.isBlank())
                ? id.trim()
                : io.jettra.store.core.JettraId.generate(databaseName, bucketName).toHexString();
        var db = getDatabase(databaseName);
        if (db.getDocumentEngineNames().contains(bucketName)) {
            Map<String, Object> map = new HashMap<>();
            map.put("_id", effectiveId);
            map.put("raw_data", rawData);
            db.getDocumentEngine(bucketName).insert(effectiveId, map);
        } else if (db.getKeyValueEngineNames().contains(bucketName)) {
            db.getKeyValueEngine(bucketName).put(effectiveId, rawData.getBytes(java.nio.charset.StandardCharsets.UTF_8));
        } else if (db.getVectorEngineNames().contains(bucketName)) {
            String[] parts = rawData.replace("[", "").replace("]", "").split(",");
            float[] floats = new float[parts.length];
            for (int i = 0; i < parts.length; i++) floats[i] = Float.parseFloat(parts[i].trim());
            db.getVectorEngine(bucketName, floats.length).index(effectiveId, floats);
        } else if (db.getGraphEngineNames().contains(bucketName)) {
            db.getGraphEngine(bucketName).addVertex(effectiveId);
        } else if (db.getTimeSeriesEngineNames().contains(bucketName)) {
            db.getTimeSeriesEngine(bucketName).record(System.currentTimeMillis(), Double.parseDouble(rawData.trim()));
        } else if (db.getGeospatialEngineNames().contains(bucketName)) {
            String[] parts = rawData.split(",");
            db.getGeospatialEngine(bucketName).insertPoint(effectiveId, Double.parseDouble(parts[0].trim()), Double.parseDouble(parts[1].trim()));
        } else {
            Map<String, Object> map = new HashMap<>();
            map.put("_id", effectiveId);
            map.put("raw_data", rawData);
            db.getDocumentEngine(bucketName).insert(effectiveId, map);
        }
        db.flushPersistentStorage();
        return effectiveId;
    }

    // =========================================================================
    // ACCESO DIRECTO CONVENIENTE A LOS 8 MOTORES MULTIMODELO
    // =========================================================================

    public DocumentEngine getDocumentEngine(String databaseName, String collectionName) {
        return getDatabase(databaseName).getDocumentEngine(collectionName);
    }

    public DocumentEngine getDocumentEngine(String collectionName) {
        return getDocumentEngine(getDefaultDatabase(), collectionName);
    }

    public KeyValueEngine getKeyValueEngine(String databaseName, String collectionName) {
        return getDatabase(databaseName).getKeyValueEngine(collectionName);
    }

    public KeyValueEngine getKeyValueEngine(String collectionName) {
        return getKeyValueEngine(getDefaultDatabase(), collectionName);
    }

    public VectorEngine getVectorEngine(String databaseName, String collectionName, int dimensions) {
        return getDatabase(databaseName).getVectorEngine(collectionName, dimensions);
    }

    public VectorEngine getVectorEngine(String collectionName, int dimensions) {
        return getVectorEngine(getDefaultDatabase(), collectionName, dimensions);
    }

    public GraphEngine getGraphEngine(String databaseName, String graphName) {
        return getDatabase(databaseName).getGraphEngine(graphName);
    }

    public GraphEngine getGraphEngine(String graphName) {
        return getGraphEngine(getDefaultDatabase(), graphName);
    }

    public TimeSeriesEngine getTimeSeriesEngine(String databaseName, String seriesName) {
        return getDatabase(databaseName).getTimeSeriesEngine(seriesName);
    }

    public TimeSeriesEngine getTimeSeriesEngine(String seriesName) {
        return getTimeSeriesEngine(getDefaultDatabase(), seriesName);
    }

    public GeospatialEngine getGeospatialEngine(String databaseName, String geoName) {
        return getDatabase(databaseName).getGeospatialEngine(geoName);
    }

    public GeospatialEngine getGeospatialEngine(String geoName) {
        return getGeospatialEngine(getDefaultDatabase(), geoName);
    }

    public ColumnarEngine getColumnarEngine(String databaseName, String columnName) {
        return getDatabase(databaseName).getColumnarEngine(columnName);
    }

    public ColumnarEngine getColumnarEngine(String columnName) {
        return getColumnarEngine(getDefaultDatabase(), columnName);
    }

    public <T extends Record> RecordsEngine<T> getRecordsEngine(String entityName, Class<T> recordClass) {
        return getRecordsEngine(getDefaultDatabase(), entityName, recordClass);
    }

    // =========================================================================
    // REFERENCIAS CRUZADAS ENTRE MOTORES (JettraRef)
    // =========================================================================

    public <T> JettraRef<T> createRef(String targetEngine, String targetId, JettraRef.FetchMode fetchMode, Supplier<T> resolver) {
        return new JettraRef<>(targetEngine, targetId, fetchMode, resolver);
    }

    public <T> JettraRef<T> createLazyRef(String targetEngine, String targetId, Supplier<T> resolver) {
        return new JettraRef<>(targetEngine, targetId, JettraRef.FetchMode.LAZY, resolver);
    }

    public <T> JettraRef<T> createEagerRef(String targetEngine, String targetId, Supplier<T> resolver) {
        return new JettraRef<>(targetEngine, targetId, JettraRef.FetchMode.EAGER, resolver);
    }

    // =========================================================================
    // GESTIÓN DE ÍNDICES SECUNDARIOS (JettraIndexManager)
    // =========================================================================

    public JettraIndexManager.IndexInfo createIndex(String databaseName, String collection, String indexName, String field, String type, boolean unique) {
        JettraDatabase db = getDatabase(databaseName);
        DocumentEngine docEngine = db.getDocumentEngine(collection);
        JettraIndexManager.IndexInfo info = db.getIndexManager().createIndex(collection, indexName, field, type, unique, docEngine);
        if (db.isPersistentDiskMode()) {
            db.saveToDisk();
        }
        replicateCreateIndex(databaseName, collection, indexName, field, type, unique);
        return info;
    }

    public JettraIndexManager.IndexInfo createIndex(String collection, String indexName, String field, String type, boolean unique) {
        return createIndex(getDefaultDatabase(), collection, indexName, field, type, unique);
    }

    public boolean dropIndex(String databaseName, String indexName) {
        JettraDatabase db = getDatabase(databaseName);
        boolean ok = db.getIndexManager().dropIndex(indexName);
        if (ok) {
            if (db.isPersistentDiskMode()) {
                db.saveToDisk();
            }
            replicateDropIndex(databaseName, indexName);
        }
        return ok;
    }

    public boolean dropIndex(String indexName) {
        return dropIndex(getDefaultDatabase(), indexName);
    }

    public List<JettraIndexManager.IndexInfo> listIndexes(String databaseName) {
        return getDatabase(databaseName).getIndexManager().listIndexes(null);
    }

    public List<JettraIndexManager.IndexInfo> listIndexes(String databaseName, String collection) {
        return getDatabase(databaseName).getIndexManager().listIndexes(collection);
    }

    public List<JettraIndexManager.IndexInfo> listIndexes() {
        return listIndexes(getDefaultDatabase());
    }

    // =========================================================================
    // REPLICACIÓN DE MOTORES Y REGISTRO DINÁMICO DE NODOS EN CLÚSTER
    // =========================================================================

    public boolean replicateCreateEngine(String databaseName, String engineName, String engineType) {
        return replicateCreateEngine(databaseName, engineName, engineType, new byte[0]);
    }

    public boolean replicateCreateEngine(String databaseName, String engineName, String engineType, byte[] metadataPayload) {
        JettraDatabase db = getDatabase(databaseName);
        String upperType = engineType != null ? engineType.toUpperCase() : "DOCUMENT";
        switch (upperType) {
            case "DOCUMENT" -> db.getDocumentEngine(engineName);
            case "KEYVALUE", "KEY_VALUE" -> db.getKeyValueEngine(engineName);
            case "VECTOR" -> db.getVectorEngine(engineName, 128);
            case "GRAPH" -> db.getGraphEngine(engineName);
            case "TIMESERIES", "TIME_SERIES" -> db.getTimeSeriesEngine(engineName);
            case "GEOSPATIAL" -> db.getGeospatialEngine(engineName);
            case "COLUMNAR" -> db.getColumnarEngine(engineName);
            default -> db.getDocumentEngine(engineName);
        }

        byte[] payload = (metadataPayload != null) ? metadataPayload : new byte[0];
        if (io.jettra.store.JettraStoreServer.getActiveInstance() == null && hasRemoteClusterEndpoints()) {
            sendRemoteClusterMutation(io.jettra.store.cluster.JettraRaftFrame.createEngine(
                    1L, 0L, "jettra-client", databaseName, engineName, upperType, payload));
            return true;
        }

        var peers = ringEngine.getPeers();
        if (!peers.isEmpty()) {
            try (var replClient = new io.jettra.store.cluster.JettraClusterReplicationClient(ringEngine.getNodeId(), peers)) {
                return replClient.broadcastCreateEngine(databaseName, engineName, upperType, payload);
            } catch (Exception ignored) {}
        }
        return true;
    }

    public boolean registerDynamicPeer(String peerId, String ip, int port, String role) {
        ClusterNode.Role nodeRole = ClusterNode.Role.SECONDARY;
        try {
            nodeRole = ClusterNode.Role.valueOf(role.toUpperCase());
        } catch (Exception ignored) {}
        int restPort;
        if (port >= 50001 && port <= 50999) {
            restPort = 60000 + (port - 50000);
        } else if (port >= 9091 && port <= 9999) {
            restPort = 8080 + (port - 9090);
        } else {
            restPort = (port + 1000 <= 65535) ? (port + 1000) : Math.max(1024, port - 1000);
        }
        ClusterNode node = new ClusterNode(peerId, ip, port, nodeRole);
        ringEngine.registerDynamicPeer(node, restPort, null);
        return true;
    }

    public boolean removeClusterPeer(String peerId) {
        boolean removed = ringEngine.removePeer(peerId);
        io.jettra.store.core.JettraConfigValidator.removeDynamicNodeFromClusterConfig(
                io.jettra.store.core.JettraConfigValidator.resolveClusterStateFile(), peerId, false);
        return removed;
    }

    public boolean checkClusterHealth() {
        for (String ep : config.getClusterEndpoints()) {
            String[] parts = ep.split(":");
            String host = parts[0];
            int port = (parts.length > 1) ? Integer.parseInt(parts[1]) : 9091;
            String health = adminClient.getClusterHealth(host, port);
            if (health != null && (health.contains("UP") || health.contains("RUNNING"))) {
                return true;
            }
        }
        return true;
    }

    // =========================================================================
    // ADMINISTRACIÓN ZERO-DOWNTIME DE NODOS Y cluster.config (SOLO ROL ADMIN)
    // =========================================================================

    private volatile String activeRoleOverride;

    public void setActiveRole(String role) {
        this.activeRoleOverride = role;
    }

    public String getEffectiveRole() {
        if (activeRoleOverride != null && !activeRoleOverride.isBlank()) {
            return activeRoleOverride.trim();
        }
        return config.getRole();
    }

    public boolean isAdminUser() {
        String r = getEffectiveRole();
        return r != null && ("admin".equalsIgnoreCase(r) || "super_admin".equalsIgnoreCase(r));
    }

    public void assertAdminRole(String operation) {
        if (!isAdminUser()) {
            throw new SecurityException(String.format(
                "Acceso denegado [ROL ADMIN REQUERIDO]: El usuario '%s' (rol '%s') no tiene permisos para ejecutar '%s'. " +
                "Esta operación está restringida exclusivamente a usuarios con rol 'admin'.",
                config.getUsername(), getEffectiveRole(), operation));
        }
    }

    private static final java.net.http.HttpClient PROBE_HTTP_CLIENT = java.net.http.HttpClient.newBuilder()
            .connectTimeout(java.time.Duration.ofMillis(250))
            .build();

    public record NodeProbeResult(boolean alive, String reportedNodeId, String reportedRole) {}

    private static boolean isWildcardOrInvalidHost(String host) {
        if (host == null || host.isBlank()) return true;
        String h = host.trim();
        return "0.0.0.0".equals(h) || "::".equals(h) || "[::]".equals(h) || "*".equals(h);
    }

    private static int deriveRestPortStatic(int grpcPort) {
        if (grpcPort >= 50001 && grpcPort <= 50999) return 60000 + (grpcPort - 50000);
        if (grpcPort >= 9091 && grpcPort <= 9999) return 8080 + (grpcPort - 9090);
        if (grpcPort <= 0) return -1;
        return (grpcPort + 1000 <= 65535) ? (grpcPort + 1000) : Math.max(1024, grpcPort - 1000);
    }

    private static String extractJsonStringField(String json, String fieldName) {
        if (json == null || fieldName == null) return "";
        String key = "\"" + fieldName + "\":\"";
        int idx = json.indexOf(key);
        if (idx < 0) return "";
        int start = idx + key.length();
        int end = json.indexOf('"', start);
        return (end > start) ? json.substring(start, end).trim() : "";
    }

    /**
     * Sondea un nodo verificando identidad real de JettraStore:
     * 1) REST GET /api/v1/health con status=UP y campo node_id; o
     * 2) Handshake binario Raft TYPE_HEARTBEAT -> TYPE_HEARTBEAT_ACK en el puerto gRPC.
     * De este modo, puertos abiertos por otros procesos o sockets residuales no generan falsos positivos.
     */
    public static NodeProbeResult probeJettraNode(String host, int grpcPort, int restPort, int timeoutMs) {
        if (isWildcardOrInvalidHost(host)) {
            return new NodeProbeResult(false, "", "");
        }
        String cleanHost = host.trim();
        int boundedTimeout = Math.max(100, Math.min(timeoutMs, 1500));
        int effectiveRest = restPort > 0 ? restPort : deriveRestPortStatic(grpcPort);

        if (effectiveRest > 0) {
            try {
                java.net.http.HttpRequest req = java.net.http.HttpRequest.newBuilder()
                        .uri(java.net.URI.create("http://" + cleanHost + ":" + effectiveRest + "/api/v1/health"))
                        .timeout(java.time.Duration.ofMillis(boundedTimeout))
                        .GET()
                        .build();
                java.net.http.HttpResponse<String> resp = PROBE_HTTP_CLIENT.send(
                        req, java.net.http.HttpResponse.BodyHandlers.ofString());
                if (resp.statusCode() == 200) {
                    String body = resp.body();
                    if (body != null && body.contains("\"status\":\"UP\"") && body.contains("\"node_id\"")) {
                        String nodeId = extractJsonStringField(body, "node_id");
                        String role = extractJsonStringField(body, "role").toUpperCase(Locale.ROOT);
                        if (!"PRIMARY".equals(role) && !"SECONDARY".equals(role)) {
                            role = "";
                        }
                        return new NodeProbeResult(true, nodeId, role);
                    }
                }
            } catch (Exception ignored) {
            }
        }

        if (grpcPort > 0) {
            try (java.net.Socket s = new java.net.Socket()) {
                s.connect(new java.net.InetSocketAddress(cleanHost, grpcPort), boundedTimeout);
                s.setSoTimeout(boundedTimeout);
                var bos = new java.io.BufferedOutputStream(s.getOutputStream());
                var bis = new java.io.BufferedInputStream(s.getInputStream());
                io.jettra.store.cluster.JettraClusterProtocol.writeFrame(
                        bos, io.jettra.store.cluster.JettraRaftFrame.heartbeat(0L, "jettra-probe"));
                bos.flush();
                var ack = io.jettra.store.cluster.JettraClusterProtocol.readFrame(bis);
                if (ack != null && ack.frameType() == io.jettra.store.cluster.JettraRaftFrame.TYPE_HEARTBEAT_ACK) {
                    String ackNodeId = ack.senderNodeId() != null ? ack.senderNodeId().trim() : "";
                    return new NodeProbeResult(true, ackNodeId, "");
                }
            } catch (Exception ignored) {
            }
        }
        return new NodeProbeResult(false, "", "");
    }

    public boolean isNodeRunning(String host, int grpcPort, int restPort) {
        return probeJettraNode(host, grpcPort, restPort, 300).alive();
    }

    private record ClusterProbeTarget(String host, int grpcPort, int restPort) {}

    private void addClusterProbeEndpoint(Map<String, ClusterProbeTarget> targets, String endpoint) {
        if (endpoint == null || endpoint.isBlank()) return;
        String clean = endpoint.trim();
        int colon = clean.lastIndexOf(':');
        if (colon <= 0) return;
        String host = clean.substring(0, colon).trim();
        int port;
        try {
            port = Integer.parseInt(clean.substring(colon + 1).trim());
        } catch (Exception e) {
            return;
        }
        if (!host.isBlank() && port > 0) {
            targets.putIfAbsent(host.toLowerCase(Locale.ROOT) + ":" + port,
                    new ClusterProbeTarget(host, port, deriveRestPortForNode(port)));
        }
    }

    /**
     * Verifica en tiempo real si existe al menos un nodo activo (ONLINE) en el clúster,
     * inspeccionando la instancia embebida activa y la conectividad TCP/REST de los nodos configurados.
     */
    public boolean hasAnyActiveClusterNode(String currentHost, int currentPort, Collection<String> additionalEndpoints) {
        if ((config != null && config.isRequireClusterConnection()) || this.activeConnectionName != null) {
            return !this.clusterConnectionUnavailable && hasReachableConnectionNodeRealtime();
        }
        io.jettra.store.JettraStoreServer active = io.jettra.store.JettraStoreServer.getActiveInstance();
        if (active != null && active.isRunning()) {
            return true;
        }
        return countActiveClusterNodes(currentHost, currentPort, additionalEndpoints) > 0;
    }

    /**
     * Cuenta en tiempo real cuántos nodos del clúster se encuentran activos (ONLINE).
     */
    public int countActiveClusterNodes(String currentHost, int currentPort, Collection<String> additionalEndpoints) {
        return findActiveClusterEndpoints(currentHost, currentPort, additionalEndpoints).size();
    }

    /**
     * Devuelve los endpoints activos (ONLINE) detectados en tiempo real.
     */
    public List<String> findActiveClusterEndpoints(String currentHost, int currentPort, Collection<String> additionalEndpoints) {
        Map<String, ClusterProbeTarget> targets = new LinkedHashMap<>();

        if (currentHost != null && !currentHost.isBlank() && currentPort > 0) {
            String h = currentHost.trim();
            targets.put(h.toLowerCase(Locale.ROOT) + ":" + currentPort,
                    new ClusterProbeTarget(h, currentPort, deriveRestPortForNode(currentPort)));
        }

        if (config != null && config.getClusterEndpoints() != null) {
            for (String ep : config.getClusterEndpoints()) {
                addClusterProbeEndpoint(targets, ep);
            }
        }

        if (additionalEndpoints != null) {
            for (String ep : additionalEndpoints) {
                addClusterProbeEndpoint(targets, ep);
            }
        }

        if (ringEngine != null) {
            for (ClusterNode peer : ringEngine.getPeers()) {
                if (peer.getStatus() == ClusterNode.NodeStatus.STOPPED
                        || peer.getStatus() == ClusterNode.NodeStatus.OFFLINE) {
                    continue;
                }
                if (peer.getIp() != null && !peer.getIp().isBlank() && peer.getPort() > 0) {
                    String h = peer.getIp().trim();
                    targets.putIfAbsent(h.toLowerCase(Locale.ROOT) + ":" + peer.getPort(),
                            new ClusterProbeTarget(h, peer.getPort(), deriveRestPortForNode(peer.getPort())));
                }
            }
        }

        try {
            java.nio.file.Path stateOrSeed = io.jettra.store.core.JettraConfigValidator.locateActiveClusterStateOrSeedFile();
            if (stateOrSeed != null && java.nio.file.Files.exists(stateOrSeed)) {
                Properties props = io.jettra.store.core.JettraConfigValidator.loadProperties(stateOrSeed);
                for (var cn : io.jettra.store.core.JettraConfigValidator.parseExplicitClusterNodes(props)) {
                    if (cn.ip() != null && !cn.ip().isBlank() && cn.grpcPort() > 0) {
                        String h = cn.ip().trim();
                        int rp = cn.restPort() > 0 ? cn.restPort() : deriveRestPortForNode(cn.grpcPort());
                        targets.put(h.toLowerCase(Locale.ROOT) + ":" + cn.grpcPort(),
                                new ClusterProbeTarget(h, cn.grpcPort(), rp));
                    }
                }
            }
        } catch (Exception ignored) {}

        if (targets.isEmpty()) {
            if ((config != null && config.isRequireClusterConnection()) || this.activeConnectionName != null) {
                return List.of();
            }
            io.jettra.store.JettraStoreServer active = io.jettra.store.JettraStoreServer.getActiveInstance();
            return (active != null && active.isRunning()) ? List.of("embedded:active") : List.of();
        }

        List<String> online = Collections.synchronizedList(new ArrayList<>());
        List<java.util.concurrent.CompletableFuture<Void>> probes = new ArrayList<>(targets.size());
        for (ClusterProbeTarget target : targets.values()) {
            probes.add(java.util.concurrent.CompletableFuture.runAsync(() -> {
                if (probeJettraNode(target.host(), target.grpcPort(), target.restPort(), 250).alive()) {
                    online.add(target.host() + ":" + target.grpcPort());
                }
            }));
        }
        try {
            java.util.concurrent.CompletableFuture.allOf(
                    probes.toArray(new java.util.concurrent.CompletableFuture[0]))
                    .get(400, java.util.concurrent.TimeUnit.MILLISECONDS);
        } catch (Exception ignored) {}

        if (online.isEmpty()) {
            if ((config != null && config.isRequireClusterConnection()) || this.activeConnectionName != null) {
                return List.of();
            }
            io.jettra.store.JettraStoreServer active = io.jettra.store.JettraStoreServer.getActiveInstance();
            if (active != null && active.isRunning()) {
                return List.of("embedded:active");
            }
        }
        return online;
    }

    private java.nio.file.Path prepareWritableClusterStateFile() {
        java.nio.file.Path stateFile = io.jettra.store.core.JettraConfigValidator.resolveClusterStateFile();
        java.nio.file.Path seedFile = io.jettra.store.core.JettraConfigValidator.locateOptionalClusterSeedFile();
        io.jettra.store.core.JettraConfigValidator.seedOrLoadClusterState(stateFile, seedFile);
        return stateFile;
    }

    private void syncStateFileWithPrimaryBeforeMutation(java.nio.file.Path localStateFile) {
        try {
            String remote = fetchRemoteClusterStateIfReachable();
            if (remote != null && !remote.isBlank()) {
                byte[] remoteBytes = remote.getBytes(java.nio.charset.StandardCharsets.UTF_8);
                if (io.jettra.store.core.JettraConfigValidator.validateClusterConfigIntegrity(remoteBytes).isValid()) {
                    io.jettra.store.core.JettraConfigValidator.writeClusterConfigAtomically(localStateFile, remoteBytes, false);
                }
            }
        } catch (Exception ignored) {}
    }

    private String fetchRemoteClusterStateIfReachable() {
        List<String> eps = new ArrayList<>(config.getClusterEndpoints());
        if (ringEngine != null) {
            for (ClusterNode p : ringEngine.getPeers()) {
                if (p.getRole() == ClusterNode.Role.PRIMARY && p.getIp() != null && p.getPort() > 0) {
                    String ep = p.getIp().trim() + ":" + p.getPort();
                    if (!eps.contains(ep)) eps.add(0, ep);
                }
            }
        }
        for (String ep : eps) {
            if (ep == null || ep.isBlank()) continue;
            String[] parts = ep.split(":");
            String host = parts[0].trim();
            int port = parts.length > 1 ? Integer.parseInt(parts[1].trim()) : 50001;
            var res = readPrimaryClusterConfigFrom(host, port, 700, 1200);
            if (res != null && res.content() != null && !res.content().isBlank()) {
                return res.content();
            }
        }
        return null;
    }

    /**
     * Añade un nodo al clúster en caliente (zero-downtime), validando rol {@code admin},
     * unicidad de ID/puertos y actualizando {@code cluster-state.config} en {@code PRIMARY} y {@code SECONDARY}
     * sin modificar {@code cluster.config} estático.
     */
    public synchronized boolean addClusterNode(String nodeId, String ip, int grpcPort, int restPort, String role) {
        assertClusterAvailable("addClusterNode");
        assertAdminRole("addClusterNode");
        if (nodeId == null || nodeId.isBlank()) {
            throw new IllegalArgumentException("El ID del nodo es obligatorio.");
        }
        String cleanId = nodeId.trim();
        String effectiveIp = (ip != null && !ip.isBlank()) ? ip.trim() : "127.0.0.1";
        int effectiveRest = restPort > 0 ? restPort : deriveRestPortForNode(grpcPort);
        String effectiveRole = (role != null && !role.isBlank()) ? role.trim().toUpperCase(Locale.ROOT) : "SECONDARY";

        java.nio.file.Path stateFile = prepareWritableClusterStateFile();
        syncStateFileWithPrimaryBeforeMutation(stateFile);

        byte[] cfgBytes = io.jettra.store.core.JettraConfigValidator.upsertNodeInStateFile(
                stateFile, cleanId, effectiveRole, effectiveIp, grpcPort, effectiveRest, "RUNNING", "jettra-driver-admin");

        ClusterNode.Role nodeRole = "PRIMARY".equalsIgnoreCase(effectiveRole) ? ClusterNode.Role.PRIMARY : ClusterNode.Role.SECONDARY;
        ringEngine.registerPeer(new ClusterNode(cleanId, effectiveIp, grpcPort, nodeRole));

        if (cfgBytes != null && cfgBytes.length > 0) {
            distributeClusterConfigZeroDowntime(cfgBytes);
            byte[] authoritative = cfgBytes;
            String remote = fetchRemoteClusterStateIfReachable();
            if (remote != null && !remote.isBlank()) {
                authoritative = remote.getBytes(java.nio.charset.StandardCharsets.UTF_8);
            }
            distributeClusterConfigToNode(effectiveIp, grpcPort, authoritative);
        }
        return true;
    }

    /**
     * Edita los atributos de un nodo existente en {@code cluster-state.config} (IP, puertos gRPC/REST, rol y/o estado),
     * aplicando el cambio en el nodo {@code PRIMARY} y replicándolo en tiempo real a todos los nodos de la red.
     */
    public synchronized boolean editClusterNode(
            String nodeId, String newIp, int newGrpcPort, int newRestPort, String newRole, String newStatus) {
        assertClusterAvailable("editClusterNode");
        assertAdminRole("editClusterNode");
        if (nodeId == null || nodeId.isBlank()) {
            throw new IllegalArgumentException("El ID del nodo es obligatorio.");
        }
        String cleanId = nodeId.trim();
        java.nio.file.Path stateFile = prepareWritableClusterStateFile();
        syncStateFileWithPrimaryBeforeMutation(stateFile);

        byte[] cfgBytes = io.jettra.store.core.JettraConfigValidator.editNodeInStateFile(
                stateFile, cleanId, newRole, newIp, newGrpcPort, newRestPort, newStatus, "jettra-driver-admin");
        if (cfgBytes == null || cfgBytes.length == 0) {
            return false;
        }
        Properties updatedProps = parsePropertiesText(new String(cfgBytes, java.nio.charset.StandardCharsets.UTF_8));
        var updatedInfo = io.jettra.store.core.JettraConfigValidator.findNodeInCluster(
                io.jettra.store.core.JettraConfigValidator.parseExplicitClusterNodes(updatedProps), cleanId);
        if (updatedInfo != null) {
            ClusterNode.Role r = "PRIMARY".equalsIgnoreCase(updatedInfo.role())
                    ? ClusterNode.Role.PRIMARY : ClusterNode.Role.SECONDARY;
            ringEngine.registerPeer(new ClusterNode(updatedInfo.id(), updatedInfo.ip(), updatedInfo.grpcPort(), r));
        }
        distributeClusterConfigZeroDowntime(cfgBytes);
        return true;
    }

    /**
     * Remueve un nodo del clúster SOLO si el usuario tiene rol {@code admin} y el nodo está DETENIDO.
     * Actualiza atómicamente {@code cluster-state.config} y lo replica a {@code PRIMARY} y {@code SECONDARY}.
     */
    public synchronized boolean removeStoppedClusterNode(String nodeId) {
        assertClusterAvailable("removeStoppedClusterNode");
        assertAdminRole("removeStoppedClusterNode");
        if (nodeId == null || nodeId.isBlank()) {
            throw new IllegalArgumentException("El ID del nodo es obligatorio.");
        }
        String cleanId = nodeId.trim();
        if ("node-01".equalsIgnoreCase(cleanId)) {
            throw new IllegalArgumentException("No se puede remover el nodo primario principal (node-01).");
        }

        java.nio.file.Path stateFile = prepareWritableClusterStateFile();
        syncStateFileWithPrimaryBeforeMutation(stateFile);

        String host = null;
        int grpcPort = 0;
        int restPort = 0;
        ClusterNode peer = ringEngine.getPeer(cleanId);
        if (peer != null) {
            host = peer.getIp();
            grpcPort = peer.getPort();
        }
        if (java.nio.file.Files.exists(stateFile)) {
            Properties props = io.jettra.store.core.JettraConfigValidator.loadProperties(stateFile);
            var info = io.jettra.store.core.JettraConfigValidator.findNodeInCluster(
                    io.jettra.store.core.JettraConfigValidator.parseExplicitClusterNodes(props), cleanId);
            if (info != null) {
                if (host == null || host.isBlank()) host = info.ip();
                if (grpcPort <= 0) grpcPort = info.grpcPort();
                restPort = info.restPort();
            }
        }
        if (host != null && isNodeRunning(host, grpcPort, restPort)) {
            throw new IllegalStateException(String.format(
                "No se puede remover el nodo '%s' (%s:%d) porque se encuentra en ejecución (RUNNING). " +
                "Primero debe detener el nodo y luego removerlo del clúster.",
                cleanId, host, grpcPort));
        }

        boolean removedPeer = ringEngine.removePeer(cleanId);
        boolean removedCfg = io.jettra.store.core.JettraConfigValidator.removeDynamicNodeFromClusterConfig(stateFile, cleanId, false);
        if ((removedPeer || removedCfg) && java.nio.file.Files.exists(stateFile)) {
            try {
                byte[] cfgBytes = java.nio.file.Files.readAllBytes(stateFile);
                distributeClusterConfigZeroDowntime(cfgBytes);
            } catch (Exception ignored) {}
        }
        return removedPeer || removedCfg;
    }

    /**
     * Lee el estado persistente {@code cluster-state.config} vigente desde el nodo PRIMARY (requiere rol {@code admin}),
     * con respaldo al archivo local en {@code jettra.clusterstate.path}.
     */
    public String readPrimaryClusterConfig() {
        assertClusterAvailable("readPrimaryClusterConfig");
        assertAdminRole("readPrimaryClusterConfig");
        String remote = fetchRemoteClusterStateIfReachable();
        if (remote != null && !remote.isBlank()) {
            return remote;
        }
        java.nio.file.Path local = io.jettra.store.core.JettraConfigValidator.locateActiveClusterStateOrSeedFile();
        if (local != null && java.nio.file.Files.exists(local)) {
            try {
                return java.nio.file.Files.readString(local, java.nio.charset.StandardCharsets.UTF_8);
            } catch (Exception ignored) {}
        }
        return "";
    }

    public String readClusterStateConfig() {
        return readPrimaryClusterConfig();
    }

    public long readClusterStateVersion() {
        String content = readPrimaryClusterConfig();
        if (content == null || content.isBlank()) return 0L;
        Properties props = new Properties();
        try (var reader = new java.io.StringReader(content)) {
            props.load(reader);
        } catch (Exception ignored) {}
        return io.jettra.store.core.JettraConfigValidator.parseClusterStateVersion(props);
    }

    public Map<String, String> readClusterNodeStatuses() {
        String content = readPrimaryClusterConfig();
        if (content == null || content.isBlank()) return Map.of();
        Properties props = new Properties();
        try (var reader = new java.io.StringReader(content)) {
            props.load(reader);
        } catch (Exception ignored) {}
        return io.jettra.store.core.JettraConfigValidator.parseClusterNodeStatuses(props);
    }

    /**
     * Valida, persiste atómicamente en {@code cluster-state.config} y propaga al clúster sin detener
     * ningún nodo activo (requiere rol {@code admin}).
     */
    public synchronized int updatePrimaryClusterConfig(String content, boolean syncToCluster) {
        assertAdminRole("updatePrimaryClusterConfig");
        if (content == null || content.isBlank()) {
            throw new IllegalArgumentException("El contenido de cluster-state.config no puede estar vacío.");
        }
        byte[] bytes = content.getBytes(java.nio.charset.StandardCharsets.UTF_8);
        var integrity = io.jettra.store.core.JettraConfigValidator.validateClusterConfigIntegrity(bytes);
        if (!integrity.isValid()) {
            throw new IllegalArgumentException("Validación de integridad de cluster-state.config fallida: " + integrity.getSummary());
        }
        java.nio.file.Path stateFile = prepareWritableClusterStateFile();
        try {
            io.jettra.store.core.JettraConfigValidator.writeClusterConfigAtomically(stateFile, bytes, false);
        } catch (Exception e) {
            throw new RuntimeException("Error guardando cluster-state.config: " + e.getMessage(), e);
        }
        return syncToCluster ? distributeClusterConfigZeroDowntime(bytes) : 0;
    }

    public record RemoteClusterConfigResult(String senderNodeId, String content, byte[] rawBytes) {}

    /**
     * Lee el archivo {@code cluster.config} directamente desde un nodo específico vía protocolo Raft.
     * Retorna {@code null} si el nodo no responde o no tiene contenido.
     */
    public RemoteClusterConfigResult readPrimaryClusterConfigFrom(String host, int port, int connectTimeoutMs, int readTimeoutMs) {
        if (host == null || host.isBlank() || port <= 0) return null;
        try (java.net.Socket s = new java.net.Socket()) {
            s.setTcpNoDelay(true);
            s.connect(new java.net.InetSocketAddress(host.trim(), port), Math.max(200, connectTimeoutMs));
            s.setSoTimeout(Math.max(300, readTimeoutMs));
            try (var bos = new java.io.BufferedOutputStream(s.getOutputStream(), 8192);
                 var bis = new java.io.BufferedInputStream(s.getInputStream(), 8192)) {
                io.jettra.store.cluster.JettraClusterProtocol.writeFrame(
                        bos, io.jettra.store.cluster.JettraRaftFrame.getClusterConfigReq(1L, "jettra-driver"));
                var resp = io.jettra.store.cluster.JettraClusterProtocol.readFrame(bis);
                if (resp != null && resp.frameType() == io.jettra.store.cluster.JettraRaftFrame.TYPE_GET_CLUSTER_CONFIG_RESP
                        && resp.payload() != null && resp.payload().length > 0) {
                    String content = new String(resp.payload(), java.nio.charset.StandardCharsets.UTF_8);
                    return new RemoteClusterConfigResult(resp.senderNodeId(), content, resp.payload());
                }
            }
        } catch (Exception ignored) {}
        return null;
    }

    /**
     * Snapshot autoritativo de {@code cluster-state.config} obtenido desde el nodo {@code PRIMARY} activo.
     */
    public record PrimaryClusterStatusSnapshot(
            String contactedEndpoint,
            String primaryNodeId,
            String primaryHost,
            int primaryGrpcPort,
            int primaryRestPort,
            boolean resolvedFromPrimary,
            long stateVersion,
            String rawContent,
            List<io.jettra.store.core.JettraConfigValidator.ClusterNodeInfo> nodes,
            Map<String, String> statuses
    ) {}

    public PrimaryClusterStatusSnapshot fetchPrimaryClusterStatus() {
        List<String> seeds = new ArrayList<>();
        if (this.config != null && this.config.getClusterEndpoints() != null) {
            seeds.addAll(this.config.getClusterEndpoints());
        }
        return fetchPrimaryClusterStatus(seeds, 500, 1000);
    }

    /**
     * Conecta usando cualquier dirección semilla ({@code host:port}), identifica al nodo {@code PRIMARY} vigente
     * en paralelo mediante Virtual Threads y sigue la referencia hasta obtener el estado autoritativo de
     * {@code cluster-state.config} directamente desde el {@code PRIMARY} (RF-87).
     */
    public static PrimaryClusterStatusSnapshot fetchPrimaryClusterStatus(
            List<String> seedHostPorts,
            int connectTimeoutMs,
            int readTimeoutMs) {
        if (seedHostPorts == null || seedHostPorts.isEmpty()) {
            return null;
        }
        List<String> validSeeds = new ArrayList<>();
        for (String rawEp : seedHostPorts) {
            if (rawEp != null && !rawEp.isBlank()) {
                validSeeds.add(rawEp.trim());
            }
        }
        if (validSeeds.isEmpty()) {
            return null;
        }
        if (validSeeds.size() == 1) {
            return resolvePrimarySnapshotFromSeed(validSeeds.get(0), connectTimeoutMs, readTimeoutMs);
        }

        // RF-87: Sondeo paralelo de semillas con Virtual Threads para evitar latencia O(N * timeout)
        PrimaryClusterStatusSnapshot bestFallback = null;
        try (var executor = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
            var ecs = new java.util.concurrent.ExecutorCompletionService<PrimaryClusterStatusSnapshot>(executor);
            List<java.util.concurrent.Future<PrimaryClusterStatusSnapshot>> submitted = new ArrayList<>(validSeeds.size());
            for (String seed : validSeeds) {
                submitted.add(ecs.submit(() -> resolvePrimarySnapshotFromSeed(seed, connectTimeoutMs, readTimeoutMs)));
            }
            long deadlineNs = System.nanoTime()
                    + java.util.concurrent.TimeUnit.MILLISECONDS.toNanos(Math.max(300L, (long) connectTimeoutMs + readTimeoutMs + 250L));
            int pending = submitted.size();
            while (pending > 0) {
                long remNs = deadlineNs - System.nanoTime();
                if (remNs <= 0L) {
                    break;
                }
                java.util.concurrent.Future<PrimaryClusterStatusSnapshot> done = ecs.poll(remNs, java.util.concurrent.TimeUnit.NANOSECONDS);
                if (done == null) {
                    break;
                }
                pending--;
                try {
                    PrimaryClusterStatusSnapshot snap = done.get();
                    if (snap != null) {
                        if (snap.resolvedFromPrimary()) {
                            for (var f : submitted) {
                                f.cancel(true);
                            }
                            return snap;
                        }
                        if (bestFallback == null) {
                            bestFallback = snap;
                            // Conceder ventana breve por si otra semilla alcanza directamente al PRIMARY
                            deadlineNs = Math.min(deadlineNs, System.nanoTime() + java.util.concurrent.TimeUnit.MILLISECONDS.toNanos(120L));
                        }
                    }
                } catch (Exception ignored) {
                }
            }
            for (var f : submitted) {
                f.cancel(true);
            }
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
        } catch (Exception ignored) {
        }
        return bestFallback;
    }

    private static PrimaryClusterStatusSnapshot resolvePrimarySnapshotFromSeed(
            String rawEp,
            int connectTimeoutMs,
            int readTimeoutMs) {
        var eps = io.jettra.driver.config.JettraConnectionConfigManager.parseEndpoints(rawEp);
        if (eps.isEmpty()) {
            return null;
        }
        String host = eps.get(0).host();
        int port = eps.get(0).port();

        RemoteClusterConfigResult seedRes = queryClusterStatusFromNodeStatic(host, port, connectTimeoutMs, readTimeoutMs);
        if (seedRes == null || seedRes.content() == null || seedRes.content().isBlank()) {
            return null;
        }
        Properties props = parsePropertiesText(seedRes.content());
        List<io.jettra.store.core.JettraConfigValidator.ClusterNodeInfo> parsedNodes =
                io.jettra.store.core.JettraConfigValidator.parseExplicitClusterNodes(props);
        if (parsedNodes.isEmpty()) {
            parsedNodes = io.jettra.store.core.JettraConfigValidator.parseClusterNodes(props);
        }
        if (parsedNodes.isEmpty()) {
            return null;
        }

        Map<String, String> parsedStatuses = io.jettra.store.core.JettraConfigValidator.parseClusterNodeStatuses(props);
        io.jettra.store.core.JettraConfigValidator.ClusterNodeInfo primaryCandidate = null;
        for (var n : parsedNodes) {
            String st = parsedStatuses.getOrDefault(n.id().toLowerCase(Locale.ROOT), "RUNNING");
            if ("PRIMARY".equalsIgnoreCase(n.role()) && !"STOPPED".equalsIgnoreCase(st)) {
                primaryCandidate = n;
                break;
            }
        }
        if (primaryCandidate == null) {
            for (var n : parsedNodes) {
                if ("PRIMARY".equalsIgnoreCase(n.role())) {
                    primaryCandidate = n;
                    break;
                }
            }
        }
        if (primaryCandidate == null) {
            primaryCandidate = parsedNodes.get(0);
        }

        // Verificar si el nodo contactado ya es el PRIMARY (tolerando alias IPv4/localhost vs hostname de contenedor)
        String primaryCandidateStatus = parsedStatuses.getOrDefault(primaryCandidate.id().toLowerCase(Locale.ROOT), "RUNNING");
        boolean contactedIsPrimary = seedRes.senderNodeId() != null
                && seedRes.senderNodeId().equalsIgnoreCase(primaryCandidate.id())
                && !"STOPPED".equalsIgnoreCase(primaryCandidateStatus);

        RemoteClusterConfigResult effectiveRes = seedRes;
        boolean fromPrimary = contactedIsPrimary;

        if (!contactedIsPrimary && primaryCandidate.ip() != null && !primaryCandidate.ip().isBlank() && primaryCandidate.grpcPort() > 0) {
            RemoteClusterConfigResult primaryRes = queryClusterStatusFromNodeStatic(
                    primaryCandidate.ip(), primaryCandidate.grpcPort(), connectTimeoutMs, readTimeoutMs);
            if (primaryRes != null && primaryRes.content() != null && !primaryRes.content().isBlank()) {
                effectiveRes = primaryRes;
                fromPrimary = true;
            }
        }

        // Si aún no logramos contactar al PRIMARY nominal (posible failover), buscar en paralelo un peer promovido a PRIMARY
        if (!fromPrimary && parsedNodes.size() > 1) {
            try (var exec = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
                var ecs = new java.util.concurrent.ExecutorCompletionService<RemoteClusterConfigResult>(exec);
                List<java.util.concurrent.Future<RemoteClusterConfigResult>> futures = new ArrayList<>();
                Map<java.util.concurrent.Future<RemoteClusterConfigResult>, io.jettra.store.core.JettraConfigValidator.ClusterNodeInfo> candidateMap = new HashMap<>();
                for (var candidate : parsedNodes) {
                    var fut = ecs.submit(() -> {
                        NodeProbeResult probe = probeJettraNode(candidate.ip(), candidate.grpcPort(), candidate.restPort(), connectTimeoutMs);
                        if (probe.alive() && "PRIMARY".equalsIgnoreCase(probe.reportedRole())) {
                            return queryClusterStatusFromNodeStatic(candidate.ip(), candidate.grpcPort(), connectTimeoutMs, readTimeoutMs);
                        }
                        return null;
                    });
                    futures.add(fut);
                    candidateMap.put(fut, candidate);
                }
                for (int i = 0; i < futures.size(); i++) {
                    var done = ecs.poll(Math.max(250L, (long) connectTimeoutMs + readTimeoutMs), java.util.concurrent.TimeUnit.MILLISECONDS);
                    if (done == null) break;
                    try {
                        RemoteClusterConfigResult promotedRes = done.get();
                        if (promotedRes != null && promotedRes.content() != null && !promotedRes.content().isBlank()) {
                            effectiveRes = promotedRes;
                            primaryCandidate = candidateMap.get(done);
                            fromPrimary = true;
                            for (var f : futures) f.cancel(true);
                            break;
                        }
                    } catch (Exception ignored) {}
                }
            } catch (Exception ignored) {}
        } else if (!fromPrimary) {
            for (var candidate : parsedNodes) {
                NodeProbeResult probe = probeJettraNode(candidate.ip(), candidate.grpcPort(), candidate.restPort(), connectTimeoutMs);
                if (probe.alive() && "PRIMARY".equalsIgnoreCase(probe.reportedRole())) {
                    RemoteClusterConfigResult promotedRes = queryClusterStatusFromNodeStatic(
                            candidate.ip(), candidate.grpcPort(), connectTimeoutMs, readTimeoutMs);
                    if (promotedRes != null && promotedRes.content() != null && !promotedRes.content().isBlank()) {
                        effectiveRes = promotedRes;
                        primaryCandidate = candidate;
                        fromPrimary = true;
                        break;
                    }
                }
            }
        }

        Properties finalProps = parsePropertiesText(effectiveRes.content());
        List<io.jettra.store.core.JettraConfigValidator.ClusterNodeInfo> finalNodes =
                io.jettra.store.core.JettraConfigValidator.parseExplicitClusterNodes(finalProps);
        if (finalNodes.isEmpty()) {
            finalNodes = io.jettra.store.core.JettraConfigValidator.parseClusterNodes(finalProps);
        }
        Map<String, String> statuses = io.jettra.store.core.JettraConfigValidator.parseClusterNodeStatuses(finalProps);
        long version = io.jettra.store.core.JettraConfigValidator.parseClusterStateVersion(finalProps);

        for (var n : finalNodes) {
            if ("PRIMARY".equalsIgnoreCase(n.role())) {
                primaryCandidate = n;
                break;
            }
        }

        // Confirmar si la conexión semilla ya respondía como PRIMARY por salud REST si ip/host difieren (ej. docker vs localhost)
        if (!fromPrimary && seedRes.senderNodeId() != null && primaryCandidate != null
                && seedRes.senderNodeId().equalsIgnoreCase(primaryCandidate.id())) {
            fromPrimary = true;
        }

        return new PrimaryClusterStatusSnapshot(
                host + ":" + port,
                primaryCandidate.id(),
                primaryCandidate.ip(),
                primaryCandidate.grpcPort(),
                primaryCandidate.restPort(),
                fromPrimary,
                version,
                effectiveRes.content(),
                List.copyOf(finalNodes),
                statuses
        );
    }

    private static RemoteClusterConfigResult queryClusterStatusFromNodeStatic(
            String host, int grpcPort, int connectTimeoutMs, int readTimeoutMs) {
        if (host == null || host.isBlank() || grpcPort <= 0) return null;
        try (java.net.Socket s = new java.net.Socket()) {
            s.setTcpNoDelay(true);
            s.connect(new java.net.InetSocketAddress(host.trim(), grpcPort), Math.max(200, connectTimeoutMs));
            s.setSoTimeout(Math.max(300, readTimeoutMs));
            try (var bos = new java.io.BufferedOutputStream(s.getOutputStream(), 8192);
                 var bis = new java.io.BufferedInputStream(s.getInputStream(), 8192)) {
                io.jettra.store.cluster.JettraClusterProtocol.writeFrame(
                        bos, io.jettra.store.cluster.JettraRaftFrame.getClusterConfigReq(1L, "jettra-driver"));
                var resp = io.jettra.store.cluster.JettraClusterProtocol.readFrame(bis);
                if (resp != null && resp.frameType() == io.jettra.store.cluster.JettraRaftFrame.TYPE_GET_CLUSTER_CONFIG_RESP
                        && resp.payload() != null && resp.payload().length > 0) {
                    String content = new String(resp.payload(), java.nio.charset.StandardCharsets.UTF_8);
                    return new RemoteClusterConfigResult(resp.senderNodeId(), content, resp.payload());
                }
            }
        } catch (Exception ignored) {}

        // Fallback HTTP directo sobre /api/v1/cluster/state.config en puerto REST derivado
        int mappedRest = deriveRestPortStatic(grpcPort);
        if (mappedRest > 0) {
            try {
                java.net.http.HttpClient http = java.net.http.HttpClient.newBuilder()
                        .connectTimeout(java.time.Duration.ofMillis(Math.max(200, connectTimeoutMs)))
                        .build();
                java.net.http.HttpRequest req = java.net.http.HttpRequest.newBuilder()
                        .uri(java.net.URI.create("http://" + host.trim() + ":" + mappedRest + "/api/v1/cluster/state.config"))
                        .timeout(java.time.Duration.ofMillis(Math.max(300, readTimeoutMs)))
                        .GET()
                        .build();
                var resp = http.send(req, java.net.http.HttpResponse.BodyHandlers.ofString());
                if (resp.statusCode() == 200 && resp.body() != null && !resp.body().isBlank()) {
                    // Evitar colisiones de puerto REST derivado (ej. 59001 + 1000 == 60001 de otro servidor activo):
                    // si el puerto gRPC no respondió y el state.config devuelto no declara ese grpcPort, ignorarlo.
                    if (!resp.body().contains("= " + grpcPort) && !resp.body().contains("=" + grpcPort)) {
                        return null;
                    }
                    String sender = resp.headers().firstValue("X-Jettra-Node-Id").orElse("primary");
                    return new RemoteClusterConfigResult(sender, resp.body(),
                            resp.body().getBytes(java.nio.charset.StandardCharsets.UTF_8));
                }
            } catch (Exception ignored) {}
        }
        return null;
    }

    private static Properties parsePropertiesText(String raw) {
        Properties props = new Properties();
        if (raw != null && !raw.isBlank()) {
            try (var bais = new java.io.ByteArrayInputStream(raw.getBytes(java.nio.charset.StandardCharsets.UTF_8))) {
                props.load(bais);
            } catch (Exception ignored) {}
        }
        return props;
    }

    /**
     * Envía una trama {@code TYPE_SYNC_CLUSTER_CONFIG} a un nodo específico del clúster.
     * Retorna {@code true} si el nodo aceptó la configuración (ACK) y {@code false} si falló o devolvió NACK.
     */
    public boolean distributeClusterConfigToNode(String host, int port, byte[] cfgBytes) {
        if (host == null || host.isBlank() || port <= 0 || cfgBytes == null || cfgBytes.length == 0) return false;
        var frame = io.jettra.store.cluster.JettraRaftFrame.syncClusterConfig(1L, "jettra-driver-admin", cfgBytes);
        try (java.net.Socket s = new java.net.Socket()) {
            s.setTcpNoDelay(true);
            s.connect(new java.net.InetSocketAddress(host.trim(), port), 1000);
            s.setSoTimeout(1500);
            try (var bos = new java.io.BufferedOutputStream(s.getOutputStream(), 8192);
                 var bis = new java.io.BufferedInputStream(s.getInputStream(), 8192)) {
                io.jettra.store.cluster.JettraClusterProtocol.writeFrame(bos, frame);
                var ack = io.jettra.store.cluster.JettraClusterProtocol.readFrame(bis);
                return ack == null || ack.frameType() != io.jettra.store.cluster.JettraRaftFrame.TYPE_NACK;
            }
        } catch (Exception ignored) {
            return false;
        }
    }

    /**
     * Solicita al nodo PRIMARY que replique todas las bases de datos y metadatos al nodo objetivo
     * mediante la trama Raft {@code TYPE_NODE_JOIN_SYNC_REQ}.
     */
    public boolean triggerNodeJoinSync(String primaryHost, int primaryPort,
                                       String nodeId, String role, String nodeHost, int nodeGrpcPort, int nodeRestPort) {
        if (primaryHost == null || primaryHost.isBlank() || primaryPort <= 0 || nodeId == null || nodeId.isBlank()) {
            return false;
        }
        var joinReq = io.jettra.store.cluster.JettraRaftFrame.joinClusterReq(
                1L, nodeId, role, nodeHost, nodeGrpcPort, nodeRestPort);
        return sendClusterFrame(primaryHost, primaryPort, joinReq, 1500, 3000) != null;
    }

    /**
     * Envía una trama de apagado controlado {@code TYPE_NODE_STOPPING} ({@code LIFECYCLE_SHUTDOWN:<nodeId>})
     * a un nodo específico del clúster a través de {@code JettraStoreDriver}.
     */
    public boolean sendLifecycleShutdownFrame(String nodeId, String host, int port) {
        if (nodeId == null || nodeId.isBlank() || host == null || host.isBlank() || port <= 0 || port > 65535) {
            return false;
        }
        var frame = new io.jettra.store.cluster.JettraRaftFrame(
                io.jettra.store.cluster.JettraRaftFrame.TYPE_NODE_STOPPING,
                1L, 0L, "jettra-driver-lifecycle", "", "", nodeId.trim(),
                ("LIFECYCLE_SHUTDOWN:" + nodeId.trim()).getBytes(java.nio.charset.StandardCharsets.UTF_8),
                System.currentTimeMillis());
        try (java.net.Socket s = new java.net.Socket()) {
            s.setTcpNoDelay(true);
            s.connect(new java.net.InetSocketAddress(host.trim(), port), 600);
            s.setSoTimeout(800);
            try (var bos = new java.io.BufferedOutputStream(s.getOutputStream(), 8192)) {
                io.jettra.store.cluster.JettraClusterProtocol.writeFrame(bos, frame);
                bos.flush();
                return true;
            }
        } catch (Exception ignored) {
            return false;
        }
    }

    /**
     * Envía una trama Raft arbitraria a un nodo del clúster y devuelve la trama de respuesta (o {@code null}).
     */
    public io.jettra.store.cluster.JettraRaftFrame sendClusterFrame(
            String host, int port, io.jettra.store.cluster.JettraRaftFrame frame, int connectTimeoutMs, int readTimeoutMs) {
        if (host == null || host.isBlank() || port <= 0 || frame == null) return null;
        try (java.net.Socket s = new java.net.Socket()) {
            s.setTcpNoDelay(true);
            s.connect(new java.net.InetSocketAddress(host.trim(), port), Math.max(200, connectTimeoutMs));
            s.setSoTimeout(Math.max(300, readTimeoutMs));
            try (var bos = new java.io.BufferedOutputStream(s.getOutputStream(), 8192);
                 var bis = new java.io.BufferedInputStream(s.getInputStream(), 8192)) {
                io.jettra.store.cluster.JettraClusterProtocol.writeFrame(bos, frame);
                bos.flush();
                return io.jettra.store.cluster.JettraClusterProtocol.readFrame(bis);
            }
        } catch (Exception ignored) {
            return null;
        }
    }

    public int distributeClusterConfigZeroDowntime(byte[] cfgBytes) {
        int confirmed = 0;
        var integrity = io.jettra.store.core.JettraConfigValidator.validateClusterConfigIntegrity(cfgBytes);
        if (!integrity.isValid()) return 0;
        Properties props = new Properties();
        try (var bais = new java.io.ByteArrayInputStream(cfgBytes)) {
            props.load(bais);
        } catch (Exception ignored) {}
        var nodes = io.jettra.store.core.JettraConfigValidator.parseClusterNodes(props);
        nodes.sort((a, b) -> Boolean.compare("PRIMARY".equalsIgnoreCase(b.role()), "PRIMARY".equalsIgnoreCase(a.role())));
        byte[] authoritativeBytes = cfgBytes;
        for (var n : nodes) {
            if (n.ip() == null || n.ip().isBlank() || n.grpcPort() <= 0) continue;
            var frame = io.jettra.store.cluster.JettraRaftFrame.syncClusterConfig(1L, "jettra-driver-admin", authoritativeBytes);
            try (java.net.Socket s = new java.net.Socket()) {
                s.setTcpNoDelay(true);
                s.connect(new java.net.InetSocketAddress(n.ip(), n.grpcPort()), 1000);
                s.setSoTimeout(2000);
                try (var bos = new java.io.BufferedOutputStream(s.getOutputStream(), 8192);
                     var bis = new java.io.BufferedInputStream(s.getInputStream(), 8192)) {
                    io.jettra.store.cluster.JettraClusterProtocol.writeFrame(bos, frame);
                    var ack = io.jettra.store.cluster.JettraClusterProtocol.readFrame(bis);
                    if (ack != null && ack.frameType() != io.jettra.store.cluster.JettraRaftFrame.TYPE_NACK) {
                        confirmed++;
                        // Tras aplicar en PRIMARY, leer la versión canónica generada por PRIMARY para mantener paridad exacta
                        if ("PRIMARY".equalsIgnoreCase(n.role())) {
                            RemoteClusterConfigResult primaryLatest = readPrimaryClusterConfigFrom(n.ip(), n.grpcPort(), 800, 1200);
                            if (primaryLatest != null && primaryLatest.rawBytes() != null && primaryLatest.rawBytes().length > 0) {
                                authoritativeBytes = primaryLatest.rawBytes();
                            }
                        }
                    }
                }
            } catch (Exception ignored) {}
        }
        return confirmed;
    }

    private int deriveRestPortForNode(int grpcPort) {
        if (grpcPort >= 50001 && grpcPort <= 50999) return 60000 + (grpcPort - 50000);
        if (grpcPort >= 9091 && grpcPort <= 9999) return 8080 + (grpcPort - 9090);
        return (grpcPort + 1000 <= 65535) ? (grpcPort + 1000) : Math.max(1024, grpcPort - 1000);
    }

    // =========================================================================
    // BUCKETS ILIMITADOS, ESTRUCTURAS (NONE / DEFINED) E ÍNDICES POR BUCKET
    // =========================================================================

    public io.jettra.store.core.JettraBucketSchema.BucketMetadata createBucket(
            String databaseName,
            String engineType,
            String bucketName,
            io.jettra.store.core.JettraBucketSchema.StructureType structureType,
            List<io.jettra.store.core.JettraBucketSchema.AttributeRule> attributes) {
        var meta = getDatabase(databaseName).createBucket(engineType, bucketName, structureType, attributes);
        try {
            byte[] metaPayload = io.jettra.store.core.JettraBucketSchema
                    .toBucketsCatalogJson(List.of(meta))
                    .getBytes(java.nio.charset.StandardCharsets.UTF_8);
            replicateCreateEngine(databaseName, bucketName, engineType, metaPayload);
        } catch (Exception ignored) {}
        return meta;
    }

    public io.jettra.store.core.JettraBucketSchema.BucketMetadata createBucket(
            String databaseName,
            String engineType,
            String bucketName,
            String structureType,
            String attributesJson) {
        var st = io.jettra.store.core.JettraBucketSchema.StructureType.fromString(structureType);
        var attrs = (st == io.jettra.store.core.JettraBucketSchema.StructureType.DEFINED)
                ? io.jettra.store.core.JettraBucketSchema.parseAttributesJson(attributesJson)
                : List.<io.jettra.store.core.JettraBucketSchema.AttributeRule>of();
        return createBucket(databaseName, engineType, bucketName, st, attrs);
    }

    public io.jettra.store.core.JettraBucketSchema.BucketMetadata getBucketMetadata(String databaseName, String engineType, String bucketName) {
        return getDatabase(databaseName).getBucketMetadata(engineType, bucketName);
    }

    public List<io.jettra.store.core.JettraBucketSchema.BucketMetadata> listBuckets(String databaseName) {
        return getDatabase(databaseName).listBuckets();
    }

    public List<io.jettra.store.core.JettraBucketSchema.BucketMetadata> listBucketsByEngine(String databaseName, String engineType) {
        return getDatabase(databaseName).listBucketsByEngine(engineType);
    }

    public boolean dropBucket(String databaseName, String engineType, String bucketName) {
        JettraDatabase db = getDatabase(databaseName);
        String resolvedName = db.resolveDocumentBucketName(bucketName);
        var meta = db.findBucketMetadata(resolvedName);
        String effectiveEngine = (engineType != null && !engineType.isBlank())
                ? io.jettra.store.core.JettraBucketSchema.normalizeEngineType(engineType)
                : (meta != null ? meta.engineType() : "DOCUMENT");
        boolean dropped = db.dropBucket(effectiveEngine, resolvedName);
        if (dropped) {
            versionManager.dropBucketHistory(databaseName, resolvedName);
            if (io.jettra.store.JettraStoreServer.getActiveInstance() != null) {
                io.jettra.store.JettraStoreServer.getActiveInstance().replicateDropEngine(databaseName, resolvedName, effectiveEngine);
            } else if (hasRemoteClusterEndpoints()) {
                sendRemoteClusterMutation(io.jettra.store.cluster.JettraRaftFrame.dropEngine(
                        1L, 0L, "jettra-client", databaseName, resolvedName, effectiveEngine));
            }
        }
        return dropped;
    }

    public io.jettra.store.core.JettraBucketSchema.ValidationResult validateBucketRecord(
            String databaseName, String engineType, String bucketName, Map<String, Object> record) {
        return getDatabase(databaseName).validateBucketRecord(engineType, bucketName, record);
    }

    public String insertBucketRecord(
            String databaseName, String engineType, String bucketName, String id, Map<String, Object> record) {
        String effectiveId = (id != null && !id.isBlank())
                ? id.trim()
                : (record != null && record.get("_id") != null && !String.valueOf(record.get("_id")).isBlank()
                        ? String.valueOf(record.get("_id")).trim()
                        : io.jettra.store.core.JettraId.generate(databaseName, bucketName).toHexString());
        JettraDatabase db = getDatabase(databaseName);
        String storedId = db.insertBucketRecord(engineType, bucketName, effectiveId, record);
        Map<String, Object> persisted = null;
        try {
            persisted = db.getDocumentEngine(bucketName.trim()).findById(storedId);
            replicatePutDocument(databaseName, bucketName.trim(), storedId, persisted != null ? persisted : record);
        } catch (Exception ignored) {}
        versionManager.recordVersion(
                databaseName, bucketName.trim(), storedId,
                VersionOperation.CREATE,
                persisted != null ? persisted : record,
                currentVersionAuthor(),
                "Creación de registro en bucket",
                null
        );
        return storedId;
    }

    public String upsertBucketRecord(
            String databaseName, String engineType, String bucketName, String id, Map<String, Object> record) {
        String cleanBucket = bucketName.trim();
        String effectiveId = (id != null && !id.isBlank())
                ? id.trim()
                : (record != null && record.get("_id") != null && !String.valueOf(record.get("_id")).isBlank()
                        ? String.valueOf(record.get("_id")).trim()
                        : io.jettra.store.core.JettraId.generate(databaseName, bucketName).toHexString());
        JettraDatabase db = getDatabase(databaseName);
        boolean existed = db.getDocumentEngine(cleanBucket).findById(effectiveId) != null;
        if (!existed && resolveActiveServer() == null && hasRemoteClusterEndpoints()) {
            try {
                if (syncDatabaseFromPrimary(null, 0, databaseName)) {
                    db = getDatabase(databaseName);
                    existed = db.getDocumentEngine(cleanBucket).findById(effectiveId) != null;
                }
            } catch (Exception ignored) {}
        }
        String storedId = db.upsertBucketRecord(engineType, cleanBucket, effectiveId, record);
        Map<String, Object> persisted = null;
        try {
            persisted = db.getDocumentEngine(cleanBucket).findById(storedId);
            replicatePutDocument(databaseName, cleanBucket, storedId, persisted != null ? persisted : record);
        } catch (Exception ignored) {}
        versionManager.recordVersion(
                databaseName, cleanBucket, storedId,
                existed ? VersionOperation.UPDATE : VersionOperation.CREATE,
                persisted != null ? persisted : record,
                currentVersionAuthor(),
                existed ? "Actualización de registro en bucket" : "Creación de registro en bucket",
                null
        );
        return storedId;
    }

    /**
     * Sincroniza la instantánea completa ({@code <dbName>_meta.json}: Buckets, esquemas DEFINED/NONE,
     * índices, secuencias y registros con JettraId) directamente desde el nodo PRIMARY (o endpoint activo)
     * vía trama Raft {@code TYPE_SYNC_DATA_REQ}, refrescando el caché local del cliente.
     */
    public boolean syncDatabaseFromPrimary(String host, int port, String databaseName) {
        if (databaseName == null || databaseName.isBlank()) return false;
        String cleanDb = databaseName.trim();
        io.jettra.store.JettraStoreServer activeSrv = resolveActiveServer();
        if (activeSrv != null) {
            return activeSrv.getOrCreateDatabase(cleanDb) != null;
        }

        List<String> candidates = new ArrayList<>();
        if (host != null && !host.isBlank() && port > 0) {
            candidates.add(host.trim() + ":" + port);
        }
        if (config != null && config.getClusterEndpoints() != null) {
            for (String ep : config.getClusterEndpoints()) {
                if (ep != null && !ep.isBlank() && !candidates.contains(ep.trim())) {
                    candidates.add(ep.trim());
                }
            }
        }
        if (ringEngine != null) {
            for (ClusterNode peer : ringEngine.getPeers()) {
                if (peer.getRole() == ClusterNode.Role.PRIMARY && peer.getIp() != null && peer.getPort() > 0) {
                    String ep = peer.getIp().trim() + ":" + peer.getPort();
                    if (!candidates.contains(ep)) candidates.add(ep);
                }
            }
            for (ClusterNode peer : ringEngine.getPeers()) {
                if (peer.getIp() != null && peer.getPort() > 0) {
                    String ep = peer.getIp().trim() + ":" + peer.getPort();
                    if (!candidates.contains(ep)) candidates.add(ep);
                }
            }
        }
        try {
            Path clusterCfg = io.jettra.store.core.JettraConfigValidator.locateActiveClusterStateOrSeedFile();
            if (clusterCfg != null && Files.exists(clusterCfg)) {
                Properties props = io.jettra.store.core.JettraConfigValidator.loadProperties(clusterCfg);
                for (var cn : io.jettra.store.core.JettraConfigValidator.parseExplicitClusterNodes(props)) {
                    if (cn.ip() != null && cn.grpcPort() > 0) {
                        String ep = cn.ip().trim() + ":" + cn.grpcPort();
                        if (!candidates.contains(ep)) candidates.add(ep);
                    }
                }
            }
        } catch (Exception ignored) {}

        var req = io.jettra.store.cluster.JettraRaftFrame.syncDataReq(1L, "jettra-driver", cleanDb);
        for (String ep : candidates) {
            String targetHost = ep;
            int targetPort = 50001;
            int idx = ep.lastIndexOf(':');
            if (idx > 0) {
                targetHost = ep.substring(0, idx).trim();
                try { targetPort = Integer.parseInt(ep.substring(idx + 1).trim()); } catch (Exception ignored) {}
            }
            if (targetHost.isBlank() || targetPort <= 0) continue;

            var resp = sendClusterFrame(targetHost, targetPort, req, 1500, 15000);
            if (resp != null && resp.frameType() == io.jettra.store.cluster.JettraRaftFrame.TYPE_SYNC_DATA_RESP
                    && resp.payload() != null && resp.payload().length > 2) {
                try {
                    String remoteText = new String(resp.payload(), java.nio.charset.StandardCharsets.UTF_8).trim();
                    if (!remoteText.startsWith("{")) continue;
                    // Ignorar stubs vacíos antiguos
                    if (remoteText.contains("\"large\":true") && !remoteText.contains("\"documentEngines\"")) {
                        continue;
                    }

                    JettraStoreConfig scfg = JettraStoreConfig.load();
                    JettraDatabase syncedDb = new JettraDatabase(cleanDb, scfg, ringEngine);
                    if (syncedDb.loadFromSnapshotBytes(resp.payload())) {
                        databases.put(cleanDb, syncedDb);
                    }

                    // Persistir snapshot en disco local solo si existe ruta escribible (best-effort)
                    try {
                        Path metaFile = io.jettra.store.core.JettraDatabase.resolveMetaFile(cleanDb, scfg);
                        if (metaFile == null) {
                            String storageBase = (scfg != null && scfg.getStoragePath() != null && !scfg.getStoragePath().isBlank())
                                    ? scfg.getStoragePath()
                                    : Path.of(System.getProperty("user.home"), "jettra", "data").toString();
                            metaFile = Path.of(storageBase, cleanDb + "_meta.json");
                        }
                        if (metaFile.getParent() != null) {
                            Files.createDirectories(metaFile.getParent());
                        }
                        boolean remoteHasContent = !remoteText.contains("\"buckets\": []")
                                || remoteText.contains("\"memTableUsedBytes\"")
                                || remoteText.contains("\"documentEngines\"")
                                || remoteText.contains("\"keyValueEngines\"")
                                || remoteText.contains("\"vectorEngines\"");
                        boolean shouldApplyRemote = !Files.exists(metaFile)
                                || remoteHasContent
                                || resp.payload().length >= Files.size(metaFile);

                        if (shouldApplyRemote && (metaFile.getParent() == null || Files.isWritable(metaFile.getParent()))) {
                            Path tmp = metaFile.resolveSibling(metaFile.getFileName() + ".tmp");
                            Files.write(tmp, resp.payload());
                            try {
                                Files.move(tmp, metaFile, java.nio.file.StandardCopyOption.REPLACE_EXISTING,
                                        java.nio.file.StandardCopyOption.ATOMIC_MOVE);
                            } catch (Exception atomicEx) {
                                Files.move(tmp, metaFile, java.nio.file.StandardCopyOption.REPLACE_EXISTING);
                            }
                        }
                    } catch (Exception ignoredDisk) {}
                    return true;
                } catch (Exception e) {
                    System.err.println("[JettraStoreDriver] Error aplicando snapshot remoto de '" + cleanDb + "': " + e.getMessage());
                }
            }
        }
        // Refrescar caché local desde disco si existe el archivo de metadatos
        JettraStoreConfig scfg = JettraStoreConfig.load();
        Path localMeta = io.jettra.store.core.JettraDatabase.resolveMetaFile(cleanDb, scfg);
        if (localMeta != null && Files.exists(localMeta)) {
            databases.remove(cleanDb);
            return true;
        }
        return false;
    }

    public Map<String, Object> findBucketRecordById(String databaseName, String bucketName, String id) {
        if (databaseName == null || bucketName == null || id == null || id.isBlank()) return null;
        JettraDatabase db = getDatabase(databaseName);
        var docEng = db.getDocumentEngineIfPresent(bucketName.trim());
        return docEng != null ? docEng.findById(id.trim()) : null;
    }

    public List<Map<String, Object>> findAllBucketRecords(String databaseName, String bucketName) {
        if (databaseName == null || bucketName == null) return List.of();
        JettraDatabase db = getDatabase(databaseName);
        var docEng = db.getDocumentEngineIfPresent(bucketName.trim());
        if (docEng == null) return List.of();
        List<Map<String, Object>> out = new ArrayList<>();
        for (Map<String, Object> doc : docEng) {
            out.add(doc);
        }
        return out;
    }

    public boolean deleteBucketRecord(String databaseName, String engineType, String bucketName, String id) {
        JettraDatabase db = getDatabase(databaseName);
        Map<String, Object> beforeDelete = null;
        try {
            beforeDelete = db.getDocumentEngine(bucketName.trim()).findById(id);
        } catch (Exception ignored) {}
        boolean deleted = db.deleteBucketRecord(engineType, bucketName, id);
        if (deleted) {
            try {
                replicateDeleteDocument(databaseName, bucketName.trim(), id);
            } catch (Exception ignored) {}
            versionManager.recordVersion(
                    databaseName, bucketName.trim(), id,
                    VersionOperation.DELETE,
                    beforeDelete != null ? beforeDelete : Collections.emptyMap(),
                    currentVersionAuthor(),
                    "Eliminación de registro en bucket",
                    null
            );
        }
        return deleted;
    }

    // =========================================================================
    // HISTORIAL DE VERSIONES Y RESTAURACIÓN DE REGISTROS (RF-18)
    // =========================================================================

    private String currentVersionAuthor() {
        return (config != null && config.getUsername() != null && !config.getUsername().isBlank())
                ? config.getUsername().trim()
                : "system";
    }

    public JettraVersionManager getVersionManager() {
        return versionManager;
    }

    /**
     * Lista todas las versiones históricas registradas para un elemento específico en orden ascendente (v1, v2, ...).
     */
    public List<RecordVersion> getVersionHistory(String databaseName, String bucketName, String recordId) {
        return versionManager.getHistory(databaseName, bucketName, recordId);
    }

    /**
     * Lista todas las versiones históricas de un registro en la base de datos por defecto.
     */
    public List<RecordVersion> getVersionHistory(String bucketName, String recordId) {
        return getVersionHistory(getDefaultDatabase(), bucketName, recordId);
    }

    /**
     * Obtiene el detalle completo de una versión puntual de un registro.
     */
    public Optional<RecordVersion> getVersion(String databaseName, String bucketName, String recordId, long versionNumber) {
        return versionManager.getVersion(databaseName, bucketName, recordId, versionNumber);
    }

    /**
     * Obtiene el detalle completo de una versión puntual en la base de datos por defecto.
     */
    public Optional<RecordVersion> getVersion(String bucketName, String recordId, long versionNumber) {
        return getVersion(getDefaultDatabase(), bucketName, recordId, versionNumber);
    }

    /**
     * Retorna la versión más reciente registrada para el elemento indicado.
     */
    public Optional<RecordVersion> getLatestVersion(String databaseName, String bucketName, String recordId) {
        return versionManager.getLatestVersion(databaseName, bucketName, recordId);
    }

    /**
     * Restaura un elemento/documento a una versión anterior seleccionada, persistiendo el estado restaurado
     * en el almacenamiento activo y registrando la restauración como una nueva versión {@link VersionOperation#RESTORE}
     * sin destruir ni sobreescribir la trazabilidad del historial (RF-18).
     *
     * @throws IllegalArgumentException si el elemento o la versión no existen, o si la versión objetivo es DELETE.
     */
    public RecordVersion restoreVersion(String databaseName, String bucketName, String recordId, long targetVersionNumber) {
        if (databaseName == null || databaseName.isBlank()) {
            throw new IllegalArgumentException("El nombre de la base de datos es obligatorio.");
        }
        if (bucketName == null || bucketName.isBlank()) {
            throw new IllegalArgumentException("El nombre del bucket es obligatorio.");
        }
        if (recordId == null || recordId.isBlank()) {
            throw new IllegalArgumentException("El identificador del registro (_id) es obligatorio.");
        }
        if (targetVersionNumber <= 0) {
            throw new IllegalArgumentException("El número de versión objetivo debe ser un entero positivo (ej. 1, 2, ...).");
        }

        String cleanDb = databaseName.trim();
        String cleanBucket = bucketName.trim();
        String cleanId = recordId.trim();

        List<RecordVersion> history = versionManager.getHistory(cleanDb, cleanBucket, cleanId);
        if (history.isEmpty()) {
            throw new IllegalArgumentException(String.format(
                    "No existe historial de versiones para el registro '%s' en '%s.%s'.", cleanId, cleanDb, cleanBucket));
        }

        RecordVersion target = history.stream()
                .filter(v -> v.versionNumber() == targetVersionNumber)
                .findFirst()
                .orElseThrow(() -> new IllegalArgumentException(String.format(
                        "La versión v%d no existe para el registro '%s' en '%s.%s' (versiones disponibles: v1..v%d).",
                        targetVersionNumber, cleanId, cleanDb, cleanBucket,
                        history.get(history.size() - 1).versionNumber())));

        if (target.operation() == VersionOperation.DELETE) {
            throw new IllegalArgumentException(String.format(
                    "La versión v%d corresponde a una operación DELETE. Seleccione una versión previa con contenido (CREATE, UPDATE o RESTORE).",
                    targetVersionNumber));
        }

        Map<String, Object> restoredDoc = target.copySnapshot();
        restoredDoc.put("_id", cleanId);

        JettraDatabase db = getDatabase(cleanDb);
        Map<String, Object> currentDoc = db.getDocumentEngine(cleanBucket).findById(cleanId);
        long latestHistoryVer = history.get(history.size() - 1).versionNumber();
        long currentDocVer = io.jettra.store.core.JettraDatabase.extractDocumentVersion(currentDoc);
        long nextRestoredVer = Math.max(latestHistoryVer, Math.max(1L, currentDocVer)) + 1L;
        restoredDoc.put("_version", nextRestoredVer);
        restoredDoc.put("_updatedAt", java.time.Instant.now().toString());

        db.getDocumentEngine(cleanBucket).insert(cleanId, restoredDoc);
        try {
            db.getIndexManager().onDocumentInsert(cleanBucket, cleanId, restoredDoc);
        } catch (Exception ignored) {}
        db.saveToDisk();
        try {
            replicatePutDocument(cleanDb, cleanBucket, cleanId, restoredDoc);
        } catch (Exception ignored) {}

        Map<String, Object> persisted = db.getDocumentEngine(cleanBucket).findById(cleanId);
        return versionManager.recordVersion(
                cleanDb,
                cleanBucket,
                cleanId,
                VersionOperation.RESTORE,
                persisted != null ? persisted : restoredDoc,
                currentVersionAuthor(),
                "Restaurado desde versión v" + targetVersionNumber,
                targetVersionNumber
        );
    }

    /**
     * Restaura un elemento a una versión anterior en la base de datos por defecto.
     */
    public RecordVersion restoreVersion(String bucketName, String recordId, long targetVersionNumber) {
        return restoreVersion(getDefaultDatabase(), bucketName, recordId, targetVersionNumber);
    }

    public JettraIndexManager.IndexInfo createBucketIndex(
            String databaseName, String bucketName, String indexName, String field, String type, boolean unique) {
        return createIndex(databaseName, bucketName, indexName, field, type, unique);
    }

    public List<JettraIndexManager.IndexInfo> listBucketIndexes(String databaseName, String bucketName) {
        return listIndexes(databaseName, bucketName);
    }

    public JettraIndexManager.IndexInfo getBucketIndex(String databaseName, String indexName) {
        return getDatabase(databaseName).getIndexManager().getIndex(indexName);
    }

    public boolean dropBucketIndex(String databaseName, String indexName) {
        return dropIndex(databaseName, indexName);
    }

    public Set<String> findIdsByBucketIndex(String databaseName, String bucketName, String field, Object value) {
        return getDatabase(databaseName).getIndexManager().findDocIds(bucketName, field, value);
    }

    public io.jettra.store.core.JettraBucketPageStore.BucketPageStats getBucketPageStats(String databaseName, String bucketName) {
        return getDatabase(databaseName).getBucketPageStats(bucketName);
    }

    public List<io.jettra.store.core.JettraBucketPageStore.BucketPageStats> listBucketPageStats(String databaseName) {
        return getDatabase(databaseName).listBucketPageStats();
    }

    // =========================================================================
    // ÍNDICES NUMÉRICOS, AUTOINCREMENTABLES Y CICLO DE VIDA DE NODOS (RF-01)
    // =========================================================================

    public JettraIndexManager.IndexInfo createNumericIndex(
            String databaseName, String bucketName, String indexName, String field, boolean unique) {
        return createIndex(databaseName, bucketName, indexName, field, "NUMERIC", unique);
    }

    public JettraIndexManager.IndexInfo createAutoIncrementIndex(
            String databaseName, String bucketName, String indexName, String field) {
        return createIndex(databaseName, bucketName, indexName, field, "AUTO_INCREMENT", true);
    }

    public Set<String> findIdsByNumericRange(
            String databaseName, String bucketName, String field, Double minInclusive, Double maxInclusive) {
        return getDatabase(databaseName).getIndexManager().findDocIdsByNumericRange(bucketName, field, minInclusive, maxInclusive);
    }

    public long getAutoIncrementCurrentValue(String databaseName, String bucketName, String field) {
        return getDatabase(databaseName).getIndexManager().getAutoIncrementCurrentValue(bucketName, field);
    }

    public long nextAutoIncrementValue(String databaseName, String bucketName, String field) {
        return getDatabase(databaseName).getIndexManager().nextAutoIncrementValue(bucketName, field);
    }

    public record NodeLifecycleResult(boolean success, boolean verifiedState, String mechanism, String message) {}

    private record ResolvedNodeTarget(String host, int grpcPort, int restPort, String role) {}

    /**
     * Resuelve el host/puertos de un nodo consultando el anillo local, {@code cluster.config} local
     * y, si aún no aparece (por ejemplo un nodo recién agregado como {@code node-04}), consulta
     * automáticamente el {@code cluster.config} vivo del nodo PRIMARY y sincroniza el anillo local.
     */
    private ResolvedNodeTarget resolveNodeTarget(String cleanId) {
        String host = null;
        int grpcPort = 0;
        int restPort = 0;
        String role = "SECONDARY";

        ClusterNode peer = ringEngine.getPeer(cleanId);
        if (peer != null) {
            host = peer.getIp();
            grpcPort = peer.getPort();
            role = peer.getRole().name();
        }

        java.nio.file.Path stateFile = io.jettra.store.core.JettraConfigValidator.locateActiveClusterStateOrSeedFile();
        if (stateFile != null && java.nio.file.Files.exists(stateFile)) {
            Properties props = io.jettra.store.core.JettraConfigValidator.loadProperties(stateFile);
            var info = io.jettra.store.core.JettraConfigValidator.findNodeInCluster(
                    io.jettra.store.core.JettraConfigValidator.parseExplicitClusterNodes(props), cleanId);
            if (info != null) {
                if (host == null || host.isBlank()) host = info.ip();
                if (grpcPort <= 0) grpcPort = info.grpcPort();
                if (info.restPort() > 0) restPort = info.restPort();
                if (info.role() != null && !info.role().isBlank()) role = info.role();
            }
        }

        // Si no fue encontrado localmente o falta restPort, consultar cluster-state.config actualizado en PRIMARY
        if (host == null || host.isBlank() || grpcPort <= 0 || restPort <= 0) {
            try {
                String remoteCfg = readPrimaryClusterConfig();
                if (remoteCfg != null && !remoteCfg.isBlank()) {
                    Properties remoteProps = new Properties();
                    try (var reader = new java.io.StringReader(remoteCfg)) {
                        remoteProps.load(reader);
                    }
                    var remoteNodes = io.jettra.store.core.JettraConfigValidator.parseExplicitClusterNodes(remoteProps);
                    var info = io.jettra.store.core.JettraConfigValidator.findNodeInCluster(remoteNodes, cleanId);
                    if (info != null) {
                        if (host == null || host.isBlank()) host = info.ip();
                        if (grpcPort <= 0) grpcPort = info.grpcPort();
                        if (restPort <= 0 && info.restPort() > 0) restPort = info.restPort();
                        if (info.role() != null && !info.role().isBlank()) role = info.role();

                        ClusterNode.Role r = "PRIMARY".equalsIgnoreCase(role)
                                ? ClusterNode.Role.PRIMARY
                                : ClusterNode.Role.SECONDARY;
                        if (host != null && !host.isBlank() && grpcPort > 0) {
                            ringEngine.registerPeer(new ClusterNode(cleanId, host, grpcPort, r));
                        }
                        byte[] cfgBytes = remoteCfg.getBytes(java.nio.charset.StandardCharsets.UTF_8);
                        if (io.jettra.store.core.JettraConfigValidator.validateClusterConfigIntegrity(cfgBytes).isValid()) {
                            java.nio.file.Path targetStateFile = prepareWritableClusterStateFile();
                            try {
                                io.jettra.store.core.JettraConfigValidator.writeClusterConfigAtomically(targetStateFile, cfgBytes, false);
                            } catch (Exception ignored) {}
                        }
                    }
                }
            } catch (Exception ignored) {}
        }

        if (restPort <= 0 && grpcPort >= 50001 && grpcPort <= 50099) {
            restPort = 60000 + (grpcPort - 50000);
        } else if (restPort <= 0 && grpcPort >= 9091 && grpcPort <= 9099) {
            restPort = grpcPort - 1010;
        }
        return new ResolvedNodeTarget(host, grpcPort, restPort, role);
    }

    private String acquireNodeJwtToken(java.net.http.HttpClient hc, String host, int restPort) {
        try {
            java.net.http.HttpRequest authReq = java.net.http.HttpRequest.newBuilder()
                    .uri(java.net.URI.create(String.format("http://%s:%d/api/v1/auth/login", host, restPort)))
                    .timeout(java.time.Duration.ofMillis(700))
                    .header("Content-Type", "application/json")
                    .POST(java.net.http.HttpRequest.BodyPublishers.ofString("{}"))
                    .build();
            var resp = hc.send(authReq, java.net.http.HttpResponse.BodyHandlers.ofString());
            if (resp.statusCode() == 200 && resp.body() != null) {
                var m = java.util.regex.Pattern.compile("\"token\"\\s*:\\s*\"([^\"]+)\"").matcher(resp.body());
                if (m.find()) {
                    return m.group(1);
                }
            }
        } catch (Exception ignored) {}
        return null;
    }

    /**
     * Detiene un nodo remoto o local del clúster de forma limpia (requiere rol {@code admin}),
     * sincronizando primero la topología desde PRIMARY si el nodo no está en caché local,
     * enviando la trama Raft {@code TYPE_NODE_STOPPING} ({@code LIFECYCLE_SHUTDOWN:<nodeId>})
     * y respaldo REST autenticado {@code POST /api/v1/cluster/shutdown}, verificando la parada del puerto.
     */
    public synchronized NodeLifecycleResult stopClusterNode(String nodeId) {
        assertAdminRole("stopClusterNode");
        if (nodeId == null || nodeId.isBlank()) {
            return new NodeLifecycleResult(false, false, "NONE", "El ID del nodo es obligatorio.");
        }
        String cleanId = nodeId.trim();
        ResolvedNodeTarget target = resolveNodeTarget(cleanId);
        String host = target.host();
        int grpcPort = target.grpcPort();
        int restPort = target.restPort();

        if (host == null || host.isBlank() || grpcPort <= 0) {
            boolean stoppedLocal = ringEngine.stopPeer(cleanId);
            if (stoppedLocal) {
                return new NodeLifecycleResult(true, true, "RING_ENGINE", "Nodo '" + cleanId + "' marcado como STOPPED en el anillo.");
            }
            return new NodeLifecycleResult(false, false, "NOT_FOUND", "Nodo '" + cleanId + "' no encontrado en cluster.config ni en el anillo.");
        }

        boolean signalSent = false;
        String mechanism = "NONE";
        // 1. Trama Raft TYPE_NODE_STOPPING (LIFECYCLE_SHUTDOWN:<nodeId>)
        try (java.net.Socket s = new java.net.Socket()) {
            s.setTcpNoDelay(true);
            s.connect(new java.net.InetSocketAddress(host, grpcPort), 1000);
            s.setSoTimeout(1500);
            try (var bos = new java.io.BufferedOutputStream(s.getOutputStream(), 8192);
                 var bis = new java.io.BufferedInputStream(s.getInputStream(), 8192)) {
                var stopFrame = new io.jettra.store.cluster.JettraRaftFrame(
                        io.jettra.store.cluster.JettraRaftFrame.TYPE_NODE_STOPPING,
                        1L, 0L, "jettra-driver-admin", "", "", cleanId,
                        ("LIFECYCLE_SHUTDOWN:" + cleanId).getBytes(java.nio.charset.StandardCharsets.UTF_8),
                        System.currentTimeMillis());
                io.jettra.store.cluster.JettraClusterProtocol.writeFrame(bos, stopFrame);
                io.jettra.store.cluster.JettraClusterProtocol.readFrame(bis);
                signalSent = true;
                mechanism = "RAFT_LIFECYCLE_SHUTDOWN";
            }
        } catch (Exception ignored) {}

        // 2. Respaldo REST autenticado /api/v1/cluster/shutdown si Raft falló o el puerto REST sigue abierto
        if ((!signalSent || isNodeRunning(host, grpcPort, restPort)) && restPort > 0) {
            try {
                java.net.http.HttpClient hc = java.net.http.HttpClient.newBuilder()
                        .connectTimeout(java.time.Duration.ofMillis(700)).build();
                String jwt = acquireNodeJwtToken(hc, host, restPort);
                java.net.http.HttpRequest.Builder rb = java.net.http.HttpRequest.newBuilder()
                        .uri(java.net.URI.create(String.format("http://%s:%d/api/v1/cluster/shutdown", host, restPort)))
                        .timeout(java.time.Duration.ofMillis(1200))
                        .header("Content-Type", "application/json")
                        .POST(java.net.http.HttpRequest.BodyPublishers.ofString("{\"nodeId\":\"" + cleanId + "\"}"));
                if (jwt != null && !jwt.isBlank()) {
                    rb.header("Authorization", "Bearer " + jwt);
                }
                var resp = hc.send(rb.build(), java.net.http.HttpResponse.BodyHandlers.ofString());
                if (resp.statusCode() >= 200 && resp.statusCode() < 300) {
                    signalSent = true;
                    mechanism = "NONE".equals(mechanism) ? "REST_SHUTDOWN" : mechanism + "+REST_SHUTDOWN";
                }
            } catch (Exception ignored) {}
        }

        // 3. Esperar cierre limpio del puerto TCP
        boolean offline = !isNodeRunning(host, grpcPort, restPort);
        for (int i = 0; i < 12 && !offline; i++) {
            try { Thread.sleep(150); } catch (InterruptedException e) { Thread.currentThread().interrupt(); break; }
            offline = !isNodeRunning(host, grpcPort, restPort);
        }

        ringEngine.stopPeer(cleanId);
        if (offline) {
            java.nio.file.Path stateFile = prepareWritableClusterStateFile();
            syncStateFileWithPrimaryBeforeMutation(stateFile);
            byte[] updated = io.jettra.store.core.JettraConfigValidator.updateNodeStatusInStateFile(
                    stateFile, cleanId, "STOPPED", "jettra-driver-admin");
            if (updated != null && updated.length > 0) {
                distributeClusterConfigZeroDowntime(updated);
            }
            return new NodeLifecycleResult(true, true, signalSent ? mechanism : "ALREADY_STOPPED",
                    String.format("Nodo '%s' (%s:%d) detenido limpiamente (STOPPED).", cleanId, host, grpcPort));
        }
        return new NodeLifecycleResult(signalSent, false, mechanism,
                String.format("Señal de apagado enviada a '%s' (%s:%d), pero el puerto sigue respondiendo.", cleanId, host, grpcPort));
    }

    /**
     * Inicia o reconecta un nodo del clúster (requiere rol {@code admin}). Si existe un directorio
     * local {@code ~/jettra-<nodeId>/start-node.sh}, lanza el proceso en segundo plano y verifica su arranque.
     */
    public synchronized NodeLifecycleResult startClusterNode(String nodeId) {
        assertAdminRole("startClusterNode");
        if (nodeId == null || nodeId.isBlank()) {
            return new NodeLifecycleResult(false, false, "NONE", "El ID del nodo es obligatorio.");
        }
        String cleanId = nodeId.trim();
        ResolvedNodeTarget target = resolveNodeTarget(cleanId);
        String host = target.host();
        int grpcPort = target.grpcPort();
        int restPort = target.restPort();
        String role = target.role();
        if (host != null && isNodeRunning(host, grpcPort, restPort)) {
            ringEngine.startPeer(cleanId);
            return new NodeLifecycleResult(true, true, "ALREADY_RUNNING",
                    String.format("Nodo '%s' (%s:%d) ya se encuentra en ejecución (RUNNING).", cleanId, host, grpcPort));
        }

        // 1. Intentar reiniciar contenedor Docker si existe (jettra-<nodeId> o <nodeId>)
        boolean dockerStarted = false;
        for (String candidateContainer : List.of("jettra-" + cleanId, cleanId)) {
            try {
                Process p = new ProcessBuilder("docker", "start", candidateContainer)
                        .redirectErrorStream(true)
                        .start();
                boolean finished = p.waitFor(4, java.util.concurrent.TimeUnit.SECONDS);
                if (finished && p.exitValue() == 0) {
                    dockerStarted = true;
                    break;
                }
            } catch (Exception ignored) {}
        }
        if (dockerStarted && host != null && grpcPort > 0) {
            boolean online = false;
            for (int i = 0; i < 16; i++) {
                try { Thread.sleep(250); } catch (InterruptedException e) { Thread.currentThread().interrupt(); break; }
                if (isNodeRunning(host, grpcPort, restPort)) {
                    online = true;
                    break;
                }
            }
            if (online) {
                ringEngine.startPeer(cleanId);
                markNodeRunningInClusterState(cleanId);
                return new NodeLifecycleResult(true, true, "DOCKER_START",
                        String.format("Contenedor del nodo '%s' (%s:%d) iniciado correctamente (RUNNING).", cleanId, host, grpcPort));
            }
        }

        // 2. Intentar iniciar script local <jettra.nodes.base.dir|user.home>/jettra-<nodeId>/start-node.sh si existe
        String baseNodesDir = System.getProperty("jettra.nodes.base.dir");
        if (baseNodesDir == null || baseNodesDir.isBlank()) {
            baseNodesDir = System.getProperty("user.home");
        }
        java.nio.file.Path nodeDir = java.nio.file.Path.of(baseNodesDir, "jettra-" + cleanId);
        java.nio.file.Path startScript = nodeDir.resolve("start-node.sh");
        boolean launched = false;
        Process launchedProc = null;
        if (java.nio.file.Files.isRegularFile(startScript)) {
            try {
                java.nio.file.Path logDir = java.nio.file.Path.of(baseNodesDir, "jettra-logs");
                java.nio.file.Files.createDirectories(logDir);
                java.io.File logFile = logDir.resolve(cleanId + ".log").toFile();
                launchedProc = new ProcessBuilder("bash", startScript.toAbsolutePath().toString(), cleanId, role)
                        .directory(nodeDir.toFile())
                        .redirectErrorStream(true)
                        .redirectOutput(ProcessBuilder.Redirect.appendTo(logFile))
                        .start();
                trackLaunchedNodeProcess(launchedProc);
                launched = true;
            } catch (Exception ignored) {}
        }

        if (launched && host != null && grpcPort > 0) {
            boolean online = false;
            for (int i = 0; i < 20; i++) {
                try { Thread.sleep(250); } catch (InterruptedException e) { Thread.currentThread().interrupt(); break; }
                if (isNodeRunning(host, grpcPort, restPort)) {
                    online = true;
                    break;
                }
            }
            if (online) {
                ringEngine.startPeer(cleanId);
                markNodeRunningInClusterState(cleanId);
                return new NodeLifecycleResult(true, true, "LOCAL_SCRIPT",
                        String.format("Nodo '%s' (%s:%d) iniciado correctamente (RUNNING) y reincorporado al clúster.", cleanId, host, grpcPort));
            }
            if (launchedProc != null) {
                terminateTrackedProcessTree(launchedProc.toHandle());
            }
            ringEngine.stopPeer(cleanId);
            return new NodeLifecycleResult(false, false, "LOCAL_SCRIPT_TIMEOUT",
                    String.format("Arranque lanzado para '%s' (%s:%d), pero el puerto sigue inaccesible (INACTIVE).", cleanId, host, grpcPort));
        }

        // 3. No reportar RUNNING si el nodo tiene host/puerto real pero el servicio TCP sigue inaccesible
        if (host != null && !host.isBlank() && grpcPort > 0) {
            if (isNodeRunning(host, grpcPort, restPort)) {
                ringEngine.startPeer(cleanId);
                markNodeRunningInClusterState(cleanId);
                return new NodeLifecycleResult(true, true, "REACHABLE",
                        String.format("Nodo '%s' (%s:%d) verificado como RUNNING.", cleanId, host, grpcPort));
            }
            ringEngine.stopPeer(cleanId);
            return new NodeLifecycleResult(false, false, "UNREACHABLE",
                    String.format("No se pudo iniciar el servicio real de '%s' en %s:%d (puerto inaccesible / INACTIVE). Inicie el proceso/contenedor del nodo o cree %s.",
                            cleanId, host, grpcPort, startScript));
        }

        boolean startedLocal = ringEngine.startPeer(cleanId);
        if (startedLocal) {
            return new NodeLifecycleResult(true, false, "RING_ENGINE",
                    String.format("Nodo '%s' marcado como RUNNING en el anillo local.", cleanId));
        }
        return new NodeLifecycleResult(false, false, "NOT_FOUND",
                String.format("No se encontró el nodo '%s' ni un script local en %s.", cleanId, startScript));
    }

    private static final java.util.Set<ProcessHandle> LAUNCHED_NODE_PROCESSES =
            java.util.concurrent.ConcurrentHashMap.newKeySet();
    private static final java.util.concurrent.atomic.AtomicBoolean LAUNCHED_PROCESS_HOOK_REGISTERED =
            new java.util.concurrent.atomic.AtomicBoolean(false);

    private static void trackLaunchedNodeProcess(Process process) {
        if (process == null) {
            return;
        }
        LAUNCHED_NODE_PROCESSES.add(process.toHandle());
        if (LAUNCHED_PROCESS_HOOK_REGISTERED.compareAndSet(false, true)) {
            Runtime.getRuntime().addShutdownHook(new Thread(
                    JettraClient::stopLaunchedNodeProcesses,
                    "jettra-driver-launched-nodes-cleanup"
            ));
        }
    }

    private static void terminateTrackedProcessTree(ProcessHandle handle) {
        if (handle == null) {
            return;
        }
        try {
            handle.descendants().forEach(desc -> {
                try {
                    desc.destroy();
                    desc.onExit().get(500, java.util.concurrent.TimeUnit.MILLISECONDS);
                } catch (Exception ignored) {
                    try { desc.destroyForcibly(); } catch (Exception ignored2) {}
                }
            });
        } catch (Exception ignored) {}
        try {
            handle.destroy();
            handle.onExit().get(500, java.util.concurrent.TimeUnit.MILLISECONDS);
        } catch (Exception ignored) {
            try { handle.destroyForcibly(); } catch (Exception ignored2) {}
        }
        LAUNCHED_NODE_PROCESSES.remove(handle);
    }

    /**
     * Detiene únicamente los procesos hijo lanzados desde {@link #startClusterNode(String)}
     * por esta JVM, sin afectar procesos externos ajenos a la ejecución actual.
     */
    public static int stopLaunchedNodeProcesses() {
        int stopped = 0;
        for (ProcessHandle ph : List.copyOf(LAUNCHED_NODE_PROCESSES)) {
            if (ph.isAlive()) {
                stopped++;
            }
            terminateTrackedProcessTree(ph);
        }
        return stopped;
    }

    private void markNodeRunningInClusterState(String nodeId) {
        try {
            java.nio.file.Path stateFile = prepareWritableClusterStateFile();
            syncStateFileWithPrimaryBeforeMutation(stateFile);
            byte[] updated = io.jettra.store.core.JettraConfigValidator.updateNodeStatusInStateFile(
                    stateFile, nodeId, "RUNNING", "jettra-driver-admin");
            if (updated != null && updated.length > 0) {
                distributeClusterConfigZeroDowntime(updated);
            }
        } catch (Exception ignored) {}
    }

    /**
     * RF-60: Consulta de forma no bloqueante las métricas en tiempo real de sincronización e inventario
     * (bases de datos, cantidad de buckets, cantidad de registros, procesos activos) de un nodo JettraStore
     * a través de {@code GET /api/v1/cluster/metrics}.
     */
    public String fetchNodeSyncMetricsJson(String host, int restPort, int timeoutMs) {
        if (host == null || host.isBlank() || restPort <= 0 || restPort > 65535) {
            return null;
        }
        int effectiveTimeout = Math.max(200, timeoutMs > 0 ? timeoutMs : 1200);
        try {
            java.net.http.HttpClient hc = java.net.http.HttpClient.newBuilder()
                    .connectTimeout(java.time.Duration.ofMillis(effectiveTimeout))
                    .build();
            java.net.http.HttpRequest req = java.net.http.HttpRequest.newBuilder()
                    .uri(java.net.URI.create("http://" + host.trim() + ":" + restPort + "/api/v1/cluster/metrics"))
                    .timeout(java.time.Duration.ofMillis(effectiveTimeout))
                    .GET()
                    .build();
            var resp = hc.send(req, java.net.http.HttpResponse.BodyHandlers.ofString());
            if (resp.statusCode() == 200 && resp.body() != null && !resp.body().isBlank()) {
                return resp.body();
            }
        } catch (Exception ignored) {
        }
        return null;
    }

    /**
     * RF-60: Suscribe un consumidor asíncrono (Virtual Thread) al stream SSE {@code /api/v1/cluster/live?stream=true}
     * de eventos de replicación en tiempo real sin bloquear operaciones de lectura/escritura.
     *
     * @return Handle {@link AutoCloseable} para cerrar la suscripción limpiamente.
     */
    public AutoCloseable subscribeReplicationEvents(
            String host,
            int restPort,
            java.util.function.Consumer<String> onEventJson) {
        if (host == null || host.isBlank() || restPort <= 0 || onEventJson == null) {
            return () -> {};
        }
        java.util.concurrent.atomic.AtomicBoolean active = new java.util.concurrent.atomic.AtomicBoolean(true);
        java.util.concurrent.atomic.AtomicReference<java.io.InputStream> streamRef = new java.util.concurrent.atomic.AtomicReference<>();
        Thread worker = Thread.ofVirtual().name("jettra-rf60-sse-" + host + "-" + restPort).start(() -> {
            long backoffMs = 350L;
            java.net.http.HttpClient hc = java.net.http.HttpClient.newBuilder()
                    .connectTimeout(java.time.Duration.ofMillis(1500))
                    .build();
            java.net.http.HttpRequest req = java.net.http.HttpRequest.newBuilder()
                    .uri(java.net.URI.create("http://" + host.trim() + ":" + restPort + "/api/v1/cluster/live?stream=true"))
                    .header("Accept", "text/event-stream")
                    .GET()
                    .build();
            while (active.get()) {
                try {
                    var resp = hc.send(req, java.net.http.HttpResponse.BodyHandlers.ofInputStream());
                    if (resp.statusCode() == 200) {
                        backoffMs = 350L;
                        try (java.io.InputStream is = resp.body();
                             var br = new java.io.BufferedReader(new java.io.InputStreamReader(is, java.nio.charset.StandardCharsets.UTF_8))) {
                            streamRef.set(is);
                            String line;
                            while (active.get() && (line = br.readLine()) != null) {
                                if (line.startsWith("data:")) {
                                    String json = line.substring("data:".length()).trim();
                                    if (!json.isEmpty()) {
                                        try {
                                            onEventJson.accept(json);
                                        } catch (Throwable ignored) {}
                                    }
                                }
                            }
                        } finally {
                            streamRef.set(null);
                        }
                    }
                } catch (Exception ignored) {
                }
                if (!active.get()) {
                    break;
                }
                try {
                    long jitter = java.util.concurrent.ThreadLocalRandom.current().nextLong(50L, 200L);
                    Thread.sleep(backoffMs + jitter);
                    backoffMs = Math.min(4000L, backoffMs * 2L);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        });
        return () -> {
            active.set(false);
            java.io.InputStream is = streamRef.getAndSet(null);
            if (is != null) {
                try { is.close(); } catch (Exception ignored) {}
            }
            worker.interrupt();
        };
    }

    // =========================================================================
    // RF-84: Sincronización de Usuarios y Roles Asignados contra Nodo PRIMARY
    // =========================================================================

    private ClusterProbeTarget resolveActivePrimaryRestEndpointForUsers() {
        io.jettra.store.JettraStoreServer activeSrv = resolveActiveServer();
        if (activeSrv != null && activeSrv.isRunning()
                && activeSrv.getConfig() != null
                && activeSrv.getConfig().getNodeRole() == ClusterNode.Role.PRIMARY) {
            String ip = activeSrv.getConfig().getNodeIp();
            if (ip == null || ip.isBlank() || "0.0.0.0".equals(ip) || "*".equals(ip)) ip = "127.0.0.1";
            int rp = activeSrv.getBoundRestPort() > 0 ? activeSrv.getBoundRestPort() : activeSrv.getConfig().getRestPort();
            return new ClusterProbeTarget(ip, activeSrv.getConfig().getGrpcPort(), rp);
        }
        List<ClusterProbeTarget> candidates = new ArrayList<>();
        if (activeConnectionStateFile != null && Files.exists(activeConnectionStateFile)) {
            for (var cn : io.jettra.driver.config.JettraConnectionConfigManager
                    .parseOrderedNodesFromConnectionStateFile(activeConnectionStateFile)) {
                int rp = cn.restPort() > 0 ? cn.restPort() : deriveRestPortForNode(cn.grpcPort());
                ClusterProbeTarget t = new ClusterProbeTarget(cn.ip(), cn.grpcPort(), rp);
                if ("PRIMARY".equalsIgnoreCase(cn.role())) {
                    candidates.add(0, t);
                } else {
                    candidates.add(t);
                }
            }
        }
        if (config != null) {
            for (String ep : config.getClusterEndpoints()) {
                int colon = ep.lastIndexOf(':');
                String h = colon > 0 ? ep.substring(0, colon).trim() : ep.trim();
                int gp = 50001;
                if (colon > 0) {
                    try { gp = Integer.parseInt(ep.substring(colon + 1).trim()); } catch (Exception ignored) {}
                }
                candidates.add(new ClusterProbeTarget(h, gp, deriveRestPortForNode(gp)));
            }
        }
        if (ringEngine != null) {
            JettraStoreConfig storeCfg = null;
            try { storeCfg = JettraStoreConfig.load(); } catch (Exception ignored) {}
            for (ClusterNode p : ringEngine.getPeers()) {
                int rp = -1;
                if (storeCfg != null && storeCfg.getAllClusterNodes() != null) {
                    for (var cn : storeCfg.getAllClusterNodes()) {
                        if (cn.grpcPort() == p.getPort() && cn.restPort() > 0) {
                            rp = cn.restPort();
                            break;
                        }
                    }
                }
                if (rp <= 0) rp = deriveRestPortForNode(p.getPort());
                ClusterProbeTarget t = new ClusterProbeTarget(p.getIp(), p.getPort(), rp);
                if (p.getRole() == ClusterNode.Role.PRIMARY) candidates.add(0, t);
                else candidates.add(t);
            }
        }
        ClusterProbeTarget fallback = null;
        for (ClusterProbeTarget t : candidates) {
            NodeProbeResult probe = probeJettraNode(t.host(), t.grpcPort(), t.restPort(), 250);
            if (probe.alive()) {
                int rp = t.restPort() > 0 ? t.restPort() : deriveRestPortForNode(t.grpcPort());
                ClusterProbeTarget resolved = new ClusterProbeTarget(t.host(), t.grpcPort(), rp);
                if ("PRIMARY".equalsIgnoreCase(probe.reportedRole())) {
                    return resolved;
                }
                if (fallback == null) fallback = resolved;
            }
        }
        return fallback;
    }

    private String resolveAuthTokenForRest(java.net.http.HttpClient hc, String host, int restPort) {
        if (this.sessionToken != null && !this.sessionToken.isBlank()) {
            return this.sessionToken;
        }
        return acquireNodeJwtToken(hc, host, restPort);
    }

    /**
     * Consulta en vivo {@code /api/v1/cluster/users} al nodo {@code PRIMARY} activo.
     * Retorna {@code null} si ningún endpoint HTTP REST respondió HTTP 200.
     */
    private synchronized String fetchRemoteClusterUsersBodyStrict() {
        ClusterProbeTarget target = resolveActivePrimaryRestEndpointForUsers();
        if (target == null || target.restPort() <= 0) {
            return null;
        }
        try {
            java.net.http.HttpClient hc = java.net.http.HttpClient.newBuilder()
                    .connectTimeout(java.time.Duration.ofMillis(700)).build();
            String token = resolveAuthTokenForRest(hc, target.host(), target.restPort());
            java.net.http.HttpRequest.Builder rb = java.net.http.HttpRequest.newBuilder()
                    .uri(java.net.URI.create("http://" + target.host() + ":" + target.restPort() + "/api/v1/cluster/users"))
                    .timeout(java.time.Duration.ofMillis(1500))
                    .GET();
            if (token != null && !token.isBlank()) {
                rb.header("Authorization", "Bearer " + token);
            }
            var resp = hc.send(rb.build(), java.net.http.HttpResponse.BodyHandlers.ofString());
            if (resp.statusCode() == 200 && resp.body() != null && !resp.body().isBlank()) {
                securityManager.importUsersSnapshotBytes(resp.body().getBytes(java.nio.charset.StandardCharsets.UTF_8), true);
                return resp.body();
            }
        } catch (Exception ignored) {}
        return null;
    }

    /**
     * Sincroniza la lista de usuarios y roles asignados por base de datos desde el nodo {@code PRIMARY} activo.
     */
    public synchronized String fetchClusterUsersJson() {
        String body = fetchRemoteClusterUsersBodyStrict();
        return body != null ? body : securityManager.exportPublicUsersJson();
    }

    public List<JettraSecurityManager.UserAccount> syncAndListClusterUsers() {
        fetchClusterUsersJson();
        return new ArrayList<>(securityManager.listUsers());
    }

    /**
     * Variante estricta para consumidores con almacenamiento propio (como JettraStoreExplorer):
     * retorna {@code null} si ningún nodo PRIMARY respondió HTTP 200, evitando sobrescribir usuarios locales.
     */
    public synchronized List<JettraSecurityManager.UserAccount> fetchRemoteClusterUsersStrict() {
        String body = fetchRemoteClusterUsersBodyStrict();
        if (body == null) {
            return null;
        }
        return new ArrayList<>(securityManager.listUsers());
    }

    public synchronized boolean syncClusterUserAction(
            String action,
            String username,
            String password,
            String role,
            String database,
            String databaseRole,
            Map<String, String> databaseRoles) {
        ClusterProbeTarget target = resolveActivePrimaryRestEndpointForUsers();
        if (target == null || target.restPort() <= 0) {
            return false;
        }
        try {
            StringBuilder json = new StringBuilder("{");
            json.append("\"action\":\"").append(escapeUserJson(action)).append("\"");
            if (username != null) json.append(",\"username\":\"").append(escapeUserJson(username)).append("\"");
            if (password != null) json.append(",\"password\":\"").append(escapeUserJson(password)).append("\"");
            if (role != null) json.append(",\"role\":\"").append(escapeUserJson(role)).append("\"");
            if (database != null) json.append(",\"database\":\"").append(escapeUserJson(database)).append("\"");
            if (databaseRole != null) json.append(",\"databaseRole\":\"").append(escapeUserJson(databaseRole)).append("\"");
            if (databaseRoles != null) {
                json.append(",\"databaseRoles\":{");
                int i = 0;
                for (var e : databaseRoles.entrySet()) {
                    if (i++ > 0) json.append(",");
                    json.append("\"").append(escapeUserJson(e.getKey())).append("\":\"").append(escapeUserJson(e.getValue())).append("\"");
                }
                json.append("}");
            }
            json.append("}");

            java.net.http.HttpClient hc = java.net.http.HttpClient.newBuilder()
                    .connectTimeout(java.time.Duration.ofMillis(700)).build();
            String token = resolveAuthTokenForRest(hc, target.host(), target.restPort());
            java.net.http.HttpRequest.Builder rb = java.net.http.HttpRequest.newBuilder()
                    .uri(java.net.URI.create("http://" + target.host() + ":" + target.restPort() + "/api/v1/cluster/users"))
                    .timeout(java.time.Duration.ofMillis(2000))
                    .header("Content-Type", "application/json")
                    .POST(java.net.http.HttpRequest.BodyPublishers.ofString(json.toString()));
            if (token != null && !token.isBlank()) {
                rb.header("Authorization", "Bearer " + token);
            }
            var resp = hc.send(rb.build(), java.net.http.HttpResponse.BodyHandlers.ofString());
            if (resp.statusCode() == 200 && resp.body() != null) {
                securityManager.importUsersSnapshotBytes(resp.body().getBytes(java.nio.charset.StandardCharsets.UTF_8), true);
                return true;
            }
        } catch (Exception ignored) {}
        return false;
    }

    private static String escapeUserJson(String s) {
        if (s == null) return "";
        return s.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n").replace("\r", "");
    }
}
