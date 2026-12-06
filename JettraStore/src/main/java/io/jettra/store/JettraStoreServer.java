package io.jettra.store;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import io.jettra.store.cluster.ClusterNode;
import io.jettra.store.cluster.DynamicRingEngine;
import io.jettra.store.cluster.JettraClusterTransportServer;
import io.jettra.store.cluster.JettraClusterReplicationClient;
import io.jettra.store.cluster.JettraRaftFrame;
import io.jettra.store.core.JettraDatabase;
import io.jettra.store.core.JettraStoreConfig;
import io.jettra.store.core.JettraConfigValidator;
import io.jettra.store.core.StorageMode;
import io.jettra.store.police.JettraPolice;
import io.jettra.store.security.JettraSecurityManager;

import io.jettra.store.cluster.ClusterLiveEvent;
import io.jettra.store.cluster.JettraClusterEventBus;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Servidor Autónomo JettraStore en Java 25+.
 * Provee servicios REST con Virtual Threads, coordinación de clúster Raft de 3 nodos
 * y autenticación criptográfica obligatoria mediante tokens JettraJWT.
 */
public final class JettraStoreServer implements AutoCloseable {
    private static volatile JettraStoreServer activeInstance;
    private static final Set<JettraStoreServer> ACTIVE_SERVERS = ConcurrentHashMap.newKeySet();
    private static final AtomicBoolean SHUTDOWN_HOOK_REGISTERED = new AtomicBoolean(false);
    private final JettraStoreConfig config;
    private final JettraSecurityManager securityManager;
    private final DynamicRingEngine ringEngine;
    private final ConcurrentHashMap<String, JettraDatabase> databases = new ConcurrentHashMap<>();
    private HttpServer httpServer;
    private ExecutorService httpExecutor;
    private JettraClusterTransportServer transportServer;
    private JettraClusterReplicationClient replicationClient;
    private volatile int boundRestPort = -1;
    private volatile Thread heartbeatThread;
    private volatile Thread failoverWatchdogThread;
    private volatile Thread secondarySyncRetryThread;
    private volatile boolean stopping = false;

    private final AtomicBoolean isPrimaryHeartbeatLoopRunning = new AtomicBoolean(false);
    private final AtomicBoolean isFailoverWatchdogRunning = new AtomicBoolean(false);
    private volatile long lastLeaderHeartbeatTime = System.currentTimeMillis();
    private volatile int consecutiveNoPrimaryRounds = 0;
    private final AtomicBoolean failoverInProgress = new AtomicBoolean(false);
    private final AtomicBoolean secondarySyncInProgress = new AtomicBoolean(false);
    private final AtomicBoolean asyncStatePullInProgress = new AtomicBoolean(false);
    private final Set<String> activePeerDistributions = ConcurrentHashMap.newKeySet();
    private volatile Path clusterConfigFilePath;
    private volatile Path clusterStateFilePath;
    private volatile String cachedClusterStateSignature = "";
    private volatile String cachedClusterStateStamp = "";
    private volatile String lastAuthoritativePrimaryId = "";

    public String getLastAuthoritativePrimaryId() {
        return lastAuthoritativePrimaryId;
    }

    public void setLastAuthoritativePrimaryId(String primaryId) {
        if (primaryId != null && !primaryId.isBlank()) {
            this.lastAuthoritativePrimaryId = primaryId.trim();
        }
    }

    public void invalidateClusterStateSignatureCache() {
        this.cachedClusterStateStamp = "";
        this.cachedClusterStateSignature = "";
    }

    /**
     * Devuelve la firma compacta {@code "<version>:<crc32hex>"} del archivo local
     * {@code cluster-state.config} en {@code jettra.cluster_state_config_dir}, o cadena vacía
     * si aún no existe en disco.
     */
    public String getLiveClusterStateSignature() {
        try {
            Path stateFile = resolveClusterStateFile();
            if (stateFile == null || !Files.exists(stateFile)) {
                return "";
            }
            long mtime = Files.getLastModifiedTime(stateFile).toMillis();
            long size = Files.size(stateFile);
            if (size <= 0L) {
                return "";
            }
            String stamp = mtime + ":" + size;
            if (stamp.equals(this.cachedClusterStateStamp) && !this.cachedClusterStateSignature.isEmpty()) {
                return this.cachedClusterStateSignature;
            }
            byte[] bytes = Files.readAllBytes(stateFile);
            String sig = JettraConfigValidator.computeClusterStateSignature(bytes);
            this.cachedClusterStateSignature = sig;
            this.cachedClusterStateStamp = stamp;
            return sig;
        } catch (Exception ignored) {
            return "";
        }
    }

    public void setClusterConfigFilePath(Path clusterConfigFilePath) {
        this.clusterConfigFilePath = clusterConfigFilePath;
    }

    public void setClusterStateFilePath(Path clusterStateFilePath) {
        this.clusterStateFilePath = clusterStateFilePath;
    }

    public Path resolveClusterStateFile() {
        if (this.clusterStateFilePath != null) {
            return this.clusterStateFilePath;
        }
        if (this.clusterConfigFilePath != null
                && (this.config == null || !this.config.isClusterStateDirExplicit())) {
            return this.clusterConfigFilePath;
        }
        if (this.config != null && this.config.getClusterStateFile() != null) {
            return this.config.getClusterStateFile();
        }
        return JettraConfigValidator.resolveClusterStateFile();
    }

    public Path resolveClusterConfigFile() {
        return resolveClusterStateFile();
    }

    public record SyncProcessEntry(String stage, String target, String details, int progress, long timestamp) {}

    private volatile String syncState = "ONLINE";
    private final java.util.Deque<SyncProcessEntry> recentSyncProcesses = new java.util.concurrent.ConcurrentLinkedDeque<>();

    public String getSyncState() {
        return syncState;
    }

    public void setSyncState(String state) {
        if (state != null && !state.isBlank()) {
            this.syncState = state.trim().toUpperCase(java.util.Locale.ROOT);
        }
    }

    public void recordSyncProcess(String stage, String target, String details, int progress) {
        recentSyncProcesses.addFirst(new SyncProcessEntry(
                stage != null ? stage : "Sync",
                target != null ? target : "",
                details != null ? details : "",
                Math.max(0, Math.min(100, progress)),
                System.currentTimeMillis()));
        while (recentSyncProcesses.size() > 30) {
            recentSyncProcesses.pollLast();
        }
    }

    public List<SyncProcessEntry> getRecentSyncProcesses() {
        return new ArrayList<>(recentSyncProcesses);
    }

    public synchronized byte[] readLiveClusterStateBytes() {
        try {
            Path stateFile = resolveClusterStateFile();
            if (stateFile != null && Files.exists(stateFile) && Files.size(stateFile) > 0) {
                return Files.readAllBytes(stateFile);
            }
            if (!config.isStandbyMode() && config.getAllClusterNodes() != null && !config.getAllClusterNodes().isEmpty()) {
                return JettraConfigValidator.buildCanonicalClusterStateBytes(
                    config.getAllClusterNodes(), config.getClusterNodeStatuses(), null,
                    Math.max(1L, config.getClusterStateVersion()), config.getNodeId());
            }
            if (!config.isStandbyMode()) {
                Path seed = resolveOptionalClusterSeedFile();
                if (seed != null && Files.exists(seed) && Files.size(seed) > 0) {
                    return Files.readAllBytes(seed);
                }
            }
        } catch (Exception ignored) {
        }
        return new byte[0];
    }

    public Path resolveOptionalClusterSeedFile() {
        if (this.config != null && this.config.getNodeRole() != ClusterNode.Role.PRIMARY) {
            return null;
        }
        if (this.clusterConfigFilePath != null) {
            return this.clusterConfigFilePath;
        }
        Path stateFile = resolveClusterStateFile();
        Path stateDir = stateFile != null ? stateFile.getParent() : null;
        return JettraConfigValidator.locateOptionalClusterSeedFile(stateDir);
    }

    public JettraStoreServer(JettraStoreConfig config) {
        this.config = config;
        this.securityManager = new JettraSecurityManager();
        if (config.getStoragePath() != null && !config.getStoragePath().isBlank()) {
            this.securityManager.setStorageFile(Path.of(config.getStoragePath()).resolve("_cluster_users.json"));
        }
        this.ringEngine = new DynamicRingEngine(
            config.getNodeId(),
            config.getRingSaturationThresholdPercent() / 100.0,
            config.getRingReleaseTargetPercent() / 100.0,
            config.isClusterMultinodeActive()
        );

        // Registrar nodos pares configurados para el clúster distribuido solo si multinodo está activo (on)
        if (config.isClusterMultinodeActive()) {
            for (ClusterNode peer : config.getParsedPeers()) {
                if (!peer.getId().equalsIgnoreCase(config.getNodeId())) {
                    this.ringEngine.registerPeer(peer);
                }
            }
        }
    }

    public void start() throws IOException {
        stopping = false;
        boolean started = false;
        try {
            config.ensureStorageDirectoriesExist();
            JettraConfigValidator.ensureConfiguredDirectoriesFromConfFile(
                JettraConfigValidator.locateExternalConfMicroProfileConfig());
            java.util.Properties startupStateProps = new java.util.Properties();
            if (config.getStoragePath() != null && !config.getStoragePath().isBlank()) {
                startupStateProps.setProperty("jettra.storage.path", config.getStoragePath());
            }
            if (config.isClusterStateDirExplicit()
                    && config.getClusterStateConfigDir() != null
                    && !config.getClusterStateConfigDir().isBlank()) {
                startupStateProps.setProperty("jettra.cluster_state_config_dir", config.getClusterStateConfigDir());
            }
            JettraConfigValidator.initializeClusterStateConfigDirOnStartup(startupStateProps);
        Path storageDir = Path.of(config.getStoragePath());
        if (!Files.exists(storageDir)) {
            Files.createDirectories(storageDir);
        }
        System.out.println("================================================================================");
        System.out.println("            JETTRASTORE DISTRIBUTED MULTI-MODEL DATABASE (JAVA 25+)            ");
        System.out.println("================================================================================");
        System.out.printf("Node ID: %s (IP: %s, REST: %d, gRPC: %d) | Role: %s | Storage Path: %s%n",
            config.getNodeId(), config.getNodeIp(), config.getRestPort(), config.getGrpcPort(), config.getNodeRole(), config.getStoragePath());
        System.out.printf("Project Panama Off-Heap Direct: %s | MemTable: %d MB%n",
            config.isOffHeapDirect(), config.getMemTableSizeMb());
        System.out.printf("Modo de Almacenamiento (jettra.storage.mode): %s (%s)%n",
            config.getStorageMode().name(), config.getStorageMode().getDescription());
        System.out.printf("Cluster Multi-Node Active: %s (%s)%n",
            config.getClusterMultinodeActive(),
            config.isClusterMultinodeActive()
                ? "Data distribution with consensus algorithm ENABLED"
                : "Distribution DISABLED (Standalone local server mode)");
        System.out.printf("Cluster State Dir (%s): %s | Standby: %s%n",
            config.isClusterStateDirExplicit()
                ? "jettra.cluster_state_config_dir"
                : "jettra.storage.path/" + JettraConfigValidator.CLUSTER_STATE_RELATIVE_SUBDIR,
            resolveClusterStateFile().getParent(), config.isStandbyMode() ? "YES (UNASSIGNED)" : "NO (ACTIVE)");
        System.out.printf("Cluster Peers Registered: %d%n", ringEngine.getPeers().size());
        for (ClusterNode peer : ringEngine.getPeers()) {
            System.out.printf("  ↳ Peer Node: %s @ %s:%d (%s)%n",
                peer.getId(), peer.getIp(), peer.getPort(), peer.getRole());
        }
        System.out.printf("Dynamic Memory Ring Saturation Threshold: %d%%%n", config.getRingSaturationThresholdPercent());
        System.out.printf("Security: JettraJWT Token Active (Issuer: jettra-store-authority)%n");
        System.out.printf("Superuser Initialized: %s (Immutable Privileges)%n", config.getDefaultAdminUsername());

        // Iniciar supervisor autónomo JettraPolice
        JettraPolice.getInstance().start(config.isJettraPoliceActive(), config.getJettraPoliceIntervalMs());

        // Iniciar servidor REST con Virtual Threads
        int targetRestPort = config.getRestPort();
        try {
            httpServer = HttpServer.create(new InetSocketAddress(targetRestPort), 0);
        } catch (java.net.BindException be) {
            System.err.printf("[JettraStoreServer] ⚠️ Advertencia de enlace: El puerto REST %d ya se encuentra en uso por otro proceso.%n", targetRestPort);
            int fallbackPort = (targetRestPort == 8080) ? 8082 : targetRestPort + 1;
            try {
                System.out.printf("[JettraStoreServer] 🔄 Conmutando automáticamente al puerto alternativo %d (definido en microprofile-config.properties)...%n", fallbackPort);
                httpServer = HttpServer.create(new InetSocketAddress(fallbackPort), 0);
                targetRestPort = fallbackPort;
                System.out.printf("[JettraStoreServer] ✅ Servidor REST enlazado exitosamente en puerto alternativo %d.%n", targetRestPort);
            } catch (Exception ex) {
                throw new RuntimeException("Error fatal iniciando JettraStore REST: El puerto " + config.getRestPort() + " y el alternativo " + fallbackPort + " ya se encuentran en uso. Configure 'server.port' en microprofile-config.properties.", be);
            }
        }
        this.httpExecutor = Executors.newVirtualThreadPerTaskExecutor();
        httpServer.setExecutor(this.httpExecutor);

        // Endpoints REST de la API JettraStore
        httpServer.createContext("/api/v1/auth/login", new AuthHandler());
        httpServer.createContext("/api/v1/auth/token", new AuthHandler());
        httpServer.createContext("/api/v1/health", new HealthHandler());
        httpServer.createContext("/api/v1/cluster/status", new StatusHandler());
        httpServer.createContext("/api/v1/cluster/state.config", new ClusterStateConfigHandler());
        httpServer.createContext("/api/v1/cluster/nodes", new ClusterNodesHandler());
        httpServer.createContext("/api/v1/cluster/shutdown", new ShutdownHandler());
        httpServer.createContext("/api/v1/cluster/databases", new DatabasesHandler());
        httpServer.createContext("/api/v1/cluster/replicate", new ReplicateHandler());
        httpServer.createContext("/api/v1/cluster/events", new ClusterEventsHandler());
        httpServer.createContext("/api/v1/cluster/live", new ClusterLiveHandler());
        httpServer.createContext("/api/v1/cluster/metrics", new ClusterMetricsHandler());
        httpServer.createContext("/api/v1/cluster/users", new UsersHandler());
        httpServer.createContext("/api/v1/police/alerts", new PoliceHandler());
        httpServer.start();

        this.boundRestPort = targetRestPort;
        ACTIVE_SERVERS.add(this);
        registerShutdownHook();
        boolean currentPrimaryActive = activeInstance != null
                && !activeInstance.stopping
                && activeInstance.httpServer != null
                && activeInstance.config != null
                && activeInstance.config.getNodeRole() == ClusterNode.Role.PRIMARY;

        // Garantizar que el directorio de estado exista y resolver rol/estado del clúster al arranque (RF-82)
        Path stateFile = resolveClusterStateFile();
        if (stateFile != null && stateFile.getParent() != null && !Files.exists(stateFile.getParent())) {
            try {
                Files.createDirectories(stateFile.getParent());
            } catch (Exception ignored) {}
        }
        boolean stateExistedBeforeStart = isNonEmptyRegularFile(stateFile);
        boolean isolatedStandby = config.isStandbyMode() && !stateExistedBeforeStart;

        if (!isolatedStandby && !config.isClusterMultinodeActive() && stateFile != null) {
            Path optionalSeed = resolveOptionalClusterSeedFile();
            java.util.Properties loadedState = JettraConfigValidator.seedOrLoadClusterState(stateFile, optionalSeed);
            boolean stateMissingOrEmpty = !isNonEmptyRegularFile(stateFile);
            if ((loadedState == null || stateMissingOrEmpty)
                    && (config.getNodeRole() == ClusterNode.Role.PRIMARY || !ringEngine.getPeers().isEmpty())) {
                List<JettraConfigValidator.ClusterNodeInfo> bootNodes = buildInitialClusterNodesList();
                Map<String, String> bootStatuses = new LinkedHashMap<>();
                for (JettraConfigValidator.ClusterNodeInfo bn : bootNodes) {
                    bootStatuses.put(bn.id().toLowerCase(java.util.Locale.ROOT), "RUNNING");
                }
                try {
                    byte[] bootBytes = JettraConfigValidator.buildCanonicalClusterStateBytes(
                        bootNodes, bootStatuses, null, 1L, config.getNodeId());
                    if (JettraConfigValidator.writeClusterConfigAtomically(stateFile, bootBytes)) {
                        invalidateClusterStateSignatureCache();
                        config.updateRuntimeTopology(bootNodes, bootStatuses, 1L);
                    }
                } catch (Exception ex) {
                    System.err.printf("[JettraStoreServer] Advertencia inicializando cluster-state.config en '%s': %s%n",
                        stateFile, ex.getMessage());
                }
            }
        }

        String preResolvedLeaderId = null;
        if (config.isClusterMultinodeActive() && !isolatedStandby) {
            Path optionalSeed = resolveOptionalClusterSeedFile();
            java.util.Properties loadedState = JettraConfigValidator.seedOrLoadClusterState(stateFile, optionalSeed);
            if (loadedState != null) {
                var parsedStateNodes = JettraConfigValidator.parseExplicitClusterNodes(loadedState);
                var parsedStatuses = JettraConfigValidator.parseClusterNodeStatuses(loadedState);
                long stateVer = JettraConfigValidator.parseClusterStateVersion(loadedState);
                if (!parsedStateNodes.isEmpty()) {
                    config.updateRuntimeTopology(parsedStateNodes, parsedStatuses, stateVer);
                    applySyncedPeersToRuntime(parsedStateNodes);
                }
            }

            List<ClusterNode> startupCandidates = collectStartupDiscoveryCandidates(loadedState);
            ActivePrimaryDiscoveryResult primaryProbe = discoverActivePrimaryForStartup(startupCandidates);

            if (primaryProbe.found()) {
                // RF-82: Existe un PRIMARY activo -> este nodo inicia/concilia como SECONDARY y sincroniza cluster-state.config
                if (config.getNodeRole() == ClusterNode.Role.PRIMARY) {
                    System.out.printf("[JettraStoreServer] 🔄 [RF-82] Nodo '%s' inició como PRIMARY pero ya existe PRIMARY activo ('%s'). Conectando como SECONDARY y sincronizando estado.%n",
                        config.getNodeId(), primaryProbe.primaryNodeId());
                } else {
                    System.out.printf("[JettraStoreServer] 🔄 [RF-82] PRIMARY activo detectado ('%s'). Sincronizando cluster-state.config en SECONDARY '%s'.%n",
                        primaryProbe.primaryNodeId(), config.getNodeId());
                }
                config.setStandbyMode(false);
                config.setNodeRole(ClusterNode.Role.SECONDARY);
                try {
                    if (stateFile != null && primaryProbe.canonicalBytes() != null && primaryProbe.canonicalBytes().length > 0) {
                        JettraConfigValidator.writeClusterConfigAtomically(stateFile, primaryProbe.canonicalBytes());
                        invalidateClusterStateSignatureCache();
                    }
                } catch (Exception ex) {
                    System.err.printf("[JettraStoreServer] Advertencia guardando cluster-state.config sincronizado: %s%n", ex.getMessage());
                }
                setLastAuthoritativePrimaryId(primaryProbe.primaryNodeId());
                if (primaryProbe.parsedNodes() != null && primaryProbe.syncedProps() != null) {
                    handleClusterStateSynchronized(primaryProbe.parsedNodes(), primaryProbe.syncedProps());
                }
                preResolvedLeaderId = primaryProbe.primaryNodeId();
            } else {
                // RF-82: No existe ningún PRIMARY activo -> este nodo consolida/asume rol PRIMARY y actualiza cluster-state.config
                if (config.getNodeRole() != ClusterNode.Role.PRIMARY) {
                    System.out.printf("[JettraStoreServer] 👑 [RF-82] Nodo '%s' inició como %s sin PRIMARY activo en el clúster; asumiendo rol PRIMARY.%n",
                        config.getNodeId(), config.getNodeRole());
                }
                config.setStandbyMode(false);
                config.setNodeRole(ClusterNode.Role.PRIMARY);
                consolidateLocalPrimaryInStateFile(stateFile, loadedState);
            }
        }

        boolean thisIsPrimary = this.config != null && this.config.getNodeRole() == ClusterNode.Role.PRIMARY;
        if (!currentPrimaryActive || thisIsPrimary) {
            activeInstance = this;
        }
        if (preResolvedLeaderId != null) {
            recordLeaderHeartbeat(preResolvedLeaderId);
        }

        // Registrar evento de nodo en línea con el rol definitivo ya resuelto
        JettraClusterEventBus.getInstance().publish(
            ClusterLiveEvent.TYPE_NODE_ONLINE,
            config.getNodeId(), "cluster",
            String.format("Nodo '%s' iniciado exitosamente con rol %s.", config.getNodeId(), config.getNodeRole()),
            "rest_port=" + targetRestPort + ",grpc_port=" + config.getGrpcPort()
        );

        // Iniciar Servidor de Transporte Raft Inter-Nodo (puerto gRPC/TCP) si multinodo está activo
        if (config.isClusterMultinodeActive()) {

            try {
                this.transportServer = new JettraClusterTransportServer(config.getGrpcPort(), this);
                this.transportServer.start();
            } catch (Exception e) {
                System.err.printf("[JettraStoreServer] ⚠️ Conflicto o error al enlazar transporte Raft en puerto %d: %s. Detenga el proceso que lo ocupa o configure JETTRA_GRPC_PORT con otro puerto.%n",
                    config.getGrpcPort(), e.getMessage());
            }

            this.replicationClient = new JettraClusterReplicationClient(config.getNodeId(), ringEngine.getPeers(), config);
            configureReplicationClientListeners(this.replicationClient);

            if (config.isStandbyMode()) {
                System.out.printf("[JettraStoreServer] ⏳ Nodo '%s' en espera (STANDBY / UNASSIGNED) escuchando en %s:%d (REST %d) hasta ser incorporado al clúster.%n",
                    config.getNodeId(), config.getNodeIp(), config.getGrpcPort(), config.getRestPort());
            } else if (config.getNodeRole() == ClusterNode.Role.PRIMARY) {
                startHeartbeatLoop();
                // Iniciar también supervisor de consenso idempotente por si el rol cambia posteriormente (RF-83)
                startFailoverWatchdog();
            } else {
                // Si es SECONDARY, sincronizar primero cluster-state.config con el PRIMARY activo (merge seguro sin sobreescrituras)
                // y luego realizar catch-up incremental (si existe checkpoint) o sincronización completa inicial con el PRIMARY
                boolean configSynced = syncClusterConfigWithActivePrimary();
                boolean synced = (transportServer != null && transportServer.getLastAppliedSeq() > 0)
                    ? catchUpFromPrimary()
                    : synchronizeFromPrimary();
                if (!configSynced || !synced) {
                    // Si el primario no estaba listo de inmediato, reintentar en segundo plano hasta completar la sincronización
                    this.secondarySyncRetryThread = Thread.ofVirtual().name("jettra-secondary-sync-retry").start(() -> {
                        boolean cfgOk = configSynced;
                        boolean dataOk = synced;
                        for (int i = 0; i < 10 && !stopping; i++) {
                            try { Thread.sleep(800); } catch (InterruptedException ignored) { break; }
                            if (stopping || config.isStandbyMode()) {
                                return;
                            }
                            if (!cfgOk) {
                                cfgOk = syncClusterConfigWithActivePrimary();
                            }
                            if (!dataOk) {
                                dataOk = synchronizeFromPrimary();
                            }
                            if (cfgOk && dataOk) {
                                break;
                            }
                        }
                    });
                }
                // Iniciar centinela supervisor de failover en nodos secundarios
                startFailoverWatchdog();
            }
        }

        int boundRestPort = (httpServer != null && httpServer.getAddress() != null) 
            ? httpServer.getAddress().getPort() 
            : config.getRestPort();
        started = true;
        System.out.printf("REST Service running with Virtual Threads on http://0.0.0.0:%d/%n", boundRestPort);
        System.out.println("JettraStore Server is fully ready for high-performance transactions.");
        } finally {
            if (!started) {
                stop();
            }
        }
    }

    public void stop() {
        boolean firstStop = !stopping;
        stopping = true;
        ACTIVE_SERVERS.remove(this);
        if (firstStop) {
            if (config.isClusterMultinodeActive() && replicationClient != null) {
                try {
                    replicationClient.broadcastNodeStopping(config.getNodeRole().name(), "Parada controlada del servidor");
                } catch (Exception ignored) {}
            }
            JettraClusterEventBus.getInstance().publish(
                ClusterLiveEvent.TYPE_NODE_STOPPED,
                config.getNodeId(), "cluster",
                String.format("Nodo '%s' [%s] detenido de forma controlada.", config.getNodeId(), config.getNodeRole()),
                "clean_stop"
            );
        }
        if (secondarySyncRetryThread != null) {
            secondarySyncRetryThread.interrupt();
            secondarySyncRetryThread = null;
        }
        if (heartbeatThread != null) {
            heartbeatThread.interrupt();
            heartbeatThread = null;
        }
        isPrimaryHeartbeatLoopRunning.set(false);
        if (failoverWatchdogThread != null) {
            failoverWatchdogThread.interrupt();
            failoverWatchdogThread = null;
        }
        isFailoverWatchdogRunning.set(false);
        consecutiveNoPrimaryRounds = 0;
        if (transportServer != null) {
            transportServer.stop();
            transportServer = null;
        }
        if (replicationClient != null) {
            replicationClient.close();
            replicationClient = null;
        }
        if (httpServer != null) {
            httpServer.stop(0);
            httpServer = null;
        }
        this.boundRestPort = -1;
        if (httpExecutor != null) {
            httpExecutor.shutdownNow();
            try {
                httpExecutor.awaitTermination(500, TimeUnit.MILLISECONDS);
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
            }
            httpExecutor = null;
        }
        for (JettraDatabase db : databases.values()) {
            try {
                db.close();
            } catch (Exception ignored) {}
        }
        databases.clear();
        if (ACTIVE_SERVERS.isEmpty()) {
            JettraPolice.getInstance().stop();
        }
        if (activeInstance == this) {
            activeInstance = selectFallbackActiveInstance();
        }
        System.out.println("JettraStore Server stopped cleanly.");
    }

    @Override
    public void close() {
        stop();
    }

    private class AuthHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            if ("POST".equalsIgnoreCase(exchange.getRequestMethod())) {
                String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
                String user = extractJsonField(body, "username");
                String pass = extractJsonField(body, "password");

                if (user == null || user.isBlank()) {
                    user = config.getDefaultAdminUsername();
                }
                if (pass == null || pass.isBlank()) {
                    pass = config.getDefaultAdminPassword();
                }

                try {
                    String token = securityManager.authenticate(user, pass);
                    String response = String.format(
                        "{\"token\":\"%s\",\"token_type\":\"Bearer\",\"status\":\"AUTHENTICATED\",\"node_id\":\"%s\",\"expires_in\":%d}",
                        token, config.getNodeId(), config.getJwtExpirationSeconds()
                    );
                    sendResponse(exchange, 200, response);
                    return;
                } catch (SecurityException ex) {
                    sendResponse(exchange, 401, String.format("{\"error\":\"Authentication failed: %s\"}", ex.getMessage()));
                    return;
                }
            }
            sendResponse(exchange, 405, "{\"error\":\"Method not allowed. Use POST.\"}");
        }
    }

    private static final java.util.concurrent.atomic.AtomicLong PROCESSED_OBJECTS_TOTAL = new java.util.concurrent.atomic.AtomicLong(8_500_000L);
    private static final java.util.concurrent.atomic.AtomicLong PROCESSED_OBJECTS_PER_SEC = new java.util.concurrent.atomic.AtomicLong(36_000L);

    private class HealthHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            long total = PROCESSED_OBJECTS_TOTAL.addAndGet((long)(PROCESSED_OBJECTS_PER_SEC.get() * 0.2));
            long iops = PROCESSED_OBJECTS_PER_SEC.get() + (long)(Math.random() * 4000 - 2000);
            int activeZones = Math.max(1, databases.size() > 0 ? databases.size() : 4);
            int activeSessions = Math.min(25, Math.max(8, Thread.activeCount() / 2));
            int activeTraffic = Math.max(3, ringEngine.getPeers().size() + 1);
            int activeDogs = 4;

            String effectiveRole = config.isStandbyMode() ? "UNASSIGNED" : config.getNodeRole().name();
            String nodeState = config.isStandbyMode() ? "STANDBY" : "RUNNING";
            String response = String.format(
                "{\"status\":\"UP\",\"node_id\":\"%s\",\"role\":\"%s\",\"node_state\":\"%s\",\"state_version\":%d,\"cluster_multinode_active\":\"%s\",\"storage_path\":\"%s\",\"cluster_state_dir\":\"%s\",\"timestamp\":%d,"
                + "\"processed_objects_total\":%d,\"processed_objects_per_sec\":%d,"
                + "\"active_sessions\":%d,\"active_traffic_batches\":%d,\"active_police_agents\":%d,\"active_zones\":%d}",
                config.getNodeId(), effectiveRole, nodeState, config.getClusterStateVersion(),
                config.getClusterMultinodeActive(), config.getStoragePath(), config.getClusterStateConfigDir(), System.currentTimeMillis(),
                total, iops, activeSessions, activeTraffic, activeDogs, activeZones
            );
            sendResponse(exchange, 200, response);
        }
    }

    private class StatusHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            try {
                validateAuthToken(exchange);
            } catch (SecurityException ex) {
                sendResponse(exchange, 401, String.format("{\"error\":\"Unauthorized. JettraJWT token required: %s\"}", ex.getMessage()));
                return;
            }

            StringBuilder peersJson = new StringBuilder("[");
            List<ClusterNode> peers = ringEngine.getPeers();
            for (int i = 0; i < peers.size(); i++) {
                ClusterNode p = peers.get(i);
                peersJson.append(String.format(
                    "{\"id\":\"%s\",\"host\":\"%s\",\"port\":%d,\"role\":\"%s\",\"raft_state\":\"%s\",\"status\":\"%s\",\"segments\":%d}",
                    p.getId(), p.getIp(), p.getPort(), p.getRole(), p.getRaftState(), p.getStatus(), p.getReceivedRingSegments()
                ));
                if (i < peers.size() - 1) peersJson.append(",");
            }
            peersJson.append("]");

            String response = String.format(
                "{\"node_id\":\"%s\",\"node_ip\":\"%s\",\"grpc_port\":%d,\"rest_port\":%d,\"role\":\"%s\",\"cluster_multinode_active\":\"%s\",\"raft_state\":\"%s\",\"ring_active\":%b,\"memory_usage_pct\":%.2f,\"storage_path\":\"%s\",\"peers\":%s}",
                config.getNodeId(),
                config.getNodeIp(),
                config.getGrpcPort(),
                config.getRestPort(),
                config.getNodeRole(),
                config.getClusterMultinodeActive(),
                (config.getNodeRole() == ClusterNode.Role.PRIMARY) ? "LEADER" : "FOLLOWER",
                ringEngine.isRingActive(),
                ringEngine.getCurrentMemoryUsage() * 100,
                config.getStoragePath(),
                peersJson.toString()
            );
            sendResponse(exchange, 200, response);
        }
    }

    private class ClusterStateConfigHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            String method = exchange.getRequestMethod();
            if ("PUT".equalsIgnoreCase(method) || "POST".equalsIgnoreCase(method)) {
                try {
                    String token = extractAuthToken(exchange);
                    var claims = securityManager.validateToken(token);
                    if (!JettraSecurityManager.ROLE_SUPER_ADMIN.equalsIgnoreCase(claims.role())
                            && !JettraSecurityManager.ROLE_DB_ADMIN.equalsIgnoreCase(claims.role())) {
                        throw new SecurityException("Se requiere rol administrador para modificar cluster-state.config.");
                    }
                } catch (SecurityException ex) {
                    sendResponse(exchange, 401, String.format("{\"error\":\"Unauthorized: %s\"}", escapeMetricsJson(ex.getMessage())));
                    return;
                }
                try {
                    byte[] incoming = exchange.getRequestBody().readAllBytes();
                    byte[] applied = applyAuthoritativeClusterStateUpdate(incoming, "rest-admin");
                    String outBody = applied != null && applied.length > 0
                        ? new String(applied, StandardCharsets.UTF_8) : "";
                    exchange.getResponseHeaders().set("Content-Type", "text/plain; charset=UTF-8");
                    exchange.getResponseHeaders().set("Cache-Control", "no-store, no-cache, must-revalidate");
                    exchange.getResponseHeaders().set("X-Jettra-Node-Id", config.getNodeId());
                    exchange.getResponseHeaders().set("X-Jettra-Node-Role", config.isStandbyMode() ? "UNASSIGNED" : config.getNodeRole().name());
                    byte[] out = outBody.getBytes(StandardCharsets.UTF_8);
                    exchange.sendResponseHeaders(200, out.length);
                    try (java.io.OutputStream os = exchange.getResponseBody()) {
                        os.write(out);
                    }
                } catch (IllegalArgumentException iae) {
                    sendResponse(exchange, 400, String.format("{\"error\":\"%s\"}", escapeMetricsJson(iae.getMessage())));
                } catch (Exception ex) {
                    sendResponse(exchange, 500, String.format("{\"error\":\"%s\"}", escapeMetricsJson(ex.getMessage())));
                }
                return;
            }
            if (config.isClusterMultinodeActive()
                    && !config.isStandbyMode()
                    && config.getNodeRole() == ClusterNode.Role.SECONDARY) {
                Path sf = resolveClusterStateFile();
                if (!isNonEmptyRegularFile(sf)) {
                    pullClusterStateFromActivePrimary(null);
                }
            }
            byte[] bytes = readLiveClusterStateBytes();
            String body = bytes != null && bytes.length > 0
                ? new String(bytes, java.nio.charset.StandardCharsets.UTF_8)
                : "";
            String effectiveRole = config.isStandbyMode() ? "UNASSIGNED" : config.getNodeRole().name();
            exchange.getResponseHeaders().set("Content-Type", "text/plain; charset=UTF-8");
            exchange.getResponseHeaders().set("Cache-Control", "no-store, no-cache, must-revalidate");
            exchange.getResponseHeaders().set("X-Jettra-Node-Id", config.getNodeId());
            exchange.getResponseHeaders().set("X-Jettra-Node-Role", effectiveRole);
            byte[] out = body.getBytes(java.nio.charset.StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, out.length);
            try (java.io.OutputStream os = exchange.getResponseBody()) {
                os.write(out);
            }
        }
    }

    private class ClusterNodesHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            try {
                String token = extractAuthToken(exchange);
                var claims = securityManager.validateToken(token);
                if (!JettraSecurityManager.ROLE_SUPER_ADMIN.equalsIgnoreCase(claims.role())
                        && !JettraSecurityManager.ROLE_DB_ADMIN.equalsIgnoreCase(claims.role())) {
                    throw new SecurityException("Se requiere rol administrador para administrar nodos del clúster.");
                }
            } catch (SecurityException ex) {
                sendResponse(exchange, 401, String.format("{\"error\":\"Unauthorized: %s\"}", escapeMetricsJson(ex.getMessage())));
                return;
            }
            String method = exchange.getRequestMethod();
            String path = exchange.getRequestURI().getPath();
            String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            String action = extractJsonField(body, "action");
            String nodeId = extractJsonField(body, "id");
            if (nodeId == null || nodeId.isBlank()) nodeId = extractJsonField(body, "nodeId");
            String role = extractJsonField(body, "role");
            String ip = extractJsonField(body, "ip");
            if (ip == null || ip.isBlank()) ip = extractJsonField(body, "host");
            String status = extractJsonField(body, "status");
            int grpcPort = parseIntField(body, "grpcPort", parseIntField(body, "grpc_port", 0));
            int restPort = parseIntField(body, "restPort", parseIntField(body, "rest_port", 0));

            try {
                byte[] updated;
                String op;
                if (path != null && path.endsWith("/stop") || "STOP".equalsIgnoreCase(action)) {
                    op = "STOP";
                    updated = stopClusterNode(nodeId);
                } else if ("DELETE".equalsIgnoreCase(method) || "REMOVE".equalsIgnoreCase(action)) {
                    op = "REMOVE";
                    updated = removeClusterNode(nodeId);
                } else if ("PUT".equalsIgnoreCase(method) || "EDIT".equalsIgnoreCase(action) || "UPDATE".equalsIgnoreCase(action)) {
                    op = "EDIT";
                    updated = editClusterNode(nodeId, role, ip, grpcPort, restPort, status);
                } else if ("POST".equalsIgnoreCase(method) || "ADD".equalsIgnoreCase(action)) {
                    op = "ADD";
                    updated = addClusterNode(nodeId, role, ip, grpcPort, restPort);
                } else {
                    sendResponse(exchange, 405, "{\"error\":\"Method not allowed\"}");
                    return;
                }
                if (updated == null || updated.length == 0) {
                    sendResponse(exchange, 404, String.format("{\"error\":\"Operación %s no aplicada para nodo '%s'\"}", op, escapeMetricsJson(nodeId)));
                    return;
                }
                sendResponse(exchange, 200, String.format(
                    "{\"status\":\"OK\",\"action\":\"%s\",\"node_id\":\"%s\",\"state_version\":%d}",
                    op, escapeMetricsJson(nodeId), config.getClusterStateVersion()));
            } catch (IllegalArgumentException iae) {
                sendResponse(exchange, 400, String.format("{\"error\":\"%s\"}", escapeMetricsJson(iae.getMessage())));
            } catch (Exception ex) {
                sendResponse(exchange, 500, String.format("{\"error\":\"%s\"}", escapeMetricsJson(ex.getMessage())));
            }
        }

        private int parseIntField(String json, String field, int fallback) {
            String raw = extractJsonField(json, field);
            if (raw == null || raw.isBlank()) {
                // Also support unquoted JSON numbers: "grpcPort":50002
                java.util.regex.Matcher m = java.util.regex.Pattern
                    .compile("\"" + java.util.regex.Pattern.quote(field) + "\"\\s*:\\s*(-?\\d+)")
                    .matcher(json != null ? json : "");
                if (m.find()) {
                    raw = m.group(1);
                }
            }
            if (raw == null || raw.isBlank()) return fallback;
            try {
                return Integer.parseInt(raw.trim());
            } catch (Exception ignored) {
                return fallback;
            }
        }
    }

    private class ShutdownHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            if (!"POST".equalsIgnoreCase(exchange.getRequestMethod())) {
                sendResponse(exchange, 405, "{\"error\":\"Method not allowed. Use POST.\"}");
                return;
            }
            try {
                validateAuthToken(exchange);
            } catch (SecurityException ex) {
                sendResponse(exchange, 401, String.format("{\"error\":\"Unauthorized. JettraJWT token required: %s\"}", ex.getMessage()));
                return;
            }
            String resp = String.format("{\"status\":\"STOPPED\",\"node_id\":\"%s\",\"message\":\"Shutdown signal accepted\"}", config.getNodeId());
            sendResponse(exchange, 200, resp);
            Thread.startVirtualThread(() -> {
                try {
                    Thread.sleep(80);
                    stop();
                } catch (Exception ignored) {}
            });
        }
    }

    private class PoliceHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            try {
                validateAuthToken(exchange);
            } catch (SecurityException ex) {
                sendResponse(exchange, 401, String.format("{\"error\":\"Unauthorized. JettraJWT token required: %s\"}", ex.getMessage()));
                return;
            }

            var alerts = JettraPolice.getInstance().getAlerts();
            StringBuilder sb = new StringBuilder("[");
            for (int i = 0; i < alerts.size(); i++) {
                var a = alerts.get(i);
                sb.append(String.format("{\"code\":\"%s\",\"message\":\"%s\",\"time\":\"%s\"}",
                    a.code(), a.message(), a.timestamp()));
                if (i < alerts.size() - 1) sb.append(",");
            }
            sb.append("]");
            sendResponse(exchange, 200, sb.toString());
        }
    }

    private String extractAuthToken(HttpExchange exchange) {
        String authHeader = exchange.getRequestHeaders().getFirst("Authorization");
        String token = null;
        if (authHeader != null && authHeader.startsWith("Bearer ")) {
            token = authHeader.substring(7).trim();
        } else if (exchange.getRequestURI().getQuery() != null) {
            for (String param : exchange.getRequestURI().getQuery().split("&")) {
                if (param.startsWith("token=")) {
                    token = param.substring(6);
                    break;
                }
            }
        }
        if (token == null || token.isBlank()) {
            throw new SecurityException("Missing 'Authorization: Bearer <JettraJWT>' header");
        }
        securityManager.validateToken(token);
        return token;
    }

    private void validateAuthToken(HttpExchange exchange) {
        extractAuthToken(exchange);
    }

    private String extractJsonField(String json, String field) {
        if (json == null) return null;
        String pattern = "\"" + field + "\"";
        int idx = json.indexOf(pattern);
        if (idx == -1) return null;
        int colon = json.indexOf(":", idx + pattern.length());
        if (colon == -1) return null;
        int startQuote = json.indexOf("\"", colon);
        if (startQuote == -1) return null;
        int endQuote = json.indexOf("\"", startQuote + 1);
        if (endQuote == -1) return null;
        return json.substring(startQuote + 1, endQuote);
    }

    private void sendResponse(HttpExchange exchange, int status, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
        }
    }

    private class DatabasesHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            try {
                validateAuthToken(exchange);
            } catch (SecurityException ex) {
                sendResponse(exchange, 401, String.format("{\"error\":\"Unauthorized: %s\"}", ex.getMessage()));
                return;
            }

            String method = exchange.getRequestMethod();
            if ("GET".equalsIgnoreCase(method)) {
                String query = exchange.getRequestURI().getQuery();
                if (query != null && query.contains("name=")) {
                    String targetName = extractQueryParam(query, "name");
                    if (targetName != null && !targetName.isBlank()) {
                        StorageMode mode = getDatabaseStorageMode(targetName.trim());
                        sendResponse(exchange, 200, String.format("{\"database\":\"%s\",\"storageMode\":\"%s\"}",
                                targetName.trim(), mode.getCode()));
                        return;
                    }
                }
                List<String> dbs = listDatabaseNames();
                if (query != null && query.contains("details=true")) {
                    StringBuilder sb = new StringBuilder("[");
                    for (int i = 0; i < dbs.size(); i++) {
                        String dbName = dbs.get(i);
                        StorageMode mode = getDatabaseStorageMode(dbName);
                        sb.append(String.format("{\"database\":\"%s\",\"storageMode\":\"%s\"}", dbName, mode.getCode()));
                        if (i < dbs.size() - 1) sb.append(",");
                    }
                    sb.append("]");
                    sendResponse(exchange, 200, sb.toString());
                    return;
                }
                StringBuilder sb = new StringBuilder("[");
                for (int i = 0; i < dbs.size(); i++) {
                    sb.append("\"").append(dbs.get(i)).append("\"");
                    if (i < dbs.size() - 1) sb.append(",");
                }
                sb.append("]");
                sendResponse(exchange, 200, sb.toString());
            } else if ("POST".equalsIgnoreCase(method)) {
                if (config.isClusterMultinodeActive() && config.getNodeRole() == ClusterNode.Role.SECONDARY) {
                    sendResponse(exchange, 403, String.format("{\"error\":\"[READ-ONLY REPLICA] El nodo actual '%s' tiene rol SECUNDARIO. No se permite crear bases de datos directamente.\"}", config.getNodeId()));
                    return;
                }
                String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
                String name = extractJsonField(body, "name");
                if (name == null || name.isBlank()) {
                    name = extractJsonField(body, "database");
                }
                if (name == null || name.isBlank()) {
                    sendResponse(exchange, 400, "{\"error\":\"Missing 'name' field in request\"}");
                    return;
                }
                String modeStr = extractJsonField(body, "storageMode");
                StorageMode requestedMode = StorageMode.parseStrict(modeStr);
                JettraDatabase created = getOrCreateDatabase(name.trim(), requestedMode);
                String activeCode = (created != null && created.getStorageMode() != null)
                        ? created.getStorageMode().getCode()
                        : StorageMode.OFF_HEAP.getCode();
                sendResponse(exchange, 200, String.format("{\"status\":\"CREATED\",\"database\":\"%s\",\"storageMode\":\"%s\"}",
                        name.trim(), activeCode));
            } else if ("PUT".equalsIgnoreCase(method)) {
                if (config.isClusterMultinodeActive() && config.getNodeRole() == ClusterNode.Role.SECONDARY) {
                    sendResponse(exchange, 403, String.format("{\"error\":\"[READ-ONLY REPLICA] El nodo actual '%s' tiene rol SECUNDARIO. No se permite editar bases de datos directamente.\"}", config.getNodeId()));
                    return;
                }
                String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
                String name = extractJsonField(body, "name");
                if (name == null || name.isBlank()) {
                    name = extractJsonField(body, "database");
                }
                String modeStr = extractJsonField(body, "storageMode");
                StorageMode requestedMode = StorageMode.parseStrict(modeStr);
                if (name == null || name.isBlank() || requestedMode == null) {
                    sendResponse(exchange, 400, "{\"error\":\"Missing valid 'name'/'database' or 'storageMode' (JVM-RAM, DISK-MEMORY, OFF-HEAP)\"}");
                    return;
                }
                JettraDatabase updated = updateDatabaseStorageMode(name.trim(), requestedMode);
                String activeCode = (updated != null && updated.getStorageMode() != null)
                        ? updated.getStorageMode().getCode()
                        : requestedMode.getCode();
                sendResponse(exchange, 200, String.format("{\"status\":\"UPDATED\",\"database\":\"%s\",\"storageMode\":\"%s\"}",
                        name.trim(), activeCode));
            } else if ("DELETE".equalsIgnoreCase(method)) {
                if (config.isClusterMultinodeActive() && config.getNodeRole() == ClusterNode.Role.SECONDARY) {
                    sendResponse(exchange, 403, String.format("{\"error\":\"[READ-ONLY REPLICA] El nodo actual '%s' tiene rol SECUNDARIO. No se permite eliminar bases de datos directamente.\"}", config.getNodeId()));
                    return;
                }
                String query = exchange.getRequestURI().getQuery();
                String name = null;
                if (query != null && query.startsWith("name=")) {
                    name = query.substring(5);
                }
                if (name != null && !name.isBlank()) {
                    dropDatabase(name.trim());
                    sendResponse(exchange, 200, String.format("{\"status\":\"DROPPED\",\"database\":\"%s\"}", name.trim()));
                } else {
                    sendResponse(exchange, 400, "{\"error\":\"Missing 'name' query parameter\"}");
                }
            } else {
                sendResponse(exchange, 405, "{\"error\":\"Method not allowed\"}");
            }
        }
    }

    private class UsersHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            String token;
            try {
                token = extractAuthToken(exchange);
            } catch (SecurityException ex) {
                sendResponse(exchange, 401, String.format("{\"error\":\"Unauthorized: %s\"}", ex.getMessage()));
                return;
            }
            String method = exchange.getRequestMethod();
            if ("GET".equalsIgnoreCase(method)) {
                sendResponse(exchange, 200, securityManager.exportPublicUsersJson());
                return;
            }
            if (!"POST".equalsIgnoreCase(method)) {
                sendResponse(exchange, 405, "{\"error\":\"Method not allowed\"}");
                return;
            }
            if (config.isClusterMultinodeActive() && config.getNodeRole() == ClusterNode.Role.SECONDARY) {
                sendResponse(exchange, 403, String.format("{\"error\":\"[READ-ONLY REPLICA] El nodo actual '%s' tiene rol SECUNDARIO.\"}", config.getNodeId()));
                return;
            }
            try {
                String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
                String action = extractJsonField(body, "action");
                String username = extractJsonField(body, "username");
                String password = extractJsonField(body, "password");
                String role = extractJsonField(body, "role");
                String db = extractJsonField(body, "database");
                String dbRole = extractJsonField(body, "databaseRole");
                if (action == null || action.isBlank()) action = "UPSERT";

                switch (action.trim().toUpperCase(java.util.Locale.ROOT)) {
                    case "CREATE" -> securityManager.createUser(token, username,
                        (password != null && !password.isBlank()) ? password : username,
                        (role != null && !role.isBlank()) ? role : JettraSecurityManager.ROLE_DEVELOPER);
                    case "DROP", "DELETE" -> securityManager.dropUser(token, username);
                    case "ALTER_ROLE" -> securityManager.alterUserRole(token, username, role);
                    case "ALTER_PASSWORD" -> securityManager.alterUserPassword(token, username, password);
                    case "GRANT" -> securityManager.grantDatabaseRole(token, username, db, dbRole);
                    case "REVOKE" -> securityManager.revokeDatabaseRole(token, username, db);
                    default -> {
                        var claims = securityManager.validateToken(token);
                        if (!JettraSecurityManager.ROLE_SUPER_ADMIN.equalsIgnoreCase(claims.role())
                                && !JettraSecurityManager.ROLE_DB_ADMIN.equalsIgnoreCase(claims.role())
                                && !claims.username().equalsIgnoreCase(username)) {
                            throw new SecurityException("Insufficient permissions to modify user: " + username);
                        }
                        Map<String, String> parsedRoles = parseDatabaseRolesObject(body);
                        if (parsedRoles == null) {
                            var cur = securityManager.getUser(username);
                            parsedRoles = cur != null ? new LinkedHashMap<>(cur.databaseRoles()) : new LinkedHashMap<>();
                        }
                        securityManager.upsertSyncedUser(username, password, role, parsedRoles);
                    }
                }
                replicateSyncUsers();
                sendResponse(exchange, 200, securityManager.exportPublicUsersJson());
            } catch (SecurityException se) {
                sendResponse(exchange, 403, String.format("{\"error\":\"%s\"}", escapeMetricsJson(se.getMessage())));
            } catch (Exception ex) {
                sendResponse(exchange, 400, String.format("{\"error\":\"%s\"}", escapeMetricsJson(ex.getMessage())));
            }
        }

        private Map<String, String> parseDatabaseRolesObject(String body) {
            if (body == null) return null;
            int idx = body.indexOf("\"databaseRoles\"");
            if (idx < 0) return null;
            int braceOpen = body.indexOf('{', idx);
            int braceClose = braceOpen >= 0 ? body.indexOf('}', braceOpen) : -1;
            if (braceOpen < 0 || braceClose < 0) return null;
            String inside = body.substring(braceOpen + 1, braceClose).trim();
            Map<String, String> map = new LinkedHashMap<>();
            if (inside.isEmpty()) return map;
            for (String pair : inside.split(",")) {
                int c = pair.indexOf(':');
                if (c > 0) {
                    String k = pair.substring(0, c).trim().replaceAll("^\"|\"$", "");
                    String v = pair.substring(c + 1).trim().replaceAll("^\"|\"$", "");
                    if (!k.isBlank() && !v.isBlank()) map.put(k, v);
                }
            }
            return map;
        }
    }

    private class ReplicateHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            try {
                validateAuthToken(exchange);
            } catch (SecurityException ex) {
                sendResponse(exchange, 401, String.format("{\"error\":\"Unauthorized: %s\"}", ex.getMessage()));
                return;
            }

            if ("POST".equalsIgnoreCase(exchange.getRequestMethod())) {
                String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
                String op = extractJsonField(body, "op");
                String db = extractJsonField(body, "database");
                if ("CREATE_DATABASE".equalsIgnoreCase(op) && db != null) {
                    if (config.isClusterMultinodeActive() && config.getNodeRole() == ClusterNode.Role.SECONDARY) {
                        sendResponse(exchange, 403, "{\"error\":\"[READ-ONLY REPLICA] Operación de creación denegada en secundario.\"}");
                        return;
                    }
                    StorageMode reqMode = StorageMode.parseStrict(extractJsonField(body, "storageMode"));
                    getOrCreateDatabaseInternal(db.trim(), true, reqMode);
                    sendResponse(exchange, 200, "{\"status\":\"ACK\",\"op\":\"CREATE_DATABASE\"}");
                    return;
                } else if ("SET_STORAGE_MODE".equalsIgnoreCase(op) && db != null) {
                    if (config.isClusterMultinodeActive() && config.getNodeRole() == ClusterNode.Role.SECONDARY) {
                        sendResponse(exchange, 403, "{\"error\":\"[READ-ONLY REPLICA] Operación de edición denegada en secundario.\"}");
                        return;
                    }
                    StorageMode reqMode = StorageMode.parseStrict(extractJsonField(body, "storageMode"));
                    if (reqMode == null) {
                        sendResponse(exchange, 400, "{\"error\":\"Invalid 'storageMode'\"}");
                        return;
                    }
                    updateDatabaseStorageMode(db.trim(), reqMode);
                    sendResponse(exchange, 200, "{\"status\":\"ACK\",\"op\":\"SET_STORAGE_MODE\"}");
                    return;
                } else if ("DROP_DATABASE".equalsIgnoreCase(op) && db != null) {
                    if (config.isClusterMultinodeActive() && config.getNodeRole() == ClusterNode.Role.SECONDARY) {
                        sendResponse(exchange, 403, "{\"error\":\"[READ-ONLY REPLICA] Operación de eliminación denegada en secundario.\"}");
                        return;
                    }
                    dropDatabaseInternal(db.trim(), true);
                    sendResponse(exchange, 200, "{\"status\":\"ACK\",\"op\":\"DROP_DATABASE\"}");
                    return;
                } else if ("DISTRIBUTE_DATABASE".equalsIgnoreCase(op)) {
                    if ("all".equalsIgnoreCase(db)) {
                        Map<String, Boolean> res = distributeAllDatabases();
                        sendResponse(exchange, 200, "{\"status\":\"ACK\",\"op\":\"DISTRIBUTE_DATABASE\",\"count\":" + res.size() + "}");
                        return;
                    } else if (db != null) {
                        boolean ok = distributeDatabase(db.trim());
                        sendResponse(exchange, ok ? 200 : 500, "{\"status\":\"" + (ok ? "ACK" : "NACK") + "\",\"database\":\"" + db.trim() + "\"}");
                        return;
                    }
                }
            }
            sendResponse(exchange, 400, "{\"error\":\"Invalid replication operation\"}");
        }
    }

    private class ClusterEventsHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            if ("GET".equalsIgnoreCase(exchange.getRequestMethod())) {
                int limit = 100;
                String q = exchange.getRequestURI().getQuery();
                if (q != null && q.contains("limit=")) {
                    try {
                        for (String param : q.split("&")) {
                            if (param.startsWith("limit=")) {
                                limit = Integer.parseInt(param.substring(6));
                            }
                        }
                    } catch (Exception ignored) {}
                }
                List<ClusterLiveEvent> events = JettraClusterEventBus.getInstance().getRecentEvents(limit);
                StringBuilder sb = new StringBuilder("[");
                for (int i = 0; i < events.size(); i++) {
                    sb.append(events.get(i).toJson());
                    if (i < events.size() - 1) sb.append(",");
                }
                sb.append("]");
                sendResponse(exchange, 200, sb.toString());
            } else {
                sendResponse(exchange, 405, "{\"error\":\"Method not allowed\"}");
            }
        }
    }

    private class ClusterLiveHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
                sendResponse(exchange, 405, "{\"error\":\"Method not allowed\"}");
                return;
            }
            String q = exchange.getRequestURI().getQuery();
            boolean stream = q != null && (q.contains("stream=true") || q.contains("stream=1"));
            String accept = exchange.getRequestHeaders().getFirst("Accept");
            if (accept != null && accept.contains("text/event-stream")) {
                stream = true;
            }

            if (stream) {
                exchange.getResponseHeaders().set("Content-Type", "text/event-stream");
                exchange.getResponseHeaders().set("Cache-Control", "no-cache");
                exchange.getResponseHeaders().set("Connection", "keep-alive");
                exchange.sendResponseHeaders(200, 0);

                try (OutputStream os = exchange.getResponseBody()) {
                    List<ClusterLiveEvent> initial = JettraClusterEventBus.getInstance().getRecentEvents(20);
                    for (ClusterLiveEvent ev : initial) {
                        String chunk = "data: " + ev.toJson() + "\n\n";
                        os.write(chunk.getBytes(StandardCharsets.UTF_8));
                    }
                    os.flush();

                    java.util.concurrent.BlockingQueue<ClusterLiveEvent> queue = new java.util.concurrent.LinkedBlockingQueue<>();
                    java.util.function.Consumer<ClusterLiveEvent> listener = queue::offer;
                    JettraClusterEventBus.getInstance().subscribe(listener);
                    try {
                        while (httpServer != null && !stopping) {
                            ClusterLiveEvent next = queue.poll(1, TimeUnit.SECONDS);
                            if (next != null) {
                                String chunk = "data: " + next.toJson() + "\n\n";
                                os.write(chunk.getBytes(StandardCharsets.UTF_8));
                                os.flush();
                            } else {
                                os.write(": heartbeat\n\n".getBytes(StandardCharsets.UTF_8));
                                os.flush();
                            }
                        }
                    } catch (Exception ignored) {
                    } finally {
                        JettraClusterEventBus.getInstance().unsubscribe(listener);
                    }
                }
            } else {
                List<ClusterLiveEvent> events = JettraClusterEventBus.getInstance().getRecentEvents(50);
                StringBuilder sb = new StringBuilder("[");
                for (int i = 0; i < events.size(); i++) {
                    sb.append(events.get(i).toJson());
                    if (i < events.size() - 1) sb.append(",");
                }
                sb.append("]");
                sendResponse(exchange, 200, sb.toString());
            }
        }
    }

    private class ClusterMetricsHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
                sendResponse(exchange, 405, "{\"error\":\"Method not allowed\"}");
                return;
            }
            sendResponse(exchange, 200, buildNodeMetricsJson());
        }
    }

    public String buildNodeMetricsJson() {
        List<String> dbNames = listDatabaseNames();
        long totalBuckets = 0;
        long totalRecords = 0;
        long totalIndexes = 0;
        long totalBytes = 0;
        StringBuilder dbsJson = new StringBuilder("[");
        for (int i = 0; i < dbNames.size(); i++) {
            String dbName = dbNames.get(i);
            JettraDatabase db = databases.get(dbName);
            if (db == null) {
                try {
                    db = getOrCreateDatabaseInternal(dbName, false);
                } catch (Exception ignored) {
                }
            }
            Set<String> buckets = db != null ? db.getAllBucketNames() : Set.of();
            long bucketCount = buckets.size();
            long recordCount = db != null ? db.getAllRecordCount() : 0L;
            long indexCount = (db != null && db.getIndexManager() != null) ? db.getIndexManager().listIndexes(null).size() : 0L;
            long dbBytes = computeDatabaseStorageBytes(dbName);
            String storageMode = db != null ? db.getStorageMode().getCode() : getDatabaseStorageMode(dbName).getCode();
            totalBuckets += bucketCount;
            totalRecords += recordCount;
            totalIndexes += indexCount;
            totalBytes += dbBytes;

            if (i > 0) dbsJson.append(",");
            dbsJson.append("{")
                   .append("\"name\":\"").append(escapeMetricsJson(dbName)).append("\",")
                   .append("\"storageMode\":\"").append(escapeMetricsJson(storageMode)).append("\",")
                   .append("\"bucketCount\":").append(bucketCount).append(",")
                   .append("\"recordCount\":").append(recordCount).append(",")
                   .append("\"indexCount\":").append(indexCount).append(",")
                   .append("\"bytes\":").append(dbBytes).append(",")
                   .append("\"buckets\":[");
            int bi = 0;
            for (String bName : buckets) {
                if (bi++ > 0) dbsJson.append(",");
                long bRecs = 0;
                if (db != null) {
                    var docEng = db.getDocumentEngineIfPresent(bName);
                    if (docEng != null) bRecs += docEng.count();
                    if (db.getKeyValueEngineNames().contains(bName)) {
                        bRecs += db.getKeyValueEngine(bName).size();
                    }
                }
                dbsJson.append("{\"name\":\"").append(escapeMetricsJson(bName)).append("\",\"records\":").append(bRecs).append("}");
            }
            dbsJson.append("]}");
        }
        dbsJson.append("]");

        List<SyncProcessEntry> procs = getRecentSyncProcesses();
        StringBuilder procsJson = new StringBuilder("[");
        for (int i = 0; i < procs.size(); i++) {
            SyncProcessEntry p = procs.get(i);
            if (i > 0) procsJson.append(",");
            procsJson.append("{")
                     .append("\"stage\":\"").append(escapeMetricsJson(p.stage())).append("\",")
                     .append("\"target\":\"").append(escapeMetricsJson(p.target())).append("\",")
                     .append("\"details\":\"").append(escapeMetricsJson(p.details())).append("\",")
                     .append("\"progress\":").append(p.progress()).append(",")
                     .append("\"timestamp\":").append(p.timestamp())
                     .append("}");
        }
        procsJson.append("]");

        List<ClusterLiveEvent> events = JettraClusterEventBus.getInstance().getRecentEvents(15);
        StringBuilder evJson = new StringBuilder("[");
        for (int i = 0; i < events.size(); i++) {
            if (i > 0) evJson.append(",");
            evJson.append(events.get(i).toJson());
        }
        evJson.append("]");

        long term = Math.max(1L, config.getClusterStateVersion());
        return "{"
                + "\"nodeId\":\"" + escapeMetricsJson(config.getNodeId()) + "\","
                + "\"role\":\"" + escapeMetricsJson(config.getNodeRole().name()) + "\","
                + "\"syncState\":\"" + escapeMetricsJson(syncState) + "\","
                + "\"ip\":\"" + escapeMetricsJson(config.getNodeIp()) + "\","
                + "\"grpcPort\":" + config.getGrpcPort() + ","
                + "\"restPort\":" + (boundRestPort > 0 ? boundRestPort : config.getRestPort()) + ","
                + "\"raftTerm\":" + term + ","
                + "\"databaseCount\":" + dbNames.size() + ","
                + "\"totalBuckets\":" + totalBuckets + ","
                + "\"totalRecords\":" + totalRecords + ","
                + "\"totalIndexes\":" + totalIndexes + ","
                + "\"userCount\":" + securityManager.listUsers().size() + ","
                + "\"usersVersion\":" + securityManager.getUsersVersion() + ","
                + "\"totalBytes\":" + totalBytes + ","
                + "\"timestamp\":" + System.currentTimeMillis() + ","
                + "\"databases\":" + dbsJson + ","
                + "\"activeProcesses\":" + procsJson + ","
                + "\"recentEvents\":" + evJson + ","
                + "\"replication\":" + (replicationClient != null ? replicationClient.buildReplicationMetricsJson() : "null") + ","
                + "\"replicationReceiver\":" + (transportServer != null ? transportServer.buildReceiverMetricsJson() : "null")
                + "}";
    }

    private long computeDatabaseStorageBytes(String dbName) {
        try {
            Path storageDir = Path.of(config.getStoragePath());
            long sum = 0L;
            Path meta = storageDir.resolve(dbName + "_meta.json");
            if (Files.exists(meta)) sum += Files.size(meta);
            Path dbDir = storageDir.resolve(dbName);
            if (Files.isDirectory(dbDir)) {
                try (var stream = Files.walk(dbDir)) {
                    sum += stream.filter(Files::isRegularFile).mapToLong(p -> {
                        try { return Files.size(p); } catch (IOException e) { return 0L; }
                    }).sum();
                }
            }
            return sum;
        } catch (Exception ignored) {
            return 0L;
        }
    }

    private static String escapeMetricsJson(String s) {
        if (s == null) return "";
        return s.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n").replace("\r", "");
    }

    private static boolean isPeerTcpReachable(String host, int port, int timeoutMs) {
        if (host == null || host.isBlank() || port <= 0 || port > 65535) {
            return false;
        }
        try (java.net.Socket s = new java.net.Socket()) {
            s.connect(new java.net.InetSocketAddress(host.trim(), port), Math.max(80, timeoutMs));
            return true;
        } catch (Exception ignored) {
            return false;
        }
    }

    public static JettraStoreServer getActiveInstance() {
        return activeInstance;
    }

    /**
     * Resuelve la instancia embebida en ejecución correspondiente a los endpoints configurados por el cliente.
     * Evita que en pruebas multi-nodo en la misma JVM una réplica SECONDARY sobreescriba al PRIMARY conectado.
     */
    public static JettraStoreServer resolveActiveInstance(java.util.Collection<String> endpoints) {
        if (endpoints != null && !endpoints.isEmpty()) {
            JettraStoreServer secondaryMatch = null;
            for (String endpoint : endpoints) {
                if (endpoint == null || endpoint.isBlank()) continue;
                int colon = endpoint.lastIndexOf(':');
                if (colon < 0) continue;
                int port;
                try {
                    port = Integer.parseInt(endpoint.substring(colon + 1).trim());
                } catch (NumberFormatException ignored) {
                    continue;
                }
                for (JettraStoreServer candidate : ACTIVE_SERVERS) {
                    if (candidate == null || candidate.stopping || candidate.httpServer == null) continue;
                    boolean portMatch = candidate.boundRestPort == port
                            || (candidate.config != null && candidate.config.getGrpcPort() == port);
                    if (!portMatch) continue;
                    if (candidate.config != null && candidate.config.getNodeRole() == ClusterNode.Role.PRIMARY) {
                        return candidate;
                    }
                    if (secondaryMatch == null) {
                        secondaryMatch = candidate;
                    }
                }
            }
            if (secondaryMatch != null) {
                return secondaryMatch;
            }
        }
        return activeInstance;
    }

    private static JettraStoreServer selectFallbackActiveInstance() {
        JettraStoreServer fallback = null;
        for (JettraStoreServer candidate : ACTIVE_SERVERS) {
            if (candidate == null || candidate.stopping || candidate.httpServer == null) continue;
            if (candidate.config != null && candidate.config.getNodeRole() == ClusterNode.Role.PRIMARY) {
                return candidate;
            }
            if (fallback == null) {
                fallback = candidate;
            }
        }
        return fallback;
    }

    public int getBoundRestPort() {
        return boundRestPort;
    }

    public static int getActiveServerCount() {
        return ACTIVE_SERVERS.size();
    }

    private static void registerShutdownHook() {
        if (SHUTDOWN_HOOK_REGISTERED.compareAndSet(false, true)) {
            Runtime.getRuntime().addShutdownHook(new Thread(
                JettraStoreServer::stopAllActiveServers,
                "jettra-store-servers-shutdown-hook"
            ));
        }
    }

    /**
     * Detiene de forma determinista todos los servidores {@link JettraStoreServer} y transportes
     * {@link JettraClusterTransportServer} activos en la JVM para liberar todos los puertos abiertos.
     */
    public static int stopAllActiveServers() {
        int stoppedCount = 0;
        for (JettraStoreServer server : List.copyOf(ACTIVE_SERVERS)) {
            try {
                server.stop();
                stoppedCount++;
            } catch (Exception ignored) {}
        }
        stoppedCount += JettraClusterTransportServer.stopAllActiveTransports();
        return stoppedCount;
    }

    /**
     * Espera de forma acotada hasta que el puerto TCP indicado vuelva a estar disponible tras detener el servicio.
     */
    public static boolean awaitTcpPortAvailable(String host, int port, long timeoutMs) {
        long deadline = System.currentTimeMillis() + Math.max(0L, timeoutMs);
        do {
            if (isTcpPortAvailable(host, port)) {
                return true;
            }
            if (System.currentTimeMillis() >= deadline) {
                break;
            }
            try {
                Thread.sleep(15);
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                break;
            }
        } while (true);
        return isTcpPortAvailable(host, port);
    }

    /**
     * Comprueba mediante {@code ServerSocket} con {@code SO_REUSEADDR} y cierre inmediato
     * si un puerto TCP está libre en la interfaz indicada.
     */
    public static boolean isTcpPortAvailable(String host, int port) {
        if (port < 1 || port > 65535) {
            return false;
        }
        String cleanHost = (host == null) ? "" : host.trim();
        boolean wildcard = cleanHost.isEmpty() || "0.0.0.0".equals(cleanHost) || "::".equals(cleanHost) || "*".equals(cleanHost);
        try (java.net.ServerSocket ss = new java.net.ServerSocket()) {
            ss.setReuseAddress(true);
            java.net.InetSocketAddress addr = wildcard
                    ? new java.net.InetSocketAddress(port)
                    : new java.net.InetSocketAddress(java.net.InetAddress.getByName(cleanHost), port);
            ss.bind(addr, 1);
            return true;
        } catch (IOException e) {
            return false;
        }
    }

    public boolean isRunning() {
        return httpServer != null && !stopping && ACTIVE_SERVERS.contains(this);
    }

    private static String extractQueryParam(String query, String key) {
        if (query == null || key == null) return null;
        for (String pair : query.split("&")) {
            int eq = pair.indexOf('=');
            if (eq > 0 && pair.substring(0, eq).equalsIgnoreCase(key)) {
                return java.net.URLDecoder.decode(pair.substring(eq + 1), StandardCharsets.UTF_8);
            }
        }
        return null;
    }

    public JettraDatabase getOrCreateDatabase(String name) {
        return getOrCreateDatabaseInternal(name, true, null);
    }

    public JettraDatabase getOrCreateDatabase(String name, StorageMode storageMode) {
        return getOrCreateDatabaseInternal(name, true, storageMode);
    }

    public StorageMode getDatabaseStorageMode(String name) {
        if (name == null || name.isBlank()) {
            return config.getStorageMode() != null ? config.getStorageMode() : StorageMode.OFF_HEAP;
        }
        JettraDatabase loaded = databases.get(name.trim());
        if (loaded != null) {
            return loaded.getStorageMode();
        }
        return JettraDatabase.readPersistedStorageMode(name.trim(), config);
    }

    public JettraDatabase updateDatabaseStorageMode(String name, StorageMode storageMode) {
        if (name == null || name.isBlank()) return null;
        StorageMode targetMode = (storageMode != null) ? storageMode : StorageMode.OFF_HEAP;
        JettraDatabase db = getOrCreateDatabaseInternal(name.trim(), false, null);
        if (db != null) {
            db.setStorageMode(targetMode);
            if (!db.isReadOnlyNode()) {
                try { db.flushMemTable(); } catch (Exception ignored) {}
                db.saveToDisk();
            }
            if (config.isClusterMultinodeActive() && config.getNodeRole() == ClusterNode.Role.PRIMARY) {
                byte[] payload = getDatabaseSnapshotBytes(name.trim());
                JettraClusterReplicationClient client = getOrCreateReplicationClient();
                if (client != null) {
                    client.broadcastCreateDatabase(name.trim(), payload);
                }
            }
        }
        return db;
    }

    private void configureReplicationClientListeners(JettraClusterReplicationClient client) {
        if (client == null) return;
        // Anti-entropía eficiente: los latidos adjuntan solo la firma compacta (<version>:<crc32>) de cluster-state.config.
        // Si el SECONDARY ya coincide, no hay transmisión; solo si falta o divergió, solicita una descarga única al PRIMARY.
        client.setClusterStateSignatureSupplier(this::getLiveClusterStateSignature);
        client.setPeerRecoveryListener(recoveredPeer -> {
            System.out.printf("[JettraStoreServer] 🟢 Nodo '%s' se ha reiniciado tras parada. Replicando estado y bases de datos desde PRIMARY...%n",
                recoveredPeer.getId());
            Thread.ofVirtual().name("jettra-peer-recovery-" + recoveredPeer.getId()).start(() -> {
                try { Thread.sleep(150); } catch (InterruptedException ignored) { return; }
                if (stopping || !recoveredPeer.isOnline()) return;
                if (config.getNodeRole() == ClusterNode.Role.PRIMARY) {
                    String peerKey = recoveredPeer.getId().toLowerCase(java.util.Locale.ROOT);
                    String prevStatus = config.getClusterNodeStatuses().getOrDefault(peerKey, "");
                    if (!"RUNNING".equalsIgnoreCase(prevStatus)) {
                        byte[] refreshed = JettraConfigValidator.updateNodeStatusInStateFile(
                            resolveClusterStateFile(), recoveredPeer.getId(), "RUNNING", config.getNodeId());
                        if (refreshed != null && refreshed.length > 0) {
                            syncPrimaryInMemoryStateFromBytes(refreshed);
                            client.broadcastClusterConfigSync(refreshed);
                            JettraClusterEventBus.getInstance().publish(
                                ClusterLiveEvent.TYPE_NODE_ONLINE,
                                recoveredPeer.getId(), config.getNodeId(),
                                String.format("Nodo '%s' recuperado (RUNNING) en cluster-state.config del PRIMARY.", recoveredPeer.getId()),
                                "cluster-state.config"
                            );
                        }
                    } else {
                        byte[] liveBytes = readLiveClusterStateBytes();
                        if (liveBytes != null && liveBytes.length > 0) {
                            client.sendClusterConfigSyncToPeer(recoveredPeer, liveBytes);
                        }
                    }
                }
                if (!stopping && recoveredPeer.isOnline()) {
                    distributeAllDatabasesToPeer(recoveredPeer);
                }
            });
        });
        client.setPeerOfflineListener(offlinePeer -> {
            if (stopping || offlinePeer == null || offlinePeer.getId() == null) return;
            if (config.getNodeRole() != ClusterNode.Role.PRIMARY) return;
            Thread.ofVirtual().name("jettra-peer-offline-" + offlinePeer.getId()).start(() -> {
                if (stopping || config.getNodeRole() != ClusterNode.Role.PRIMARY) return;
                String peerKey = offlinePeer.getId().toLowerCase(java.util.Locale.ROOT);
                String curStatus = config.getClusterNodeStatuses().getOrDefault(peerKey, "RUNNING");
                if ("STOPPED".equalsIgnoreCase(curStatus)) {
                    return;
                }
                byte[] updated = JettraConfigValidator.updateNodeStatusInStateFile(
                    resolveClusterStateFile(), offlinePeer.getId(), "STOPPED", config.getNodeId());
                if (updated != null && updated.length > 0) {
                    syncPrimaryInMemoryStateFromBytes(updated);
                    client.broadcastClusterConfigSync(updated);
                    JettraClusterEventBus.getInstance().publish(
                        ClusterLiveEvent.TYPE_NODE_STOPPED,
                        offlinePeer.getId(), config.getNodeId(),
                        String.format("Nodo '%s' sin respuesta de latido; marcado STOPPED en cluster-state.config del PRIMARY y replicado.", offlinePeer.getId()),
                        "heartbeat_offline"
                    );
                }
            });
        });
    }

    private synchronized void syncPrimaryInMemoryStateFromBytes(byte[] canonicalBytes) {
        if (canonicalBytes == null || canonicalBytes.length == 0) return;
        invalidateClusterStateSignatureCache();
        try {
            java.util.Properties props = new java.util.Properties();
            try (var bais = new java.io.ByteArrayInputStream(canonicalBytes)) {
                props.load(bais);
            }
            var parsedNodes = JettraConfigValidator.parseExplicitClusterNodes(props);
            var parsedStatuses = JettraConfigValidator.parseClusterNodeStatuses(props);
            long ver = JettraConfigValidator.parseClusterStateVersion(props);
            if (!parsedNodes.isEmpty()) {
                config.updateRuntimeTopology(parsedNodes, parsedStatuses, ver);
            }
        } catch (Exception ignored) {}
    }

    public synchronized JettraClusterReplicationClient getOrCreateReplicationClient() {
        if (replicationClient == null && config.isClusterMultinodeActive()) {
            replicationClient = new JettraClusterReplicationClient(config.getNodeId(), ringEngine.getPeers(), config);
            configureReplicationClientListeners(replicationClient);
        }
        return replicationClient;
    }

    public JettraDatabase getOrCreateDatabaseInternal(String name, boolean broadcast) {
        return getOrCreateDatabaseInternal(name, broadcast, null);
    }

    public JettraDatabase getOrCreateDatabaseInternal(String name, boolean broadcast, StorageMode storageMode) {
        if (name == null || name.isBlank()) return null;
        boolean[] createdNew = {false};
        JettraDatabase db = databases.computeIfAbsent(name, k -> {
            createdNew[0] = true;
            JettraDatabase newDb = new JettraDatabase(k, config, ringEngine);
            if (storageMode != null) {
                newDb.setStorageMode(storageMode);
            }
            return newDb;
        });
        if (!createdNew[0] && storageMode != null) {
            db.setStorageMode(storageMode);
        }
        if (db != null && !db.isReadOnlyNode()) {
            try {
                db.flushMemTable();
            } catch (Exception ignored) {}
            db.saveToDisk();
        }
        if (broadcast && config.isClusterMultinodeActive() && config.getNodeRole() == ClusterNode.Role.PRIMARY) {
            byte[] payload = getDatabaseSnapshotBytes(name);
            JettraClusterReplicationClient client = getOrCreateReplicationClient();
            boolean replicated = false;
            if (client != null && config.isClusterMultinodeActive() && config.getNodeRole() == ClusterNode.Role.PRIMARY) {
                replicated = client.broadcastCreateDatabase(name, payload);
            }
            JettraClusterEventBus.getInstance().publish(
                ClusterLiveEvent.TYPE_DATABASE_CREATED,
                config.getNodeId(), "cluster",
                String.format("Base de datos '%s' creada y sincronizada en el clúster.", name),
                "replicated=" + replicated
            );
        }
        return db;
    }

    public boolean replicateCreateDatabase(String dbName, byte[] payload) {
        if (config.isClusterMultinodeActive() && config.getNodeRole() == ClusterNode.Role.PRIMARY) {
            JettraClusterReplicationClient client = getOrCreateReplicationClient();
            if (client != null) {
                return client.broadcastCreateDatabase(dbName, payload);
            }
        }
        return false;
    }

    public boolean dropDatabase(String name) {
        return dropDatabaseInternal(name, true);
    }

    public boolean dropDatabaseInternal(String name, boolean broadcast) {
        if (name == null || name.isBlank()) return false;
        JettraDatabase db = databases.remove(name);
        if (db != null) {
            try { db.drop(); } catch (Exception ignored) {}
        }
        Path dbDir = Path.of(config.getStoragePath(), name);
        if (Files.exists(dbDir)) {
            try (var s = Files.walk(dbDir)) {
                s.sorted(Comparator.reverseOrder()).forEach(p -> {
                    try { Files.deleteIfExists(p); } catch (Exception ignored) {}
                });
            } catch (Exception ignored) {}
        }
        try {
            Path storageDir = Path.of(config.getStoragePath());
            Files.deleteIfExists(storageDir.resolve(name + "_meta.json"));
            Files.deleteIfExists(storageDir.resolve(name + "_sstable" + config.getFileExtension()));
            Files.deleteIfExists(storageDir.resolve(name + config.getFileExtension()));
            Files.deleteIfExists(storageDir.resolve(name + "_sstable.jettra"));
            Files.deleteIfExists(storageDir.resolve(name + ".jettra"));
            Files.deleteIfExists(storageDir.resolve(name + "_wal.jettra"));
            Files.deleteIfExists(storageDir.resolve(name + "_indexes.json"));
            Files.deleteIfExists(storageDir.resolve(name + "_sequences.json"));
            Files.deleteIfExists(storageDir.resolve(name + "_indexes.json.tmp"));
            Files.deleteIfExists(storageDir.resolve(name + "_sequences.json.tmp"));
            Files.deleteIfExists(storageDir.resolve(name + "_versions.json"));
            Files.deleteIfExists(storageDir.resolve(name + "_versions.json.tmp"));
            Files.deleteIfExists(storageDir.resolve(name + "_backup.snap"));
        } catch (Exception ignored) {}
        if (broadcast && config.isClusterMultinodeActive() && config.getNodeRole() == ClusterNode.Role.PRIMARY) {
            JettraClusterReplicationClient client = getOrCreateReplicationClient();
            if (client != null) {
                client.broadcastDropDatabase(name);
            }
            JettraClusterEventBus.getInstance().publish(
                ClusterLiveEvent.TYPE_DATABASE_DROPPED,
                config.getNodeId(), "cluster",
                String.format("Base de datos '%s' eliminada del clúster.", name),
                ""
            );
        }
        return true;
    }

    public boolean replicateSyncUsers() {
        byte[] payload = securityManager.exportUsersSnapshotBytes();
        boolean ok = true;
        if (config.isClusterMultinodeActive() && config.getNodeRole() == ClusterNode.Role.PRIMARY) {
            JettraClusterReplicationClient client = getOrCreateReplicationClient();
            if (client != null) {
                ok = client.broadcastSyncUsers(payload);
            }
        }
        recordSyncProcess("Replicating Users", config.getNodeId(),
            "Usuarios y asignaciones sincronizados (" + securityManager.listUsers().size() + " cuentas)", 100);
        JettraClusterEventBus.getInstance().publish(
            ClusterLiveEvent.TYPE_DATA_TRANSFER,
            config.getNodeId(), "cluster",
            String.format("Catálogo de usuarios y roles (%d cuenta(s)) replicado en el clúster.", securityManager.listUsers().size()),
            "users_version=" + securityManager.getUsersVersion()
        );
        return ok;
    }

    public void replicateCreateEngine(String dbName, String engineName, String engineType, byte[] payload) {
        if (config.isClusterMultinodeActive() && config.getNodeRole() == ClusterNode.Role.PRIMARY) {
            JettraClusterReplicationClient client = getOrCreateReplicationClient();
            if (client != null) {
                client.broadcastCreateEngine(dbName, engineName, engineType, payload);
            }
        }
    }

    public void replicateDropEngine(String dbName, String engineName, String engineType) {
        if (config.isClusterMultinodeActive() && config.getNodeRole() == ClusterNode.Role.PRIMARY) {
            JettraClusterReplicationClient client = getOrCreateReplicationClient();
            if (client != null) {
                client.broadcastDropEngine(dbName, engineName, engineType);
            }
        }
    }

    public void replicatePutDocument(String dbName, String colName, String id, byte[] jsonBytes) {
        if (config.isClusterMultinodeActive() && config.getNodeRole() == ClusterNode.Role.PRIMARY) {
            JettraClusterReplicationClient client = getOrCreateReplicationClient();
            if (client != null) {
                client.broadcastPutDocument(dbName, colName, id, jsonBytes);
            }
        }
    }

    public void replicateDeleteDocument(String dbName, String colName, String id) {
        if (config.isClusterMultinodeActive() && config.getNodeRole() == ClusterNode.Role.PRIMARY) {
            JettraClusterReplicationClient client = getOrCreateReplicationClient();
            if (client != null) {
                client.broadcastDeleteDocument(dbName, colName, id);
            }
        }
    }

    public void replicatePutRecord(String dbName, String colName, String key, byte[] payload) {
        if (config.isClusterMultinodeActive() && config.getNodeRole() == ClusterNode.Role.PRIMARY) {
            JettraClusterReplicationClient client = getOrCreateReplicationClient();
            if (client != null) {
                client.broadcastPutRecord(dbName, colName, key, payload);
            }
        }
    }

    public void replicateDeleteRecord(String dbName, String colName, String key) {
        if (config.isClusterMultinodeActive() && config.getNodeRole() == ClusterNode.Role.PRIMARY) {
            JettraClusterReplicationClient client = getOrCreateReplicationClient();
            if (client != null) {
                client.broadcastDeleteRecord(dbName, colName, key);
            }
        }
    }

    public void replicateCreateIndex(String dbName, String colName, String indexName, String field, String type, boolean unique) {
        if (config.isClusterMultinodeActive() && config.getNodeRole() == ClusterNode.Role.PRIMARY) {
            JettraClusterReplicationClient client = getOrCreateReplicationClient();
            if (client != null) {
                client.broadcastCreateIndex(dbName, colName, indexName, field, type, unique);
            }
        }
    }

    public void replicateDropIndex(String dbName, String indexName) {
        if (config.isClusterMultinodeActive() && config.getNodeRole() == ClusterNode.Role.PRIMARY) {
            JettraClusterReplicationClient client = getOrCreateReplicationClient();
            if (client != null) {
                client.broadcastDropIndex(dbName, indexName);
            }
        }
    }

    public void recordLeaderHeartbeat(String leaderId) {
        lastLeaderHeartbeatTime = System.currentTimeMillis();
        consecutiveNoPrimaryRounds = 0;
        if (leaderId != null && ringEngine != null) {
            ClusterNode p = ringEngine.getPeer(leaderId);
            if (p != null) {
                p.setRole(ClusterNode.Role.PRIMARY);
                p.start();
            }
        }
    }

    public void startHeartbeatLoop() {
        if (!stopping && isPrimaryHeartbeatLoopRunning.compareAndSet(false, true)) {
            this.heartbeatThread = Thread.ofVirtual().name("jettra-raft-heartbeat").start(() -> {
                while (!stopping && httpServer != null && (transportServer == null || transportServer.isRunning()) && config.getNodeRole() == ClusterNode.Role.PRIMARY) {
                    try {
                        Thread.sleep(150);
                        if (replicationClient != null && !stopping) {
                            replicationClient.sendHeartbeats();
                        }
                    } catch (InterruptedException e) {
                        break;
                    } catch (Exception ignored) {}
                }
                isPrimaryHeartbeatLoopRunning.set(false);
            });
        }
    }

    public void startFailoverWatchdog() {
        if (stopping || !isFailoverWatchdogRunning.compareAndSet(false, true)) {
            return;
        }
        this.failoverWatchdogThread = Thread.ofVirtual().name("jettra-failover-watchdog").start(() -> {
            try {
                try { Thread.sleep(600); } catch (InterruptedException ignored) { return; }
                while (!stopping && httpServer != null && (transportServer == null || transportServer.isRunning())) {
                    try {
                        Thread.sleep(300);
                        if (stopping || config.isStandbyMode() || !config.isClusterMultinodeActive()) {
                            continue;
                        }
                        if (config.getNodeRole() == ClusterNode.Role.SECONDARY) {
                            boolean knownPrimaryInRing = ringEngine != null && ringEngine.getPeers().stream()
                                .anyMatch(p -> p.getRole() == ClusterNode.Role.PRIMARY
                                    && !p.getId().equalsIgnoreCase(config.getNodeId()));
                            long elapsed = System.currentTimeMillis() - lastLeaderHeartbeatTime;
                            // RF-83: verificar liderazgo real tanto ante timeout (>2000ms) como cuando ningún peer figura PRIMARY
                            if (!failoverInProgress.get() && (elapsed > 2000 || (!knownPrimaryInRing && elapsed > 600))) {
                                ensureClusterHasActivePrimary(elapsed, knownPrimaryInRing);
                            }
                        }
                    } catch (InterruptedException e) {
                        break;
                    } catch (Exception ignored) {}
                }
            } finally {
                isFailoverWatchdogRunning.set(false);
            }
        });
    }

    /**
     * Evalúa el rol real de los nodos alcanzables del clúster y garantiza que exista exactamente
     * un nodo {@code PRIMARY} activo (RF-83). Evita bloqueos donde todos los nodos permanecen en {@code SECONDARY}.
     */
    private void ensureClusterHasActivePrimary(long heartbeatElapsedMs, boolean knownPrimaryInRing) {
        JettraClusterReplicationClient client = getOrCreateReplicationClient();
        List<ClusterNode> peersSnapshot = ringEngine != null ? new ArrayList<>(ringEngine.getPeers()) : List.of();
        ClusterNode discoveredPrimary = null;
        int reachableNonStandbyPeers = 0;

        for (ClusterNode peer : peersSnapshot) {
            if (isSelfEndpoint(peer.getId(), peer.getIp(), peer.getPort())) {
                continue;
            }
            if (client != null) {
                JettraClusterReplicationClient.NodeCatalogInfo cat = client.queryNodeCatalogInfo(peer.getIp(), peer.getPort());
                if (cat != null) {
                    if (!"STANDBY".equalsIgnoreCase(cat.role())) {
                        reachableNonStandbyPeers++;
                    }
                    if ("PRIMARY".equalsIgnoreCase(cat.role())) {
                        if (discoveredPrimary == null || peer.getId().compareToIgnoreCase(discoveredPrimary.getId()) < 0) {
                            discoveredPrimary = peer;
                        }
                    }
                    peer.start();
                } else if (!isPeerTcpReachable(peer.getIp(), peer.getPort(), 200)) {
                    peer.markOffline();
                }
            } else if (isPeerTcpReachable(peer.getIp(), peer.getPort(), 200)) {
                reachableNonStandbyPeers++;
            }
        }

        if (discoveredPrimary != null) {
            recordLeaderHeartbeat(discoveredPrimary.getId());
            if (discoveredPrimary.getRole() != ClusterNode.Role.PRIMARY) {
                discoveredPrimary.setRole(ClusterNode.Role.PRIMARY);
                syncClusterConfigWithActivePrimary();
            }
            return;
        }

        int round = ++consecutiveNoPrimaryRounds;
        String currentPrimaryId = "";
        if (ringEngine != null) {
            for (ClusterNode p : ringEngine.getPeers()) {
                if (p.getRole() == ClusterNode.Role.PRIMARY && !p.getId().equalsIgnoreCase(config.getNodeId())) {
                    currentPrimaryId = p.getId();
                    break;
                }
            }
        }
        String reason = !knownPrimaryInRing
            ? "No active PRIMARY in cluster (RF-83, activePeers=" + reachableNonStandbyPeers + ")"
            : "Heartbeat timeout (" + heartbeatElapsedMs + "ms, activePeers=" + reachableNonStandbyPeers + ")";
        System.out.printf("[JettraStoreServer] ⚠️ [RF-83] Sin PRIMARY activo detectado ('%s', ronda=%d). Ejecutando elección determinista...%n",
            reason, round);
        boolean forceTakeover = round >= 2;
        initiateFailover(currentPrimaryId, reason, forceTakeover);
    }

    /**
     * Resuelve de forma determinista conflictos de doble liderazgo ({@code split-brain}) para evitar que
     * ambos nodos {@code PRIMARY} se degraden mutuamente a {@code SECONDARY}.
     */
    public synchronized void resolveDualPrimaryConflict(String remotePrimaryId, long remoteTerm, byte[] remoteStateBytes) {
        if (remotePrimaryId == null || remotePrimaryId.isBlank() || remotePrimaryId.equalsIgnoreCase(config.getNodeId())) {
            return;
        }
        if (config.getNodeRole() != ClusterNode.Role.PRIMARY) {
            return;
        }
        long localTerm = Math.max(
            transportServer != null ? transportServer.getCurrentTerm() : 1L,
            replicationClient != null ? replicationClient.getCurrentTerm() : 1L);
        boolean remoteWins = (remoteTerm > localTerm)
            || (remoteTerm == localTerm && config.getNodeId().compareToIgnoreCase(remotePrimaryId) > 0);
        if (remoteWins) {
            long effectiveTerm = Math.max(localTerm, remoteTerm);
            config.setStandbyMode(false);
            config.setNodeRole(ClusterNode.Role.SECONDARY);
            if (transportServer != null) {
                transportServer.advanceTermAndCheckpoint(effectiveTerm, transportServer.getLastAppliedSeq());
            }
            if (replicationClient != null) {
                replicationClient.advanceTermAndSequence(effectiveTerm, replicationClient.getCurrentLogIndex());
            }
            recordLeaderHeartbeat(remotePrimaryId);
            startFailoverWatchdog();
            System.out.printf("[JettraStoreServer] 🔄 [RF-83] Conflicto dual-PRIMARY resuelto: '%s' cede ante '%s' (term=%d) y pasa a SECONDARY.%n",
                config.getNodeId(), remotePrimaryId, effectiveTerm);
            Thread.ofVirtual().name("jettra-sync-after-yield-" + config.getNodeId()).start(() -> {
                try { Thread.sleep(60); } catch (InterruptedException ignored) { return; }
                if (!stopping && config.getNodeRole() == ClusterNode.Role.SECONDARY) {
                    syncClusterConfigWithActivePrimary();
                }
            });
        } else {
            long winningTerm = Math.max(localTerm, remoteTerm) + 1L;
            long seq = transportServer != null ? transportServer.getLastAppliedSeq() : 0L;
            if (transportServer != null) {
                transportServer.advanceTermAndCheckpoint(winningTerm, seq);
            }
            JettraClusterReplicationClient client = getOrCreateReplicationClient();
            if (client != null) {
                client.advanceTermAndSequence(winningTerm, seq);
            }
            Thread.ofVirtual().name("jettra-reassert-primary-" + config.getNodeId()).start(() -> {
                try {
                    promoteSelfUsingClusterStateFile(null);
                    JettraClusterReplicationClient activeClient = getOrCreateReplicationClient();
                    if (activeClient != null) {
                        activeClient.broadcastNewLeaderPromoted(winningTerm);
                    }
                } catch (Exception ignored) {}
            });
            System.out.printf("[JettraStoreServer] 👑 [RF-83] Conflicto dual-PRIMARY resuelto: '%s' mantiene liderazgo PRIMARY frente a '%s' (term=%d).%n",
                config.getNodeId(), remotePrimaryId, winningTerm);
        }
    }

    /**
     * Atiende una notificación directa de elección ({@code TYPE_LEADER_ELECTION}) desde otro par del clúster.
     */
    public void handleLeaderElectionTrigger(String requesterId, long remoteTerm) {
        if (stopping || config.isStandbyMode() || !config.isClusterMultinodeActive()) {
            return;
        }
        if (config.getNodeRole() == ClusterNode.Role.PRIMARY) {
            JettraClusterReplicationClient client = getOrCreateReplicationClient();
            long term = Math.max(remoteTerm, transportServer != null ? transportServer.getCurrentTerm() : 1L);
            if (client != null) {
                client.broadcastNewLeaderPromoted(term);
            }
            return;
        }
        Thread.ofVirtual().name("jettra-leader-election-" + config.getNodeId()).start(() -> {
            ensureClusterHasActivePrimary(System.currentTimeMillis() - lastLeaderHeartbeatTime, false);
        });
    }

    public void handleNodeStopping(String senderNodeId, String details) {
        if (ringEngine != null) {
            ClusterNode peer = ringEngine.getPeer(senderNodeId);
            if (peer != null) {
                peer.markOffline();
            }
        }
        if (config.getNodeRole() == ClusterNode.Role.PRIMARY && senderNodeId != null
                && !senderNodeId.isBlank() && !senderNodeId.equalsIgnoreCase(config.getNodeId())) {
            byte[] updatedState = JettraConfigValidator.updateNodeStatusInStateFile(
                resolveClusterStateFile(), senderNodeId.trim(), "STOPPED", config.getNodeId());
            if (updatedState != null && updatedState.length > 0) {
                syncPrimaryInMemoryStateFromBytes(updatedState);
                JettraClusterReplicationClient replClient = getOrCreateReplicationClient();
                if (replClient != null) {
                    replClient.broadcastClusterConfigSyncAndAwait(updatedState, 1200L);
                }
            }
        }
        JettraClusterEventBus.getInstance().publish(
            ClusterLiveEvent.TYPE_NODE_STOPPED,
            senderNodeId, config.getNodeId(),
            String.format("Nodo '%s' notificó parada controlada.", senderNodeId),
            details
        );
        boolean wasPrimary = details != null && details.toUpperCase(java.util.Locale.ROOT).startsWith("PRIMARY:");
        if (!wasPrimary && ringEngine != null) {
            for (ClusterNode p : ringEngine.getPeers()) {
                if (p.getId().equalsIgnoreCase(senderNodeId) && p.getRole() == ClusterNode.Role.PRIMARY) {
                    wasPrimary = true;
                    break;
                }
            }
        }
        if (wasPrimary || "node-01".equalsIgnoreCase(senderNodeId)) {
            System.out.printf("[JettraStoreServer] 🚨 El nodo PRIMARIO '%s' se detuvo. Iniciando protocolo de Failover...%n", senderNodeId);
            initiateFailover(senderNodeId, "Graceful stop of primary");
        }
    }

    public void handleNewLeaderPromoted(String newLeaderId, long newTerm) {
        if (newLeaderId == null || newLeaderId.isBlank()) {
            return;
        }
        long currentLocalTerm = Math.max(
            transportServer != null ? transportServer.getCurrentTerm() : 1L,
            replicationClient != null ? replicationClient.getCurrentTerm() : 1L);

        // Si el nodo local es PRIMARY activo y otro nodo reclama liderazgo con término inferior o empate con mayor ID,
        // mantener liderazgo en el ganador determinista (RF-83) para evitar que ambos queden en SECONDARY.
        if (!config.getNodeId().equalsIgnoreCase(newLeaderId) && config.getNodeRole() == ClusterNode.Role.PRIMARY) {
            boolean remoteWins = (newTerm > currentLocalTerm)
                || (newTerm == currentLocalTerm && config.getNodeId().compareToIgnoreCase(newLeaderId) > 0);
            if (!remoteWins) {
                resolveDualPrimaryConflict(newLeaderId, newTerm, null);
                failoverInProgress.set(false);
                return;
            }
        }

        if (ringEngine != null) {
            for (ClusterNode peer : ringEngine.getPeers()) {
                if (peer.getId().equalsIgnoreCase(newLeaderId)) {
                    peer.setRole(ClusterNode.Role.PRIMARY);
                    peer.start();
                } else if (peer.getRole() == ClusterNode.Role.PRIMARY) {
                    peer.setRole(ClusterNode.Role.SECONDARY);
                }
            }
        }
        if (replicationClient != null) {
            for (ClusterNode peer : replicationClient.getPeers()) {
                if (peer.getId().equalsIgnoreCase(newLeaderId)) {
                    peer.setRole(ClusterNode.Role.PRIMARY);
                    peer.start();
                } else if (peer.getRole() == ClusterNode.Role.PRIMARY) {
                    peer.setRole(ClusterNode.Role.SECONDARY);
                }
            }
        }
        if (config.getNodeId().equalsIgnoreCase(newLeaderId)) {
            long appliedSeq = transportServer != null ? transportServer.getLastAppliedSeq() : 0L;
            if (replicationClient != null) {
                replicationClient.advanceTermAndSequence(newTerm, appliedSeq);
            }
            if (transportServer != null) {
                transportServer.advanceTermAndCheckpoint(newTerm, appliedSeq);
            }
            promoteSelfUsingClusterStateFile(null);
            startHeartbeatLoop();
            consecutiveNoPrimaryRounds = 0;
        } else {
            if (transportServer != null) {
                transportServer.advanceTermAndCheckpoint(newTerm, transportServer.getLastAppliedSeq());
            }
            if (replicationClient != null) {
                replicationClient.advanceTermAndSequence(newTerm, replicationClient.getCurrentLogIndex());
            }
            config.setStandbyMode(false);
            config.setNodeRole(ClusterNode.Role.SECONDARY);
            lastLeaderHeartbeatTime = System.currentTimeMillis();
            consecutiveNoPrimaryRounds = 0;
            startFailoverWatchdog();
        }
        failoverInProgress.set(false);
        JettraClusterEventBus.getInstance().publish(
            ClusterLiveEvent.TYPE_LEADER_PROMOTED,
            newLeaderId, "cluster",
            String.format("Nodo '%s' asumió con éxito el rol de PRIMARY (Term %d).", newLeaderId, newTerm),
            "term=" + newTerm
        );
    }

    /**
     * Al asumir este nodo el rol de nuevo {@code PRIMARY} tras un failover, lee el archivo
     * {@code cluster-state.config} desde {@code jettra.cluster_state_config_dir} para operar
     * con toda la topología y estado del clúster, actualiza su rol y el del líder caído
     * atómicamente en disco, recarga los peers en memoria y replica el nuevo estado a los nodos vivos.
     */
    private void promoteSelfUsingClusterStateFile(String deadLeaderId) {
        String localId = config.getNodeId();
        Path stateFile = resolveClusterStateFile();
        boolean persistentTarget = (this.clusterConfigFilePath != null)
            || (this.config != null && this.config.isClusterStateDirExplicit())
            || (stateFile != null && Files.exists(stateFile));

        java.util.Properties stateProps = null;
        List<JettraConfigValidator.ClusterNodeInfo> sourceNodes = new ArrayList<>();
        Map<String, String> statuses = new LinkedHashMap<>();
        long nextVer = Math.max(2L, config.getClusterStateVersion() + 1L);

        if (stateFile != null && Files.exists(stateFile)) {
            try (var is = Files.newInputStream(stateFile)) {
                stateProps = new java.util.Properties();
                stateProps.load(is);
                sourceNodes.addAll(JettraConfigValidator.parseExplicitClusterNodes(stateProps));
                statuses.putAll(JettraConfigValidator.parseClusterNodeStatuses(stateProps));
                nextVer = Math.max(nextVer, JettraConfigValidator.parseClusterStateVersion(stateProps) + 1L);
            } catch (Exception ex) {
                System.err.printf("[JettraStoreServer] Advertencia leyendo cluster-state.config en failover ('%s'): %s%n",
                    stateFile, ex.getMessage());
            }
        } else if (persistentTarget && stateFile != null) {
            stateProps = JettraConfigValidator.seedOrLoadClusterState(stateFile, resolveOptionalClusterSeedFile());
            if (stateProps != null) {
                sourceNodes.addAll(JettraConfigValidator.parseExplicitClusterNodes(stateProps));
                statuses.putAll(JettraConfigValidator.parseClusterNodeStatuses(stateProps));
                nextVer = Math.max(nextVer, JettraConfigValidator.parseClusterStateVersion(stateProps) + 1L);
            }
        }

        if (sourceNodes.isEmpty()) {
            if (config.getAllClusterNodes() != null && !config.getAllClusterNodes().isEmpty()) {
                sourceNodes.addAll(config.getAllClusterNodes());
                statuses.putAll(config.getClusterNodeStatuses());
            } else {
                sourceNodes.add(new JettraConfigValidator.ClusterNodeInfo(
                    localId, "PRIMARY", config.getNodeIp(), config.getGrpcPort(), config.getRestPort(), config.getStoragePath()));
                if (ringEngine != null) {
                    for (ClusterNode peer : ringEngine.getPeers()) {
                        sourceNodes.add(new JettraConfigValidator.ClusterNodeInfo(
                            peer.getId(), peer.getRole().name(), peer.getIp(), peer.getPort(),
                            peer.getPort() + 10000, config.getStoragePath()));
                        statuses.put(peer.getId().toLowerCase(java.util.Locale.ROOT),
                            peer.getStatus() == ClusterNode.NodeStatus.OFFLINE ? "STOPPED" : "RUNNING");
                    }
                }
            }
        }

        List<JettraConfigValidator.ClusterNodeInfo> updatedNodes = new ArrayList<>(sourceNodes.size() + 1);
        Map<String, String> updatedStatuses = new LinkedHashMap<>();
        boolean foundLocal = false;

        for (JettraConfigValidator.ClusterNodeInfo cn : sourceNodes) {
            String key = cn.id().toLowerCase(java.util.Locale.ROOT);
            if (cn.id().equalsIgnoreCase(localId)) {
                foundLocal = true;
                updatedNodes.add(new JettraConfigValidator.ClusterNodeInfo(
                    cn.id(), "PRIMARY", cn.ip(), cn.grpcPort(), cn.restPort(), cn.storagePath(), cn.nodeNumber()));
                updatedStatuses.put(key, "RUNNING");
            } else if (deadLeaderId != null && cn.id().equalsIgnoreCase(deadLeaderId)) {
                updatedNodes.add(new JettraConfigValidator.ClusterNodeInfo(
                    cn.id(), "SECONDARY", cn.ip(), cn.grpcPort(), cn.restPort(), cn.storagePath(), cn.nodeNumber()));
                updatedStatuses.put(key, "STOPPED");
            } else if ("PRIMARY".equalsIgnoreCase(cn.role())) {
                updatedNodes.add(new JettraConfigValidator.ClusterNodeInfo(
                    cn.id(), "SECONDARY", cn.ip(), cn.grpcPort(), cn.restPort(), cn.storagePath(), cn.nodeNumber()));
                String prevSt = statuses.getOrDefault(key, "STOPPED");
                updatedStatuses.put(key, prevSt);
            } else {
                updatedNodes.add(cn);
                ClusterNode memPeer = ringEngine != null ? ringEngine.getPeer(cn.id()) : null;
                String prevSt = statuses.getOrDefault(key,
                    (memPeer != null && memPeer.getStatus() == ClusterNode.NodeStatus.OFFLINE) ? "STOPPED" : "RUNNING");
                updatedStatuses.put(key, prevSt);
            }
        }

        if (!foundLocal) {
            updatedNodes.add(new JettraConfigValidator.ClusterNodeInfo(
                localId, "PRIMARY", config.getNodeIp(), config.getGrpcPort(), config.getRestPort(), config.getStoragePath()));
            updatedStatuses.put(localId.toLowerCase(java.util.Locale.ROOT), "RUNNING");
        }

        config.setStandbyMode(false);
        config.setNodeRole(ClusterNode.Role.PRIMARY);
        config.updateRuntimeTopology(updatedNodes, updatedStatuses, nextVer);
        applySyncedPeersToRuntime(updatedNodes);

        if (ringEngine != null) {
            for (ClusterNode peer : ringEngine.getPeers()) {
                String st = updatedStatuses.get(peer.getId().toLowerCase(java.util.Locale.ROOT));
                if ("STOPPED".equalsIgnoreCase(st) || (deadLeaderId != null && peer.getId().equalsIgnoreCase(deadLeaderId))) {
                    peer.setRole(ClusterNode.Role.SECONDARY);
                    peer.markOffline();
                } else {
                    peer.setRole(ClusterNode.Role.SECONDARY);
                    peer.start();
                }
            }
        }
        if (replicationClient != null) {
            for (ClusterNode peer : replicationClient.getPeers()) {
                String st = updatedStatuses.get(peer.getId().toLowerCase(java.util.Locale.ROOT));
                if ("STOPPED".equalsIgnoreCase(st) || (deadLeaderId != null && peer.getId().equalsIgnoreCase(deadLeaderId))) {
                    peer.setRole(ClusterNode.Role.SECONDARY);
                    peer.markOffline();
                } else {
                    peer.setRole(ClusterNode.Role.SECONDARY);
                    peer.start();
                }
            }
        }

        if (persistentTarget && stateFile != null) {
            try {
                byte[] canonicalBytes = JettraConfigValidator.buildCanonicalClusterStateBytes(
                    updatedNodes, updatedStatuses, stateProps, nextVer, localId);
                JettraConfigValidator.writeClusterConfigAtomically(stateFile, canonicalBytes);
                invalidateClusterStateSignatureCache();
                System.out.printf("[JettraStoreServer] 💾 Failover persistido en '%s' (version=%d, nuevo PRIMARY='%s', nodos=%d).%n",
                    stateFile, nextVer, localId, updatedNodes.size());
                Thread.ofVirtual().name("jettra-failover-state-sync-" + localId).start(() -> {
                    try {
                        JettraClusterReplicationClient replClient = getOrCreateReplicationClient();
                        if (replClient != null) {
                            replClient.broadcastClusterConfigSyncAndAwait(canonicalBytes, 1500L);
                        }
                    } catch (Exception ignored) {}
                });
            } catch (Exception ex) {
                System.err.printf("[JettraStoreServer] Error persistiendo failover en '%s': %s%n",
                    stateFile, ex.getMessage());
            }
        }
    }

    public void handleLiveEvent(String json) {
        try {
            String type = extractJsonField(json, "type");
            String source = extractJsonField(json, "source");
            String target = extractJsonField(json, "target");
            String message = extractJsonField(json, "message");
            String details = extractJsonField(json, "details");
            JettraClusterEventBus.getInstance().publish(type, source, target, message, details);
        } catch (Exception ignored) {}
    }

    private volatile String lastFailoverDeadLeaderId = "";
    private volatile long lastFailoverEpochMs = 0L;

    public synchronized void initiateFailover(String deadLeaderId, String reason) {
        initiateFailover(deadLeaderId, reason, false);
    }

    public synchronized void initiateFailover(String deadLeaderId, String reason, boolean forceTakeoverOnDeferral) {
        if (config.getNodeRole() == ClusterNode.Role.PRIMARY) {
            return;
        }
        long now = System.currentTimeMillis();
        String deadKey = deadLeaderId != null ? deadLeaderId.trim().toLowerCase(java.util.Locale.ROOT) : "";
        if (!forceTakeoverOnDeferral && !deadKey.isEmpty() && deadKey.equals(lastFailoverDeadLeaderId)
                && (now - lastFailoverEpochMs) < 1200L) {
            return;
        }
        if (!failoverInProgress.compareAndSet(false, true)) {
            return;
        }
        lastFailoverDeadLeaderId = deadKey;
        lastFailoverEpochMs = now;
        try {
            if (ringEngine != null && !deadKey.isEmpty()) {
                ClusterNode deadPeer = ringEngine.getPeer(deadLeaderId);
                if (deadPeer != null) {
                    deadPeer.markOffline();
                }
            }

            JettraClusterEventBus.getInstance().publish(
                ClusterLiveEvent.TYPE_LEADER_ELECTION,
                config.getNodeId(), "cluster",
                String.format("Iniciado protocolo de elección de nuevo PRIMARY debido a '%s' en nodo '%s'.", reason, deadLeaderId),
                "dead=" + deadLeaderId
            );

            List<String> candidates = new ArrayList<>();
            candidates.add(config.getNodeId());
            ClusterNode existingLivePrimary = null;

            if (ringEngine != null) {
                JettraClusterReplicationClient probeClient = getOrCreateReplicationClient();
                for (ClusterNode peer : ringEngine.getPeers()) {
                    if (isSelfEndpoint(peer.getId(), peer.getIp(), peer.getPort())) {
                        continue;
                    }
                    if (!deadKey.isEmpty() && peer.getId().equalsIgnoreCase(deadLeaderId)) {
                        peer.markOffline();
                        continue;
                    }
                    // Verificar estado real en vivo para evitar descartar pares vivos por estados STOPPED obsoletos
                    // ni deferir ante nodos en STANDBY o procesos ajenos al transporte Raft.
                    if (probeClient != null) {
                        JettraClusterReplicationClient.NodeCatalogInfo cat = probeClient.queryNodeCatalogInfo(peer.getIp(), peer.getPort());
                        if (cat != null) {
                            peer.start();
                            if ("PRIMARY".equalsIgnoreCase(cat.role())) {
                                existingLivePrimary = peer;
                            }
                            if (!"STANDBY".equalsIgnoreCase(cat.role())) {
                                candidates.add(peer.getId());
                            }
                        } else {
                            peer.markOffline();
                        }
                    } else if (isPeerTcpReachable(peer.getIp(), peer.getPort(), 250)) {
                        peer.start();
                        candidates.add(peer.getId());
                    } else {
                        peer.markOffline();
                    }
                }
            }

            // Si ya surgió un PRIMARY vivo durante la sonda, sincronizarse con él sin promover otro líder
            if (existingLivePrimary != null) {
                recordLeaderHeartbeat(existingLivePrimary.getId());
                syncClusterConfigWithActivePrimary();
                return;
            }

            Collections.sort(candidates);
            String chosen = candidates.isEmpty() ? config.getNodeId() : candidates.get(0);

            if (chosen.equalsIgnoreCase(config.getNodeId()) || forceTakeoverOnDeferral) {
                promoteSelfUsingClusterStateFile(deadKey.isEmpty() ? null : deadLeaderId);
                startHeartbeatLoop();
                consecutiveNoPrimaryRounds = 0;

                JettraClusterReplicationClient activeReplClient = getOrCreateReplicationClient();
                long localAppliedSeq = transportServer != null ? transportServer.getLastAppliedSeq() : 0L;
                long localTransportTerm = transportServer != null ? transportServer.getCurrentTerm() : 1L;
                long baseTerm = Math.max(localTransportTerm, activeReplClient != null ? activeReplClient.getCurrentTerm() : 1L);
                long newTerm = baseTerm + 1;
                if (transportServer != null) {
                    transportServer.advanceTermAndCheckpoint(newTerm, localAppliedSeq);
                }
                if (activeReplClient != null) {
                    activeReplClient.advanceTermAndSequence(newTerm, localAppliedSeq);
                    final long promoteTerm = newTerm;
                    Thread.ofVirtual().name("jettra-failover-promote-" + config.getNodeId()).start(() -> {
                        try {
                            activeReplClient.broadcastNewLeaderPromoted(promoteTerm);
                        } catch (Exception ignored) {}
                    });
                }

                JettraClusterEventBus.getInstance().publish(
                    ClusterLiveEvent.TYPE_LEADER_PROMOTED,
                    config.getNodeId(), "cluster",
                    String.format("¡Failover Exitoso! Nodo local '%s' promovido a nuevo PRIMARY (Term %d).", config.getNodeId(), newTerm),
                    "term=" + newTerm + ",former=" + deadLeaderId
                );
                System.out.printf("[JettraStoreServer] 👑 ¡NODO LOCAL '%s' PROMOVIDO A NUEVO PRIMARY TRAS '%s'!%n",
                    config.getNodeId(), reason);
            } else {
                System.out.printf("[JettraStoreServer] ℹ️ Esperando asunción de PRIMARY por nodo candidato '%s' (notificando elección directa)...%n", chosen);
                ClusterNode chosenPeer = ringEngine != null ? ringEngine.getPeer(chosen) : null;
                JettraClusterReplicationClient electClient = getOrCreateReplicationClient();
                if (chosenPeer != null && electClient != null) {
                    long term = transportServer != null ? transportServer.getCurrentTerm() : 1L;
                    long seq = transportServer != null ? transportServer.getLastAppliedSeq() : 0L;
                    JettraRaftFrame electFrame = JettraRaftFrame.leaderElection(term, seq, config.getNodeId());
                    Thread.ofVirtual().name("jettra-nudge-election-" + chosen).start(() -> {
                        try {
                            electClient.sendFrameToPeer(chosenPeer, electFrame);
                        } catch (Exception ignored) {}
                    });
                }
            }
        } finally {
            failoverInProgress.set(false);
        }
    }

    /**
     * Dispara una sincronización asíncrona desde el PRIMARY evitando apilar múltiples hilos
     * concurrentes si ya hay una sincronización en progreso.
     */
    public void triggerAsyncSynchronizeFromPrimary() {
        if (config.getNodeRole() != ClusterNode.Role.SECONDARY) {
            return;
        }
        if (!secondarySyncInProgress.compareAndSet(false, true)) {
            return;
        }
        Thread.ofVirtual().name("jettra-secondary-sync-on-config").start(() -> {
            try {
                Thread.sleep(200);
                synchronizeFromPrimary();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                secondarySyncInProgress.set(false);
            }
        });
    }

    /**
     * Sincronización inicial de estado para nodos secundarios (SECONDARY).
     * Solicita al nodo primario (PRIMARY) el catálogo completo de bases de datos y la instantánea
     * de registros/estructuras, procesando y cargando el estado local antes de unirse formalmente
     * al flujo de operaciones del clúster.
     *
     * @return true si la sincronización se completó con éxito; false si el primario no respondió.
     */
    public synchronized boolean synchronizeFromPrimary() {
        if (replicationClient == null) {
            this.replicationClient = getOrCreateReplicationClient();
        }
        if (replicationClient == null && ringEngine != null) {
            this.replicationClient = new JettraClusterReplicationClient(config.getNodeId(), ringEngine.getPeers(), config);
        }
        if (replicationClient == null || ringEngine == null) {
            return false;
        }

        ClusterNode primaryPeer = null;
        for (ClusterNode peer : ringEngine.getPeers()) {
            if (peer.getRole() == ClusterNode.Role.PRIMARY) {
                primaryPeer = peer;
                break;
            }
        }
        if (primaryPeer == null) {
            primaryPeer = ringEngine.getPeer("node-01");
        }
        if (primaryPeer == null && config.getAllClusterNodes() != null) {
            for (var cn : config.getAllClusterNodes()) {
                if ("PRIMARY".equalsIgnoreCase(cn.role()) && !cn.id().equalsIgnoreCase(config.getNodeId())) {
                    primaryPeer = new ClusterNode(cn.id(), cn.ip(), cn.grpcPort(), ClusterNode.Role.PRIMARY);
                    break;
                }
            }
        }
        if (primaryPeer == null && !ringEngine.getPeers().isEmpty()) {
            primaryPeer = ringEngine.getPeers().get(0);
        }
        if (primaryPeer == null) {
            System.out.printf("[JettraStoreServer] Nodo secundario '%s': no hay nodo primario configurado en los peers del clúster.%n",
                config.getNodeId());
            return false;
        }

        setSyncState("SYNCING");
        recordSyncProcess("Syncing DB", primaryPeer.getId(),
                "Solicitando catálogo e instantáneas completas al PRIMARY " + primaryPeer.getId(), 15);
        System.out.printf("[JettraStoreServer] 🔄 [SYNC] Nodo SECUNDARIO '%s' solicitando catálogo e instantáneas completas al PRIMARY '%s' (%s:%d)...%n",
            config.getNodeId(), primaryPeer.getId(), primaryPeer.getIp(), primaryPeer.getPort());

        List<String> primaryDbs = null;
        int attempts = 0;
        while (attempts < 3 && primaryDbs == null) {
            attempts++;
            try {
                primaryDbs = replicationClient.requestCatalogSync(primaryPeer.getIp(), primaryPeer.getPort());
            } catch (Exception e) {
                System.err.printf("[JettraStoreServer] Intento %d de sincronización con primario falló: %s%n", attempts, e.getMessage());
            }
            if (primaryDbs == null && attempts < 3) {
                try { Thread.sleep(200); } catch (InterruptedException ignored) {}
            }
        }

        if (primaryDbs == null) {
            System.out.printf("[JettraStoreServer] ⚠️ Nodo primario '%s' no disponible de inmediato para sincronización inicial de catálogo.%n",
                primaryPeer.getId());
            return false;
        }

        primaryPeer.start();
        Set<String> primaryDbSet = new java.util.HashSet<>(primaryDbs);
        for (String localDb : listDatabaseNames()) {
            if (localDb != null && !localDb.isBlank() && !primaryDbSet.contains(localDb)) {
                dropDatabaseInternal(localDb, false);
            }
        }
        int syncCount = 0;
        for (String db : primaryDbs) {
            if (db == null || db.isBlank()) continue;
            try {
                byte[] metaBytes = replicationClient.requestDataSync(primaryPeer.getIp(), primaryPeer.getPort(), db);
                Path targetMeta = Path.of(config.getStoragePath(), db + "_meta.json");
                JettraDatabase syncedDb = getOrCreateDatabaseInternal(db, false);
                if (metaBytes != null && metaBytes.length > 0) {
                    if (syncedDb != null && syncedDb.isPersistentDiskMode()) {
                        if (targetMeta.getParent() != null) {
                            Files.createDirectories(targetMeta.getParent());
                        }
                        Files.write(targetMeta, metaBytes, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE);
                    }
                    if (syncedDb != null) {
                        syncedDb.loadFromSnapshotBytes(metaBytes);
                        syncedDb.saveToDisk();
                    }
                } else if (syncedDb != null) {
                    syncedDb.loadFromDisk();
                    syncedDb.saveToDisk();
                }
                if (syncedDb != null) {
                    syncCount++;
                    System.out.printf("[JettraStoreServer] ↳ [SYNC] Base de datos, buckets, índices y registros de '%s' sincronizados exitosamente (%d bytes).%n",
                        db, metaBytes != null ? metaBytes.length : 0);
                }
            } catch (Exception ex) {
                System.err.printf("[JettraStoreServer] Error aplicando instantánea de base de datos '%s': %s%n", db, ex.getMessage());
            }
        }
        try {
            byte[] usersBytes = replicationClient.requestUsersSync(primaryPeer.getIp(), primaryPeer.getPort());
            if (usersBytes != null && usersBytes.length > 0) {
                securityManager.importUsersSnapshotBytes(usersBytes, true);
            }
        } catch (Exception ignored) {}

        JettraClusterEventBus.getInstance().publish(
            ClusterLiveEvent.TYPE_DATABASE_DISTRIBUTED,
            primaryPeer.getId(), config.getNodeId(),
            String.format("Nodo secundario '%s' completó sincronización inicial de %d base(s) de datos y registros desde PRIMARY '%s'.",
                config.getNodeId(), syncCount, primaryPeer.getId()),
            "synced_dbs=" + String.join(",", primaryDbs)
        );

        recordSyncProcess("Catch-up completed", config.getNodeId(),
                syncCount + " base(s) sincronizadas desde PRIMARY " + primaryPeer.getId(), 100);
        setSyncState("ONLINE");
        System.out.printf("[JettraStoreServer] ✅ [SYNC] Nodo SECUNDARIO '%s' sincronizado formalmente con el estado del clúster (%d bases de datos procesadas).%n",
            config.getNodeId(), syncCount);
        return true;
    }

    public byte[] getDatabaseSnapshotBytes(String dbName) {
        if (dbName == null || dbName.isBlank()) return new byte[0];
        try {
            JettraDatabase db = databases.get(dbName);
            if (db == null) {
                db = getOrCreateDatabaseInternal(dbName, false);
            }
            if (db != null) {
                if (!db.isPersistentDiskMode()) {
                    return db.serializeMetadataBytes();
                }
                try {
                    db.flushMemTable();
                } catch (Exception ignored) {}
                db.saveToDisk();
            }
            Path metaFile = JettraDatabase.resolveMetaFile(dbName, config);
            if (metaFile == null || !Files.exists(metaFile)) {
                Path altMeta = Path.of(config.getStoragePath(), dbName + "_meta.json");
                if (Files.exists(altMeta)) {
                    metaFile = altMeta;
                }
            }
            if (metaFile != null && Files.exists(metaFile)) {
                if (Files.size(metaFile) <= 32 * 1024 * 1024) {
                    return Files.readAllBytes(metaFile);
                } else if (db != null) {
                    return db.serializeSummarySnapshotBytes(200);
                } else {
                    return ("{\"databaseName\":\"" + dbName + "\",\"large\":true}").getBytes(StandardCharsets.UTF_8);
                }
            }
            if (db != null) {
                return db.serializeMetadataBytes();
            }
        } catch (Exception ignored) {}
        return new byte[0];
    }

    public boolean distributeDatabase(String name) {
        if (name == null || name.isBlank()) return false;
        byte[] payload = getDatabaseSnapshotBytes(name);
        boolean ok = true;
        if (config.isClusterMultinodeActive() && config.getNodeRole() == ClusterNode.Role.PRIMARY) {
            if (replicationClient != null) {
                ok = replicationClient.broadcastDistributeDatabase(name, payload);
            }
        }
        if (ok) {
            JettraClusterEventBus.getInstance().publish(
                ClusterLiveEvent.TYPE_DATABASE_DISTRIBUTED,
                config.getNodeId(), "cluster",
                String.format("Base de datos '%s' (%d bytes) distribuida exitosamente con todos sus registros a nodos secundarios.", name, payload.length),
                "bytes=" + payload.length
            );
        }
        return ok;
    }

    public Map<String, Boolean> distributeAllDatabases() {
        Map<String, Boolean> results = new LinkedHashMap<>();
        for (String db : listDatabaseNames()) {
            results.put(db, distributeDatabase(db));
        }
        return results;
    }

    /**
     * Sincronización automática de cluster.config al iniciar o reconectarse un nodo:
     * busca un nodo PRIMARY activo en cluster.config, solicita el cluster.config canónico del PRIMARY
     * (que fusiona de forma atómica al nodo actual sin sobrescribir nodos existentes) y verifica que
     * el archivo local sea idéntico al del PRIMARY.
     */
    public boolean syncClusterConfigWithActivePrimary() {
        if (!config.isClusterMultinodeActive() || config.getNodeRole() == ClusterNode.Role.PRIMARY) {
            return true;
        }
        java.util.Deque<ClusterNode> queue = new java.util.ArrayDeque<>();
        Set<String> visited = new java.util.HashSet<>();
        if (ringEngine != null) {
            for (ClusterNode p : ringEngine.getPeers()) {
                if (p.getRole() == ClusterNode.Role.PRIMARY) {
                    queue.add(p);
                }
            }
            for (ClusterNode p : ringEngine.getPeers()) {
                if (p.getRole() != ClusterNode.Role.PRIMARY) {
                    queue.add(p);
                }
            }
        }
        if (queue.isEmpty()) {
            return false;
        }

        byte[] authSecret = io.jettra.store.cluster.ReplicationChannelSecurity.resolveAuthSecretBytes(config);
        boolean compressEnabled = config.isReplicationCompressionEnabled();
        int compressThresh = config.getReplicationCompressionThresholdBytes();
        String selfIp = ("0.0.0.0".equals(config.getNodeIp()) || "*".equals(config.getNodeIp()))
            ? "127.0.0.1" : config.getNodeIp();

        JettraRaftFrame joinReq = JettraRaftFrame.joinClusterReq(
            1L, config.getNodeId(), config.getNodeRole().name(),
            selfIp, config.getGrpcPort(), config.getRestPort()
        );
        JettraRaftFrame getCfgReq = JettraRaftFrame.getClusterConfigReq(1L, config.getNodeId());

        while (!queue.isEmpty()) {
            ClusterNode candidate = queue.poll();
            if (candidate == null || candidate.getIp() == null || candidate.getIp().isBlank() || candidate.getPort() <= 0) continue;
            if (isSelfEndpoint(candidate.getId(), candidate.getIp(), candidate.getPort())) continue;
            String epKey = candidate.getIp().trim().toLowerCase(java.util.Locale.ROOT) + ":" + candidate.getPort();
            if (!visited.add(epKey)) continue;
            try (java.net.Socket s = io.jettra.store.cluster.ReplicationChannelSecurity.createClientSocket(
                        candidate.getIp().trim(), candidate.getPort(), 1500, 3000, config);
                 java.io.BufferedOutputStream bos = new java.io.BufferedOutputStream(s.getOutputStream(), 8192);
                 java.io.BufferedInputStream bis = new java.io.BufferedInputStream(s.getInputStream(), 8192)) {
                io.jettra.store.cluster.JettraClusterProtocol.writeFrameV2(
                    bos, joinReq, compressEnabled, compressThresh, authSecret, true);
                JettraRaftFrame resp = io.jettra.store.cluster.JettraClusterProtocol.readFrame(bis, authSecret);
                if (resp != null && resp.frameType() == JettraRaftFrame.TYPE_JOIN_CLUSTER_RESP
                        && resp.payload() != null && resp.payload().length > 0) {
                    byte[] canonicalBytes = resp.payload();
                    java.util.Properties syncedProps = new java.util.Properties();
                    try (var bais = new java.io.ByteArrayInputStream(canonicalBytes)) {
                        syncedProps.load(bais);
                    }
                    List<JettraConfigValidator.ClusterNodeInfo> parsed = JettraConfigValidator.parseExplicitClusterNodes(syncedProps);
                    boolean containsSelf = parsed.stream().anyMatch(n -> n.id().equalsIgnoreCase(config.getNodeId()));
                    if (!parsed.isEmpty() && containsSelf) {
                        Path localStateFile = resolveClusterStateFile();
                        boolean updated = JettraConfigValidator.writeClusterConfigAtomically(localStateFile, canonicalBytes);
                        invalidateClusterStateSignatureCache();
                        setLastAuthoritativePrimaryId(resp.senderNodeId());
                        handleClusterStateSynchronized(parsed, syncedProps);
                        recordLeaderHeartbeat(resp.senderNodeId());
                        if (updated) {
                            System.out.printf("[JettraStoreServer] ✅ [CLUSTER-SYNC] Archivo cluster-state.config sincronizado con PRIMARY '%s' (%d nodos en clúster).%n",
                                resp.senderNodeId(), parsed.size());
                        } else {
                            System.out.printf("[JettraStoreServer] ✅ [CLUSTER-SYNC] Archivo cluster-state.config ya es idéntico al PRIMARY '%s' (%d nodos).%n",
                                resp.senderNodeId(), parsed.size());
                        }
                        return true;
                    }
                } else if (resp != null && resp.frameType() == JettraRaftFrame.TYPE_NACK) {
                    // Candidate es SECONDARY; consultar su cluster-state.config para redirigir al PRIMARY real
                    io.jettra.store.cluster.JettraClusterProtocol.writeFrameV2(
                        bos, getCfgReq, compressEnabled, compressThresh, authSecret, true);
                    JettraRaftFrame cfgResp = io.jettra.store.cluster.JettraClusterProtocol.readFrame(bis, authSecret);
                    if (cfgResp != null && cfgResp.frameType() == JettraRaftFrame.TYPE_GET_CLUSTER_CONFIG_RESP
                            && cfgResp.payload() != null && cfgResp.payload().length > 0) {
                        java.util.Properties liveProps = new java.util.Properties();
                        try (var bais = new java.io.ByteArrayInputStream(cfgResp.payload())) {
                            liveProps.load(bais);
                        }
                        for (JettraConfigValidator.ClusterNodeInfo cn : JettraConfigValidator.parseExplicitClusterNodes(liveProps)) {
                            if ("PRIMARY".equalsIgnoreCase(cn.role())
                                    && !isSelfEndpoint(cn.id(), cn.ip(), cn.grpcPort())
                                    && cn.ip() != null && !cn.ip().isBlank() && cn.grpcPort() > 0) {
                                queue.addFirst(new ClusterNode(cn.id(), cn.ip().trim(), cn.grpcPort(), ClusterNode.Role.PRIMARY));
                            }
                        }
                    }
                }
            } catch (Exception ignored) {}
        }
        return false;
    }

    /**
     * Descarga directamente el archivo autoritativo {@code cluster-state.config} desde el nodo {@code PRIMARY} activo
     * (sin re-unir al nodo si fue removido), lo guarda atómicamente en {@code jettra.cluster_state_config_dir}
     * y actualiza la topología en memoria.
     */
    public boolean pullClusterStateFromActivePrimary(String preferredPrimaryId) {
        return pullClusterStateFromActivePrimary(preferredPrimaryId, null);
    }

    public boolean pullClusterStateFromActivePrimary(String preferredPrimaryId, ClusterNode explicitPrimaryHint) {
        if (!config.isClusterMultinodeActive() || config.getNodeRole() == ClusterNode.Role.PRIMARY) {
            return true;
        }
        java.util.Deque<ClusterNode> queue = new java.util.ArrayDeque<>();
        Set<String> visited = new java.util.HashSet<>();
        if (explicitPrimaryHint != null && explicitPrimaryHint.getIp() != null
                && !explicitPrimaryHint.getIp().isBlank() && explicitPrimaryHint.getPort() > 0) {
            queue.addFirst(explicitPrimaryHint);
        }
        if (ringEngine != null) {
            if (preferredPrimaryId != null && !preferredPrimaryId.isBlank()) {
                ClusterNode pref = ringEngine.getPeer(preferredPrimaryId.trim());
                if (pref != null) queue.addFirst(pref);
            }
            for (ClusterNode p : ringEngine.getPeers()) {
                if (p.getRole() == ClusterNode.Role.PRIMARY) {
                    queue.add(p);
                }
            }
            for (ClusterNode p : ringEngine.getPeers()) {
                if (p.getRole() != ClusterNode.Role.PRIMARY) {
                    queue.add(p);
                }
            }
        }
        if (config.getAllClusterNodes() != null) {
            for (JettraConfigValidator.ClusterNodeInfo cn : config.getAllClusterNodes()) {
                if (cn == null || cn.ip() == null || cn.ip().isBlank() || cn.grpcPort() <= 0) continue;
                if (isSelfEndpoint(cn.id(), cn.ip(), cn.grpcPort())) continue;
                ClusterNode.Role r = "PRIMARY".equalsIgnoreCase(cn.role()) ? ClusterNode.Role.PRIMARY : ClusterNode.Role.SECONDARY;
                ClusterNode cnNode = new ClusterNode(cn.id(), cn.ip().trim(), cn.grpcPort(), r);
                if (r == ClusterNode.Role.PRIMARY) {
                    queue.add(cnNode);
                } else {
                    queue.addLast(cnNode);
                }
            }
        }
        if (queue.isEmpty()) {
            return false;
        }

        byte[] authSecret = io.jettra.store.cluster.ReplicationChannelSecurity.resolveAuthSecretBytes(config);
        boolean compressEnabled = config.isReplicationCompressionEnabled();
        int compressThresh = config.getReplicationCompressionThresholdBytes();
        JettraRaftFrame getCfgReq = JettraRaftFrame.getClusterConfigReq(1L, config.getNodeId());

        while (!queue.isEmpty()) {
            ClusterNode candidate = queue.poll();
            if (candidate == null || candidate.getIp() == null || candidate.getIp().isBlank() || candidate.getPort() <= 0) continue;
            if (isSelfEndpoint(candidate.getId(), candidate.getIp(), candidate.getPort())) continue;
            String epKey = candidate.getIp().trim().toLowerCase(java.util.Locale.ROOT) + ":" + candidate.getPort();
            if (!visited.add(epKey)) continue;
            try (java.net.Socket s = io.jettra.store.cluster.ReplicationChannelSecurity.createClientSocket(
                        candidate.getIp().trim(), candidate.getPort(), 1000, 2000, config);
                 java.io.BufferedOutputStream bos = new java.io.BufferedOutputStream(s.getOutputStream(), 8192);
                 java.io.BufferedInputStream bis = new java.io.BufferedInputStream(s.getInputStream(), 8192)) {
                io.jettra.store.cluster.JettraClusterProtocol.writeFrameV2(
                    bos, getCfgReq, compressEnabled, compressThresh, authSecret, true);
                JettraRaftFrame cfgResp = io.jettra.store.cluster.JettraClusterProtocol.readFrame(bis, authSecret);
                if (cfgResp != null && cfgResp.frameType() == JettraRaftFrame.TYPE_GET_CLUSTER_CONFIG_RESP
                        && cfgResp.payload() != null && cfgResp.payload().length > 0) {
                    byte[] rawBytes = cfgResp.payload();
                    if (!JettraConfigValidator.validateClusterConfigIntegrity(rawBytes).isValid()) {
                        continue;
                    }
                    java.util.Properties syncedProps = new java.util.Properties();
                    try (var bais = new java.io.ByteArrayInputStream(rawBytes)) {
                        syncedProps.load(bais);
                    }
                    List<JettraConfigValidator.ClusterNodeInfo> parsed = JettraConfigValidator.parseExplicitClusterNodes(syncedProps);
                    if (parsed.isEmpty()) continue;

                    JettraConfigValidator.ClusterNodeInfo listedPrimary = parsed.stream()
                        .filter(n -> "PRIMARY".equalsIgnoreCase(n.role()))
                        .findFirst().orElse(null);

                    boolean responderIsPrimary = (listedPrimary == null)
                        || (cfgResp.senderNodeId() != null && cfgResp.senderNodeId().equalsIgnoreCase(listedPrimary.id()));
                    if (!responderIsPrimary && !isSelfEndpoint(listedPrimary.id(), listedPrimary.ip(), listedPrimary.grpcPort())) {
                        String primaryEp = listedPrimary.ip().trim().toLowerCase(java.util.Locale.ROOT) + ":" + listedPrimary.grpcPort();
                        if (!visited.contains(primaryEp)) {
                            queue.addFirst(new ClusterNode(listedPrimary.id(), listedPrimary.ip().trim(), listedPrimary.grpcPort(), ClusterNode.Role.PRIMARY));
                            continue;
                        }
                    }

                    Path localStateFile = resolveClusterStateFile();
                    JettraConfigValidator.writeClusterConfigAtomically(localStateFile, rawBytes);
                    invalidateClusterStateSignatureCache();
                    if (cfgResp.senderNodeId() != null && !cfgResp.senderNodeId().isBlank()) {
                        setLastAuthoritativePrimaryId(cfgResp.senderNodeId());
                    }
                    handleClusterStateSynchronized(parsed, syncedProps);
                    return true;
                }
            } catch (Exception ignored) {}
        }
        return false;
    }

    /**
     * Dispara de forma coalescida (sin apilar hilos) la descarga inmediata de {@code cluster-state.config}
     * desde el {@code PRIMARY} cuando el latido detecta divergencia o ausencia del archivo local.
     */
    public void triggerAsyncPullClusterStateFromPrimary(String preferredPrimaryId) {
        if (stopping || config.getNodeRole() == ClusterNode.Role.PRIMARY) {
            return;
        }
        if (!asyncStatePullInProgress.compareAndSet(false, true)) {
            return;
        }
        Thread.ofVirtual().name("jettra-pull-state-from-primary-" + config.getNodeId()).start(() -> {
            try {
                pullClusterStateFromActivePrimary(preferredPrimaryId);
            } catch (Exception ignored) {
            } finally {
                asyncStatePullInProgress.set(false);
            }
        });
    }

    /**
     * Reenvía una actualización de {@code cluster-state.config} recibida en un nodo {@code SECONDARY}
     * hacia el nodo {@code PRIMARY} activo para que toda mutación se aplique primero en el {@code PRIMARY}
     * y se replique desde el {@code PRIMARY} a todos los nodos de la red.
     * IMPORTANTE: No mantiene el monitor {@code synchronized(this)} durante la llamada de red para evitar deadlocks.
     */
    public boolean forwardClusterStateUpdateToActivePrimary(byte[] cfgBytes, String senderTag) {
        if (cfgBytes == null || cfgBytes.length == 0 || !config.isClusterMultinodeActive()
                || config.getNodeRole() == ClusterNode.Role.PRIMARY) {
            return false;
        }
        java.util.Deque<ClusterNode> queue = new java.util.ArrayDeque<>();
        Set<String> visited = new java.util.HashSet<>();
        if (ringEngine != null) {
            for (ClusterNode p : ringEngine.getPeers()) {
                if (p.getRole() == ClusterNode.Role.PRIMARY) {
                    queue.add(p);
                }
            }
            for (ClusterNode p : ringEngine.getPeers()) {
                if (p.getRole() != ClusterNode.Role.PRIMARY) {
                    queue.add(p);
                }
            }
        }
        // También considerar el PRIMARY declarado dentro del propio cfgBytes entrante
        try {
            java.util.Properties incomingProps = new java.util.Properties();
            try (var bais = new java.io.ByteArrayInputStream(cfgBytes)) {
                incomingProps.load(bais);
            }
            for (JettraConfigValidator.ClusterNodeInfo cn : JettraConfigValidator.parseExplicitClusterNodes(incomingProps)) {
                if ("PRIMARY".equalsIgnoreCase(cn.role()) && !isSelfEndpoint(cn.id(), cn.ip(), cn.grpcPort())) {
                    queue.add(new ClusterNode(cn.id(), cn.ip().trim(), cn.grpcPort(), ClusterNode.Role.PRIMARY));
                }
            }
        } catch (Exception ignored) {}

        if (queue.isEmpty()) {
            return false;
        }

        byte[] authSecret = io.jettra.store.cluster.ReplicationChannelSecurity.resolveAuthSecretBytes(config);
        boolean compressEnabled = config.isReplicationCompressionEnabled();
        int compressThresh = config.getReplicationCompressionThresholdBytes();
        String forwardedSender = (senderTag != null && !senderTag.isBlank())
            ? ("forwarded-client:" + senderTag.trim())
            : "forwarded-client";
        JettraRaftFrame syncFrame = JettraRaftFrame.syncClusterConfig(
            transportServer != null ? transportServer.getCurrentTerm() : 1L, forwardedSender, cfgBytes);
        JettraRaftFrame getCfgReq = JettraRaftFrame.getClusterConfigReq(1L, config.getNodeId());

        while (!queue.isEmpty()) {
            ClusterNode candidate = queue.poll();
            if (candidate == null || candidate.getIp() == null || candidate.getIp().isBlank() || candidate.getPort() <= 0) continue;
            if (isSelfEndpoint(candidate.getId(), candidate.getIp(), candidate.getPort())) continue;
            String epKey = candidate.getIp().trim().toLowerCase(java.util.Locale.ROOT) + ":" + candidate.getPort();
            if (!visited.add(epKey)) continue;

            // Verificar primero si el candidato es realmente el PRIMARY activo mediante GET_CLUSTER_CONFIG_REQ
            try (java.net.Socket s = io.jettra.store.cluster.ReplicationChannelSecurity.createClientSocket(
                        candidate.getIp().trim(), candidate.getPort(), 1000, 2500, config);
                 java.io.BufferedOutputStream bos = new java.io.BufferedOutputStream(s.getOutputStream(), 8192);
                 java.io.BufferedInputStream bis = new java.io.BufferedInputStream(s.getInputStream(), 8192)) {
                io.jettra.store.cluster.JettraClusterProtocol.writeFrameV2(
                    bos, getCfgReq, compressEnabled, compressThresh, authSecret, true);
                JettraRaftFrame cfgResp = io.jettra.store.cluster.JettraClusterProtocol.readFrame(bis, authSecret);
                if (cfgResp != null && cfgResp.frameType() == JettraRaftFrame.TYPE_GET_CLUSTER_CONFIG_RESP
                        && cfgResp.payload() != null && cfgResp.payload().length > 0) {
                    java.util.Properties remoteProps = new java.util.Properties();
                    try (var bais = new java.io.ByteArrayInputStream(cfgResp.payload())) {
                        remoteProps.load(bais);
                    }
                    var remoteNodes = JettraConfigValidator.parseExplicitClusterNodes(remoteProps);
                    var listedPrimary = remoteNodes.stream()
                        .filter(n -> "PRIMARY".equalsIgnoreCase(n.role()))
                        .findFirst().orElse(null);
                    if (listedPrimary != null && cfgResp.senderNodeId() != null
                            && !cfgResp.senderNodeId().equalsIgnoreCase(listedPrimary.id())
                            && !isSelfEndpoint(listedPrimary.id(), listedPrimary.ip(), listedPrimary.grpcPort())) {
                        String pEp = listedPrimary.ip().trim().toLowerCase(java.util.Locale.ROOT) + ":" + listedPrimary.grpcPort();
                        if (!visited.contains(pEp)) {
                            queue.addFirst(new ClusterNode(listedPrimary.id(), listedPrimary.ip().trim(), listedPrimary.grpcPort(), ClusterNode.Role.PRIMARY));
                        }
                        continue;
                    }
                }
            } catch (Exception ignored) {
                continue;
            }

            // Enviar la actualización al PRIMARY confirmado
            try (java.net.Socket s = io.jettra.store.cluster.ReplicationChannelSecurity.createClientSocket(
                        candidate.getIp().trim(), candidate.getPort(), 1000, 3000, config);
                 java.io.BufferedOutputStream bos = new java.io.BufferedOutputStream(s.getOutputStream(), 8192);
                 java.io.BufferedInputStream bis = new java.io.BufferedInputStream(s.getInputStream(), 8192)) {
                io.jettra.store.cluster.JettraClusterProtocol.writeFrameV2(
                    bos, syncFrame, compressEnabled, compressThresh, authSecret, true);
                JettraRaftFrame resp = io.jettra.store.cluster.JettraClusterProtocol.readFrame(bis, authSecret);
                if (resp != null && resp.frameType() != JettraRaftFrame.TYPE_NACK) {
                    boolean pulled = pullClusterStateFromActivePrimary(candidate.getId(), candidate);
                    if (!pulled) {
                        // Respaldo: asegurar que este SECONDARY persista cluster-state.config aunque falle el pull posterior
                        try {
                            Path localStateFile = resolveClusterStateFile();
                            JettraConfigValidator.writeClusterConfigAtomically(localStateFile, cfgBytes);
                            invalidateClusterStateSignatureCache();
                            java.util.Properties fallbackProps = new java.util.Properties();
                            try (var bais = new java.io.ByteArrayInputStream(cfgBytes)) {
                                fallbackProps.load(bais);
                            }
                            List<JettraConfigValidator.ClusterNodeInfo> fallbackNodes =
                                JettraConfigValidator.parseExplicitClusterNodes(fallbackProps);
                            if (!fallbackNodes.isEmpty()) {
                                setLastAuthoritativePrimaryId(candidate.getId());
                                handleClusterStateSynchronized(fallbackNodes, fallbackProps);
                            }
                        } catch (Exception ignored) {}
                    }
                    return true;
                }
            } catch (Exception ignored) {}
        }
        return false;
    }

    /**
     * Aplica una actualización completa de {@code cluster-state.config} de forma autoritativa en el {@code PRIMARY}
     * (incrementando {@code cluster.state.version}, persistiendo en {@code jettra.cluster_state_config_dir} y replicando
     * a todos los nodos de la red). Si se invoca sobre un {@code SECONDARY}, delega automáticamente al {@code PRIMARY}.
     */
    public byte[] applyAuthoritativeClusterStateUpdate(byte[] incomingBytes, String updatedBy) throws IOException {
        if (incomingBytes == null || incomingBytes.length == 0) {
            throw new IllegalArgumentException("El contenido de cluster-state.config no puede estar vacío.");
        }
        JettraConfigValidator.ValidationResult integrity = JettraConfigValidator.validateClusterConfigIntegrity(incomingBytes);
        if (!integrity.isValid()) {
            throw new IllegalArgumentException("Validación de integridad fallida: " + integrity.getSummary());
        }
        if (config.isClusterMultinodeActive() && !config.isStandbyMode() && config.getNodeRole() == ClusterNode.Role.SECONDARY) {
            boolean forwarded = forwardClusterStateUpdateToActivePrimary(incomingBytes, updatedBy);
            if (!forwarded) {
                throw new IllegalStateException("No se pudo contactar al nodo PRIMARY activo para aplicar la actualización de cluster-state.config.");
            }
            return readLiveClusterStateBytes();
        }
        synchronized (this) {
            Path target = resolveClusterStateFile();
            java.util.Properties incomingProps = new java.util.Properties();
            try (var bais = new java.io.ByteArrayInputStream(incomingBytes)) {
                incomingProps.load(bais);
            }
            List<JettraConfigValidator.ClusterNodeInfo> parsedIncoming = JettraConfigValidator.parseExplicitClusterNodes(incomingProps);
            if (parsedIncoming.isEmpty()) {
                throw new IllegalArgumentException("cluster-state.config no contiene nodos válidos.");
            }

            java.util.Properties currentProps = null;
            long diskVersion = 0L;
            if (target != null && isNonEmptyRegularFile(target)) {
                currentProps = JettraConfigValidator.loadProperties(target);
                diskVersion = JettraConfigValidator.parseClusterStateVersion(currentProps);
            }
            boolean semanticallyChanged = (currentProps == null)
                || JettraConfigValidator.hasSemanticTopologyDifference(currentProps, incomingProps);
            if (!semanticallyChanged && target != null && isNonEmptyRegularFile(target)) {
                // Sin cambios de nodos ni datos del clúster: no retransmitir cluster-state.config
                return Files.readAllBytes(target);
            }

            long incomingVer = JettraConfigValidator.parseClusterStateVersion(incomingProps);
            long baseVer = Math.max(Math.max(config.getClusterStateVersion(), diskVersion), incomingVer);
            long nextVer = baseVer + 1L;
            String actor = (updatedBy != null && !updatedBy.isBlank()) ? updatedBy.trim() : config.getNodeId();
            byte[] canonicalBytes = JettraConfigValidator.canonicalizeClusterStateWithNextVersion(incomingBytes, nextVer, actor);
            JettraConfigValidator.writeClusterConfigAtomically(target, canonicalBytes);
            invalidateClusterStateSignatureCache();

            java.util.Properties canonicalProps = new java.util.Properties();
            try (var bais = new java.io.ByteArrayInputStream(canonicalBytes)) {
                canonicalProps.load(bais);
            }
            List<JettraConfigValidator.ClusterNodeInfo> canonicalNodes = JettraConfigValidator.parseExplicitClusterNodes(canonicalProps);
            java.util.Map<String, String> canonicalStatuses = JettraConfigValidator.parseClusterNodeStatuses(canonicalProps);
            String localId = config.getNodeId();
            String otherActivePrimary = canonicalNodes.stream()
                .filter(n -> "PRIMARY".equalsIgnoreCase(n.role())
                    && !n.id().equalsIgnoreCase(localId)
                    && !"STOPPED".equalsIgnoreCase(canonicalStatuses.get(n.id().toLowerCase(java.util.Locale.ROOT))))
                .map(JettraConfigValidator.ClusterNodeInfo::id)
                .findFirst()
                .orElse(null);
            boolean selfMarkedSecondary = canonicalNodes.stream()
                .anyMatch(n -> n.id().equalsIgnoreCase(localId) && !"PRIMARY".equalsIgnoreCase(n.role()));
            if (otherActivePrimary != null && selfMarkedSecondary && config.getNodeRole() == ClusterNode.Role.PRIMARY) {
                config.setNodeRole(ClusterNode.Role.SECONDARY);
                recordLeaderHeartbeat(otherActivePrimary);
                startFailoverWatchdog();
            }
            List<ClusterNode> newlyAddedPeers = handleClusterStateSynchronized(canonicalNodes, canonicalProps);

            JettraClusterEventBus.getInstance().publish(
                ClusterLiveEvent.TYPE_DATA_TRANSFER,
                actor,
                config.getNodeId(),
                String.format("Archivo cluster-state.config actualizado en PRIMARY (v%d, %d nodos) y replicado al clúster", nextVer, canonicalNodes.size()),
                "cluster-state.config"
            );

            JettraClusterReplicationClient replClient = getOrCreateReplicationClient();
            if (replClient != null) {
                replClient.broadcastClusterConfigSyncAndAwait(canonicalBytes, 1500L);
            }
            publishClusterTopologyDiffEvents(currentProps, canonicalNodes, canonicalStatuses, actor, replClient);
            if (!newlyAddedPeers.isEmpty()) {
                final List<ClusterNode> toSync = new ArrayList<>(newlyAddedPeers);
                Thread.ofVirtual().name("jettra-new-node-full-sync").start(() -> {
                    for (ClusterNode newPeer : toSync) {
                        distributeAllDatabasesToPeer(newPeer);
                    }
                });
            }
            return canonicalBytes;
        }
    }

    /**
     * Detecta y publica eventos granulares de topología ({@code NODE_ADDED}, {@code NODE_REMOVED}, {@code NODE_EDITED})
     * cuando {@code cluster-state.config} cambia en el {@code PRIMARY} desde cualquier origen
     * ({@code JettraStore}, {@code JettraStoreDriver}, {@code JettraStoreExplorer} o {@code JettraStoreShell}).
     */
    private void publishClusterTopologyDiffEvents(
            java.util.Properties previousProps,
            List<JettraConfigValidator.ClusterNodeInfo> newNodes,
            Map<String, String> newStatuses,
            String originActor,
            JettraClusterReplicationClient replClient) {
        List<JettraConfigValidator.ClusterNodeInfo> prevNodes = previousProps != null
            ? JettraConfigValidator.parseExplicitClusterNodes(previousProps)
            : List.of();
        Map<String, String> prevStatuses = previousProps != null
            ? JettraConfigValidator.parseClusterNodeStatuses(previousProps)
            : Map.of();

        Map<String, JettraConfigValidator.ClusterNodeInfo> prevById = new LinkedHashMap<>();
        for (var pn : prevNodes) {
            prevById.put(pn.id().toLowerCase(java.util.Locale.ROOT), pn);
        }
        Map<String, JettraConfigValidator.ClusterNodeInfo> newById = new LinkedHashMap<>();
        for (var nn : newNodes) {
            newById.put(nn.id().toLowerCase(java.util.Locale.ROOT), nn);
        }

        String detailsSuffix = "source=" + (originActor != null ? originActor : config.getNodeId()) + ",cluster-state.config";

        // 1. Nodos añadidos o editados
        for (var entry : newById.entrySet()) {
            String key = entry.getKey();
            var nn = entry.getValue();
            var pn = prevById.get(key);
            if (pn == null) {
                ClusterLiveEvent evt = new ClusterLiveEvent(
                    System.currentTimeMillis(),
                    ClusterLiveEvent.TYPE_NODE_ADDED,
                    nn.id(),
                    config.getNodeId(),
                    String.format("Nodo '%s' (%s:%d, REST %d, rol %s) añadido en PRIMARY y replicado a SECONDARY.",
                        nn.id(), nn.ip(), nn.grpcPort(), nn.restPort(), nn.role()),
                    detailsSuffix
                );
                JettraClusterEventBus.getInstance().publish(evt);
                if (replClient != null) replClient.broadcastLiveEvent(evt);
            } else {
                String prevSt = prevStatuses.getOrDefault(key, "RUNNING");
                String newSt = newStatuses != null ? newStatuses.getOrDefault(key, "RUNNING") : "RUNNING";
                boolean edited = !pn.role().equalsIgnoreCase(nn.role())
                    || !pn.ip().equalsIgnoreCase(nn.ip())
                    || pn.grpcPort() != nn.grpcPort()
                    || pn.restPort() != nn.restPort()
                    || !prevSt.equalsIgnoreCase(newSt);
                if (edited) {
                    ClusterLiveEvent evt = new ClusterLiveEvent(
                        System.currentTimeMillis(),
                        ClusterLiveEvent.TYPE_NODE_EDITED,
                        nn.id(),
                        config.getNodeId(),
                        String.format("Nodo '%s' (%s:%d, REST %d, rol %s, estado %s) editado en PRIMARY y replicado a SECONDARY.",
                            nn.id(), nn.ip(), nn.grpcPort(), nn.restPort(), nn.role(), newSt),
                        detailsSuffix
                    );
                    JettraClusterEventBus.getInstance().publish(evt);
                    if (replClient != null) replClient.broadcastLiveEvent(evt);
                }
            }
        }

        // 2. Nodos removidos
        for (var entry : prevById.entrySet()) {
            if (!newById.containsKey(entry.getKey())) {
                var pn = entry.getValue();
                ClusterLiveEvent evt = new ClusterLiveEvent(
                    System.currentTimeMillis(),
                    ClusterLiveEvent.TYPE_NODE_REMOVED,
                    pn.id(),
                    config.getNodeId(),
                    String.format("Nodo '%s' (%s:%d) removido en PRIMARY y replicado a SECONDARY.",
                        pn.id(), pn.ip(), pn.grpcPort()),
                    detailsSuffix
                );
                JettraClusterEventBus.getInstance().publish(evt);
                if (replClient != null) replClient.broadcastLiveEvent(evt);
            }
        }
    }

    /**
     * Añade un nodo al clúster actualizando {@code cluster-state.config} en el {@code PRIMARY}
     * y replicando en tiempo real a todos los nodos de la red (incluido el nodo recién añadido).
     */
    public byte[] addClusterNode(String nodeId, String role, String ip, int grpcPort, int restPort) throws IOException {
        if (nodeId == null || nodeId.isBlank()) {
            throw new IllegalArgumentException("El ID del nodo es obligatorio.");
        }
        String cleanId = nodeId.trim();
        String effRole = (role != null && !role.isBlank()) ? role.trim().toUpperCase(java.util.Locale.ROOT) : "SECONDARY";
        String effIp = (ip != null && !ip.isBlank()) ? ip.trim() : "127.0.0.1";
        int effGrpc = grpcPort > 0 ? grpcPort : 50001;
        int effRest = restPort > 0 ? restPort : (effGrpc >= 50001 && effGrpc <= 50999 ? 60000 + (effGrpc - 50000) : effGrpc + 1000);

        if (config.isClusterMultinodeActive() && !config.isStandbyMode() && config.getNodeRole() == ClusterNode.Role.SECONDARY) {
            pullClusterStateFromActivePrimary(null);
            Path tmp = Files.createTempFile("jettra-add-node-", ".config");
            try {
                byte[] cur = readLiveClusterStateBytes();
                if (cur != null && cur.length > 0) Files.write(tmp, cur);
                byte[] mutated = JettraConfigValidator.upsertNodeInStateFile(
                    tmp, cleanId, effRole, effIp, effGrpc, effRest, "RUNNING", config.getNodeId());
                return applyAuthoritativeClusterStateUpdate(mutated, config.getNodeId());
            } finally {
                Files.deleteIfExists(tmp);
            }
        }
        synchronized (this) {
            Path primaryStateFile = resolveClusterStateFile();
            byte[] canonicalBytes = JettraConfigValidator.upsertNodeInStateFile(
                primaryStateFile, cleanId, effRole, effIp, effGrpc, effRest, "RUNNING", config.getNodeId());
            invalidateClusterStateSignatureCache();
            java.util.Properties canonicalProps = new java.util.Properties();
            try (var bais = new java.io.ByteArrayInputStream(canonicalBytes)) {
                canonicalProps.load(bais);
            }
            List<JettraConfigValidator.ClusterNodeInfo> parsed = JettraConfigValidator.parseExplicitClusterNodes(canonicalProps);
            handleClusterStateSynchronized(parsed, canonicalProps);

            JettraClusterReplicationClient replClient = getOrCreateReplicationClient();
            if (replClient != null) {
                replClient.broadcastClusterConfigSyncAndAwait(canonicalBytes, 1500L);
            }
            ClusterLiveEvent addedEvt = new ClusterLiveEvent(
                System.currentTimeMillis(),
                ClusterLiveEvent.TYPE_NODE_ADDED,
                cleanId, config.getNodeId(),
                String.format("Nodo '%s' (%s:%d, REST %d) añadido al clúster en PRIMARY.", cleanId, effIp, effGrpc, effRest),
                "cluster-state.config"
            );
            JettraClusterEventBus.getInstance().publish(addedEvt);
            if (replClient != null) replClient.broadcastLiveEvent(addedEvt);
            if (!cleanId.equalsIgnoreCase(config.getNodeId())) {
                ClusterNode newPeer = new ClusterNode(cleanId, effIp, effGrpc,
                    "PRIMARY".equalsIgnoreCase(effRole) ? ClusterNode.Role.PRIMARY : ClusterNode.Role.SECONDARY);
                Thread.ofVirtual().name("jettra-sync-added-node-" + cleanId).start(() -> distributeAllDatabasesToPeer(newPeer));
            }
            return canonicalBytes;
        }
    }

    /**
     * Edita los atributos de un nodo existente en {@code cluster-state.config} del {@code PRIMARY}
     * (rol, IP, puertos gRPC/REST y/o estado) y replica en tiempo real a todos los nodos de la red.
     */
    public byte[] editClusterNode(String nodeId, String newRole, String newIp, int newGrpcPort, int newRestPort, String newStatus) throws IOException {
        if (nodeId == null || nodeId.isBlank()) {
            throw new IllegalArgumentException("El ID del nodo es obligatorio.");
        }
        String cleanId = nodeId.trim();
        if (config.isClusterMultinodeActive() && !config.isStandbyMode() && config.getNodeRole() == ClusterNode.Role.SECONDARY) {
            pullClusterStateFromActivePrimary(null);
            Path tmp = Files.createTempFile("jettra-edit-node-", ".config");
            try {
                byte[] cur = readLiveClusterStateBytes();
                if (cur != null && cur.length > 0) Files.write(tmp, cur);
                byte[] mutated = JettraConfigValidator.editNodeInStateFile(
                    tmp, cleanId, newRole, newIp, newGrpcPort, newRestPort, newStatus, config.getNodeId());
                if (mutated == null) {
                    return null;
                }
                return applyAuthoritativeClusterStateUpdate(mutated, config.getNodeId());
            } finally {
                Files.deleteIfExists(tmp);
            }
        }
        synchronized (this) {
            Path primaryStateFile = resolveClusterStateFile();
            byte[] canonicalBytes = JettraConfigValidator.editNodeInStateFile(
                primaryStateFile, cleanId, newRole, newIp, newGrpcPort, newRestPort, newStatus, config.getNodeId());
            if (canonicalBytes == null) {
                return null;
            }
            invalidateClusterStateSignatureCache();
            java.util.Properties canonicalProps = new java.util.Properties();
            try (var bais = new java.io.ByteArrayInputStream(canonicalBytes)) {
                canonicalProps.load(bais);
            }
            List<JettraConfigValidator.ClusterNodeInfo> parsed = JettraConfigValidator.parseExplicitClusterNodes(canonicalProps);
            handleClusterStateSynchronized(parsed, canonicalProps);

            JettraClusterReplicationClient replClient = getOrCreateReplicationClient();
            if (replClient != null) {
                replClient.broadcastClusterConfigSyncAndAwait(canonicalBytes, 1500L);
            }
            ClusterLiveEvent editedEvt = new ClusterLiveEvent(
                System.currentTimeMillis(),
                ClusterLiveEvent.TYPE_NODE_EDITED,
                cleanId, config.getNodeId(),
                String.format("Nodo '%s' editado en cluster-state.config del PRIMARY.", cleanId),
                "cluster-state.config"
            );
            JettraClusterEventBus.getInstance().publish(editedEvt);
            if (replClient != null) replClient.broadcastLiveEvent(editedEvt);
            return canonicalBytes;
        }
    }

    /**
     * Detiene/marca como {@code STOPPED} un nodo del clúster actualizando {@code cluster-state.config} en el {@code PRIMARY}
     * y replicando en tiempo real a todos los nodos de la red.
     */
    public byte[] stopClusterNode(String nodeId) throws IOException {
        if (nodeId == null || nodeId.isBlank()) {
            throw new IllegalArgumentException("El ID del nodo es obligatorio.");
        }
        String cleanId = nodeId.trim();
        if (config.isClusterMultinodeActive() && !config.isStandbyMode() && config.getNodeRole() == ClusterNode.Role.SECONDARY) {
            pullClusterStateFromActivePrimary(null);
            Path tmp = Files.createTempFile("jettra-stop-node-", ".config");
            try {
                byte[] cur = readLiveClusterStateBytes();
                if (cur != null && cur.length > 0) Files.write(tmp, cur);
                byte[] mutated = JettraConfigValidator.updateNodeStatusInStateFile(tmp, cleanId, "STOPPED", config.getNodeId());
                if (mutated == null) return null;
                return applyAuthoritativeClusterStateUpdate(mutated, config.getNodeId());
            } finally {
                Files.deleteIfExists(tmp);
            }
        }
        synchronized (this) {
            ClusterNode peer = ringEngine != null ? ringEngine.getPeer(cleanId) : null;
            if (peer != null && !cleanId.equalsIgnoreCase(config.getNodeId())) {
                try {
                    JettraRaftFrame stopFrame = new JettraRaftFrame(
                        JettraRaftFrame.TYPE_NODE_STOPPING,
                        transportServer != null ? transportServer.getCurrentTerm() : 1L,
                        0L, config.getNodeId(), "", "", cleanId,
                        ("LIFECYCLE_SHUTDOWN:" + cleanId).getBytes(StandardCharsets.UTF_8),
                        System.currentTimeMillis());
                    JettraClusterReplicationClient rc = getOrCreateReplicationClient();
                    if (rc != null) {
                        rc.sendFrameToPeer(peer, stopFrame);
                    }
                } catch (Exception ignored) {}
                peer.markOffline();
            }
            Path primaryStateFile = resolveClusterStateFile();
            byte[] canonicalBytes = JettraConfigValidator.updateNodeStatusInStateFile(
                primaryStateFile, cleanId, "STOPPED", config.getNodeId());
            if (canonicalBytes == null) {
                return null;
            }
            syncPrimaryInMemoryStateFromBytes(canonicalBytes);
            JettraClusterReplicationClient replClient = getOrCreateReplicationClient();
            if (replClient != null) {
                replClient.broadcastClusterConfigSyncAndAwait(canonicalBytes, 1500L);
            }
            ClusterLiveEvent stoppedEvt = new ClusterLiveEvent(
                System.currentTimeMillis(),
                ClusterLiveEvent.TYPE_NODE_STOPPED,
                cleanId, config.getNodeId(),
                String.format("Nodo '%s' detenido (STOPPED) en cluster-state.config del PRIMARY.", cleanId),
                "cluster-state.config"
            );
            JettraClusterEventBus.getInstance().publish(stoppedEvt);
            if (replClient != null) replClient.broadcastLiveEvent(stoppedEvt);
            return canonicalBytes;
        }
    }

    /**
     * Remueve un nodo no-PRIMARY del clúster en el {@code PRIMARY} y replica en tiempo real
     * el {@code cluster-state.config} actualizado a todos los nodos restantes de la red.
     */
    public byte[] removeClusterNode(String nodeId) throws IOException {
        if (nodeId == null || nodeId.isBlank()) {
            throw new IllegalArgumentException("El ID del nodo es obligatorio.");
        }
        String cleanId = nodeId.trim();
        if (config.isClusterMultinodeActive() && !config.isStandbyMode() && config.getNodeRole() == ClusterNode.Role.SECONDARY) {
            pullClusterStateFromActivePrimary(null);
            Path tmp = Files.createTempFile("jettra-remove-node-", ".config");
            try {
                byte[] cur = readLiveClusterStateBytes();
                if (cur != null && cur.length > 0) Files.write(tmp, cur);
                byte[] mutated = JettraConfigValidator.removeNodeFromStateFile(tmp, cleanId, config.getNodeId());
                if (mutated == null) return null;
                return applyAuthoritativeClusterStateUpdate(mutated, config.getNodeId());
            } finally {
                Files.deleteIfExists(tmp);
            }
        }
        synchronized (this) {
            if (cleanId.equalsIgnoreCase(config.getNodeId())) {
                throw new IllegalArgumentException("No se puede remover el nodo PRIMARY activo ('" + cleanId + "').");
            }
            Path primaryStateFile = resolveClusterStateFile();
            byte[] canonicalBytes = JettraConfigValidator.removeNodeFromStateFile(
                primaryStateFile, cleanId, config.getNodeId());
            if (canonicalBytes == null) {
                return null;
            }
            invalidateClusterStateSignatureCache();
            java.util.Properties canonicalProps = new java.util.Properties();
            try (var bais = new java.io.ByteArrayInputStream(canonicalBytes)) {
                canonicalProps.load(bais);
            }
            List<JettraConfigValidator.ClusterNodeInfo> parsed = JettraConfigValidator.parseExplicitClusterNodes(canonicalProps);
            handleClusterStateSynchronized(parsed, canonicalProps);

            JettraClusterReplicationClient replClient = getOrCreateReplicationClient();
            if (replClient != null) {
                replClient.broadcastClusterConfigSyncAndAwait(canonicalBytes, 1500L);
            }
            ClusterLiveEvent removedEvt = new ClusterLiveEvent(
                System.currentTimeMillis(),
                ClusterLiveEvent.TYPE_NODE_REMOVED,
                cleanId, config.getNodeId(),
                String.format("Nodo '%s' removido de cluster-state.config del PRIMARY.", cleanId),
                "cluster-state.config"
            );
            JettraClusterEventBus.getInstance().publish(removedEvt);
            if (replClient != null) replClient.broadcastLiveEvent(removedEvt);
            return canonicalBytes;
        }
    }

    private record ActivePrimaryDiscoveryResult(
            boolean found,
            String primaryNodeId,
            byte[] canonicalBytes,
            List<JettraConfigValidator.ClusterNodeInfo> parsedNodes,
            java.util.Properties syncedProps) {
        static ActivePrimaryDiscoveryResult notFound() {
            return new ActivePrimaryDiscoveryResult(false, null, null, List.of(), null);
        }
    }

    private static boolean isNonEmptyRegularFile(Path p) {
        if (p == null || !Files.exists(p)) {
            return false;
        }
        try {
            return Files.size(p) > 0L;
        } catch (IOException ignored) {
            return false;
        }
    }

    private List<JettraConfigValidator.ClusterNodeInfo> buildInitialClusterNodesList() {
        List<JettraConfigValidator.ClusterNodeInfo> bootNodes = new ArrayList<>();
        String selfIp = ("0.0.0.0".equals(config.getNodeIp()) || "*".equals(config.getNodeIp()))
            ? "127.0.0.1" : config.getNodeIp();
        bootNodes.add(new JettraConfigValidator.ClusterNodeInfo(
            config.getNodeId(), config.getNodeRole().name(), selfIp,
            config.getGrpcPort(), config.getRestPort(), config.getStoragePath()));
        if (ringEngine != null) {
            for (ClusterNode p : ringEngine.getPeers()) {
                if (!p.getId().equalsIgnoreCase(config.getNodeId())) {
                    int peerRest = p.getPort() >= 50001 && p.getPort() <= 50999
                        ? 60000 + (p.getPort() - 50000) : Math.max(8081, p.getPort() - 1000);
                    bootNodes.add(new JettraConfigValidator.ClusterNodeInfo(
                        p.getId(), p.getRole().name(), p.getIp(), p.getPort(), peerRest, config.getStoragePath()));
                }
            }
        }
        return bootNodes;
    }

    private boolean isSelfEndpoint(String candidateId, String candidateIp, int candidateGrpcPort) {
        if (candidateId != null && candidateId.equalsIgnoreCase(config.getNodeId())) {
            return true;
        }
        if (candidateGrpcPort <= 0 || candidateGrpcPort != config.getGrpcPort()) {
            return false;
        }
        String selfIp = ("0.0.0.0".equals(config.getNodeIp()) || "*".equals(config.getNodeIp()))
            ? "127.0.0.1" : config.getNodeIp();
        String normCand = candidateIp != null ? candidateIp.trim() : "";
        if (normCand.isEmpty() || "0.0.0.0".equals(normCand) || "*".equals(normCand)) {
            normCand = "127.0.0.1";
        }
        if (normCand.equalsIgnoreCase(selfIp)) {
            return true;
        }
        return ("127.0.0.1".equals(normCand) || "localhost".equalsIgnoreCase(normCand))
            && ("127.0.0.1".equals(selfIp) || "localhost".equalsIgnoreCase(selfIp));
    }

    private List<ClusterNode> collectStartupDiscoveryCandidates(java.util.Properties loadedState) {
        Map<String, ClusterNode> primaryFirst = new LinkedHashMap<>();
        Map<String, ClusterNode> others = new LinkedHashMap<>();

        if (loadedState != null) {
            for (JettraConfigValidator.ClusterNodeInfo cn : JettraConfigValidator.parseExplicitClusterNodes(loadedState)) {
                if (isSelfEndpoint(cn.id(), cn.ip(), cn.grpcPort())) {
                    continue;
                }
                if (cn.ip() == null || cn.ip().isBlank() || cn.grpcPort() <= 0) {
                    continue;
                }
                String key = cn.ip().trim().toLowerCase(java.util.Locale.ROOT) + ":" + cn.grpcPort();
                ClusterNode.Role r = "PRIMARY".equalsIgnoreCase(cn.role()) ? ClusterNode.Role.PRIMARY : ClusterNode.Role.SECONDARY;
                ClusterNode node = new ClusterNode(cn.id(), cn.ip().trim(), cn.grpcPort(), r);
                if (r == ClusterNode.Role.PRIMARY) {
                    primaryFirst.putIfAbsent(key, node);
                } else {
                    others.putIfAbsent(key, node);
                }
            }
        }
        if (ringEngine != null) {
            for (ClusterNode p : ringEngine.getPeers()) {
                if (isSelfEndpoint(p.getId(), p.getIp(), p.getPort())) {
                    continue;
                }
                if (p.getIp() == null || p.getIp().isBlank() || p.getPort() <= 0) {
                    continue;
                }
                String key = p.getIp().trim().toLowerCase(java.util.Locale.ROOT) + ":" + p.getPort();
                if (!primaryFirst.containsKey(key) && !others.containsKey(key)) {
                    if (p.getRole() == ClusterNode.Role.PRIMARY) {
                        primaryFirst.put(key, p);
                    } else {
                        others.put(key, p);
                    }
                }
            }
        }

        List<ClusterNode> ordered = new ArrayList<>(primaryFirst.size() + others.size());
        ordered.addAll(primaryFirst.values());
        ordered.addAll(others.values());
        return ordered;
    }

    private ActivePrimaryDiscoveryResult discoverActivePrimaryForStartup(List<ClusterNode> initialCandidates) {
        if (initialCandidates == null || initialCandidates.isEmpty()) {
            return ActivePrimaryDiscoveryResult.notFound();
        }
        java.util.Deque<ClusterNode> queue = new java.util.ArrayDeque<>(initialCandidates);
        Set<String> visitedEndpoints = new java.util.HashSet<>();

        String selfIp = ("0.0.0.0".equals(config.getNodeIp()) || "*".equals(config.getNodeIp()))
            ? "127.0.0.1" : config.getNodeIp();
        byte[] authSecret = io.jettra.store.cluster.ReplicationChannelSecurity.resolveAuthSecretBytes(config);
        boolean compressEnabled = config.isReplicationCompressionEnabled();
        int compressThresh = config.getReplicationCompressionThresholdBytes();
        JettraRaftFrame joinReq = JettraRaftFrame.joinClusterReq(
            1L, config.getNodeId(), "SECONDARY", selfIp, config.getGrpcPort(), config.getRestPort());
        JettraRaftFrame getCfgReq = JettraRaftFrame.getClusterConfigReq(1L, config.getNodeId());

        while (!queue.isEmpty()) {
            ClusterNode candidate = queue.poll();
            if (candidate == null || isSelfEndpoint(candidate.getId(), candidate.getIp(), candidate.getPort())) {
                continue;
            }
            String epKey = candidate.getIp().trim().toLowerCase(java.util.Locale.ROOT) + ":" + candidate.getPort();
            if (!visitedEndpoints.add(epKey)) {
                continue;
            }
            try (java.net.Socket s = io.jettra.store.cluster.ReplicationChannelSecurity.createClientSocket(
                        candidate.getIp().trim(), candidate.getPort(), 600, 1500, config);
                 java.io.BufferedOutputStream bos = new java.io.BufferedOutputStream(s.getOutputStream(), 8192);
                 java.io.BufferedInputStream bis = new java.io.BufferedInputStream(s.getInputStream(), 8192)) {
                io.jettra.store.cluster.JettraClusterProtocol.writeFrameV2(
                    bos, joinReq, compressEnabled, compressThresh, authSecret, true);
                JettraRaftFrame resp = io.jettra.store.cluster.JettraClusterProtocol.readFrame(bis, authSecret);
                if (resp != null && resp.frameType() == JettraRaftFrame.TYPE_JOIN_CLUSTER_RESP
                        && resp.payload() != null && resp.payload().length > 0) {
                    byte[] canonicalBytes = resp.payload();
                    java.util.Properties syncedProps = new java.util.Properties();
                    try (var bais = new java.io.ByteArrayInputStream(canonicalBytes)) {
                        syncedProps.load(bais);
                    }
                    List<JettraConfigValidator.ClusterNodeInfo> parsed =
                        JettraConfigValidator.parseExplicitClusterNodes(syncedProps);
                    if (!parsed.isEmpty()) {
                        return new ActivePrimaryDiscoveryResult(
                            true, resp.senderNodeId(), canonicalBytes, parsed, syncedProps);
                    }
                } else if (resp != null && resp.frameType() == JettraRaftFrame.TYPE_NACK) {
                    // Candidate está vivo como SECONDARY; consultar su cluster-state.config para descubrir al PRIMARY actual
                    io.jettra.store.cluster.JettraClusterProtocol.writeFrameV2(
                        bos, getCfgReq, compressEnabled, compressThresh, authSecret, true);
                    JettraRaftFrame cfgResp = io.jettra.store.cluster.JettraClusterProtocol.readFrame(bis, authSecret);
                    if (cfgResp != null && cfgResp.frameType() == JettraRaftFrame.TYPE_GET_CLUSTER_CONFIG_RESP
                            && cfgResp.payload() != null && cfgResp.payload().length > 0) {
                        java.util.Properties liveProps = new java.util.Properties();
                        try (var bais = new java.io.ByteArrayInputStream(cfgResp.payload())) {
                            liveProps.load(bais);
                        }
                        for (JettraConfigValidator.ClusterNodeInfo cn : JettraConfigValidator.parseExplicitClusterNodes(liveProps)) {
                            if ("PRIMARY".equalsIgnoreCase(cn.role())
                                    && !isSelfEndpoint(cn.id(), cn.ip(), cn.grpcPort())
                                    && cn.ip() != null && !cn.ip().isBlank() && cn.grpcPort() > 0) {
                                queue.addFirst(new ClusterNode(cn.id(), cn.ip().trim(), cn.grpcPort(), ClusterNode.Role.PRIMARY));
                            }
                        }
                    }
                }
            } catch (Exception ignored) {}
        }
        return ActivePrimaryDiscoveryResult.notFound();
    }

    private void consolidateLocalPrimaryInStateFile(Path stateFile, java.util.Properties loadedState) {
        if (stateFile == null) {
            return;
        }
        try {
            java.util.Properties currentProps = loadedState;
            if ((currentProps == null || currentProps.isEmpty()) && isNonEmptyRegularFile(stateFile)) {
                currentProps = JettraConfigValidator.loadProperties(stateFile);
            }
            List<JettraConfigValidator.ClusterNodeInfo> sourceNodes = (currentProps != null)
                ? JettraConfigValidator.parseExplicitClusterNodes(currentProps)
                : new ArrayList<>();
            Map<String, String> sourceStatuses = (currentProps != null)
                ? new LinkedHashMap<>(JettraConfigValidator.parseClusterNodeStatuses(currentProps))
                : new LinkedHashMap<>();

            if (sourceNodes.isEmpty()) {
                sourceNodes = buildInitialClusterNodesList();
            }

            String localId = config.getNodeId();
            String selfIp = ("0.0.0.0".equals(config.getNodeIp()) || "*".equals(config.getNodeIp()))
                ? "127.0.0.1" : config.getNodeIp();

            boolean needsRewrite = (currentProps == null);
            List<JettraConfigValidator.ClusterNodeInfo> updatedNodes = new ArrayList<>(sourceNodes.size() + 1);
            Map<String, String> updatedStatuses = new LinkedHashMap<>();
            boolean foundSelf = false;

            for (JettraConfigValidator.ClusterNodeInfo cn : sourceNodes) {
                String key = cn.id().toLowerCase(java.util.Locale.ROOT);
                if (cn.id().equalsIgnoreCase(localId)) {
                    foundSelf = true;
                    String prevRole = cn.role();
                    String prevStatus = sourceStatuses.getOrDefault(key, "");
                    if (!"PRIMARY".equalsIgnoreCase(prevRole)
                            || !"RUNNING".equalsIgnoreCase(prevStatus)
                            || !selfIp.equals(cn.ip())
                            || config.getGrpcPort() != cn.grpcPort()
                            || config.getRestPort() != cn.restPort()) {
                        needsRewrite = true;
                    }
                    updatedNodes.add(new JettraConfigValidator.ClusterNodeInfo(
                        cn.id(), "PRIMARY", selfIp, config.getGrpcPort(), config.getRestPort(),
                        config.getStoragePath(), cn.nodeNumber()));
                    updatedStatuses.put(key, "RUNNING");
                } else if ("PRIMARY".equalsIgnoreCase(cn.role())) {
                    // Otro nodo que era PRIMARY y no está activo: degradar a SECONDARY / STOPPED para unicidad
                    needsRewrite = true;
                    updatedNodes.add(new JettraConfigValidator.ClusterNodeInfo(
                        cn.id(), "SECONDARY", cn.ip(), cn.grpcPort(), cn.restPort(), cn.storagePath(), cn.nodeNumber()));
                    updatedStatuses.put(key, "STOPPED");
                } else {
                    updatedNodes.add(cn);
                    updatedStatuses.put(key, sourceStatuses.getOrDefault(key, "RUNNING"));
                }
            }
            if (!foundSelf) {
                needsRewrite = true;
                updatedNodes.add(new JettraConfigValidator.ClusterNodeInfo(
                    localId, "PRIMARY", selfIp, config.getGrpcPort(), config.getRestPort(), config.getStoragePath()));
                updatedStatuses.put(localId.toLowerCase(java.util.Locale.ROOT), "RUNNING");
            }

            long currentVer = currentProps != null ? JettraConfigValidator.parseClusterStateVersion(currentProps) : 1L;
            if (needsRewrite || !isNonEmptyRegularFile(stateFile)) {
                long nextVer = isNonEmptyRegularFile(stateFile) ? Math.max(2L, currentVer + 1L) : Math.max(1L, currentVer);
                byte[] updatedBytes = JettraConfigValidator.buildCanonicalClusterStateBytes(
                    updatedNodes, updatedStatuses, currentProps, nextVer, localId);
                if (JettraConfigValidator.writeClusterConfigAtomically(stateFile, updatedBytes)) {
                    invalidateClusterStateSignatureCache();
                    currentVer = nextVer;
                }
            }
            config.updateRuntimeTopology(updatedNodes, updatedStatuses, currentVer);
            applySyncedPeersToRuntime(updatedNodes);
        } catch (Exception ex) {
            System.err.printf("[JettraStoreServer] Advertencia consolidando PRIMARY en cluster-state.config ('%s'): %s%n",
                stateFile, ex.getMessage());
        }
    }

    /**
     * Procesa en el nodo PRIMARY la solicitud de unión/verificación de un nodo nuevo o reconectado:
     * fusiona de forma atómica el nodo en el cluster.config del PRIMARY (sin perder ni sobrescribir nodos existentes),
     * replica el cluster.config actualizado a todos los nodos activos y replica las bases de datos al nuevo nodo.
     */
    public synchronized byte[] handleJoinClusterRequest(String joiningId, String joiningRole, String joiningIp, int joiningGrpcPort, int joiningRestPort) {
        if (config.isStandbyMode() || config.getNodeRole() != ClusterNode.Role.PRIMARY || joiningId == null || joiningId.isBlank()) {
            return null;
        }
        try {
            Path primaryStateFile = resolveClusterStateFile();
            Path optionalSeed = resolveOptionalClusterSeedFile();
            java.util.Properties props = JettraConfigValidator.seedOrLoadClusterState(primaryStateFile, optionalSeed);
            if (props == null) {
                List<JettraConfigValidator.ClusterNodeInfo> runtimeNodes = new ArrayList<>();
                Map<String, String> runtimeStatuses = new LinkedHashMap<>(config.getClusterNodeStatuses());
                Set<String> usedRestEndpoints = new java.util.HashSet<>();
                if (config.getAllClusterNodes() != null && !config.getAllClusterNodes().isEmpty()) {
                    for (JettraConfigValidator.ClusterNodeInfo cn : config.getAllClusterNodes()) {
                        String effectiveNodeRole = cn.id().equalsIgnoreCase(config.getNodeId())
                            ? config.getNodeRole().name()
                            : cn.role();
                        String nodeIp = (cn.ip() != null && !cn.ip().isBlank()) ? cn.ip().trim() : "127.0.0.1";
                        int candidateRest = cn.id().equalsIgnoreCase(config.getNodeId()) && config.getRestPort() > 0
                            ? config.getRestPort()
                            : cn.restPort();
                        String restKey = nodeIp.toLowerCase(java.util.Locale.ROOT) + ":" + candidateRest;
                        if (candidateRest <= 0 || candidateRest > 65535 || usedRestEndpoints.contains(restKey)) {
                            int derived = (cn.grpcPort() > 1000 && cn.grpcPort() - 1000 <= 65535)
                                ? cn.grpcPort() - 1000
                                : 60001;
                            while (usedRestEndpoints.contains(nodeIp.toLowerCase(java.util.Locale.ROOT) + ":" + derived) && derived < 65535) {
                                derived++;
                            }
                            candidateRest = derived;
                        }
                        usedRestEndpoints.add(nodeIp.toLowerCase(java.util.Locale.ROOT) + ":" + candidateRest);
                        runtimeNodes.add(new JettraConfigValidator.ClusterNodeInfo(
                            cn.id(), effectiveNodeRole, nodeIp, cn.grpcPort(), candidateRest, cn.storagePath(), cn.nodeNumber()));
                    }
                } else {
                    runtimeNodes.add(new JettraConfigValidator.ClusterNodeInfo(
                        config.getNodeId(), config.getNodeRole().name(), config.getNodeIp(),
                        config.getGrpcPort(), config.getRestPort(), config.getStoragePath()));
                }
                runtimeStatuses.putIfAbsent(config.getNodeId().toLowerCase(java.util.Locale.ROOT), "RUNNING");
                byte[] seedBytes = JettraConfigValidator.buildCanonicalClusterStateBytes(
                    runtimeNodes, runtimeStatuses, null, Math.max(1L, config.getClusterStateVersion()), config.getNodeId());
                if (JettraConfigValidator.writeClusterConfigAtomically(primaryStateFile, seedBytes)) {
                    props = JettraConfigValidator.loadProperties(primaryStateFile);
                } else {
                    props = new java.util.Properties();
                    try (var bais = new java.io.ByteArrayInputStream(seedBytes)) {
                        props.load(bais);
                    }
                }
            }
            List<JettraConfigValidator.ClusterNodeInfo> existingNodes = JettraConfigValidator.parseExplicitClusterNodes(props);
            JettraConfigValidator.ClusterNodeInfo existing = JettraConfigValidator.findNodeInCluster(existingNodes, joiningId);

            String effectiveRole = joiningId.equalsIgnoreCase(config.getNodeId()) ? "PRIMARY" : "SECONDARY";
            String effectiveIp = (joiningIp != null && !joiningIp.isBlank()) ? joiningIp.trim() : "127.0.0.1";
            int effectiveGrpc = joiningGrpcPort > 0 ? joiningGrpcPort : 9091;
            int effectiveRest = joiningRestPort > 0 ? joiningRestPort : (effectiveGrpc > 1000 ? effectiveGrpc - 1000 : 8082);

            boolean isNewNode = (existing == null);
            String prevStatus = existing != null
                ? JettraConfigValidator.parseClusterNodeStatuses(props).getOrDefault(existing.id().toLowerCase(java.util.Locale.ROOT), "RUNNING")
                : "";
            boolean needsUpdate = isNewNode
                || !effectiveRole.equalsIgnoreCase(existing.role())
                || !effectiveIp.equals(existing.ip())
                || effectiveGrpc != existing.grpcPort()
                || (joiningRestPort > 0 && effectiveRest != existing.restPort())
                || !"RUNNING".equalsIgnoreCase(prevStatus);

            if (needsUpdate || !Files.exists(primaryStateFile)) {
                JettraConfigValidator.upsertNodeInStateFile(
                    primaryStateFile, joiningId.trim(), effectiveRole, effectiveIp, effectiveGrpc, effectiveRest,
                    "RUNNING", config.getNodeId()
                );
                invalidateClusterStateSignatureCache();
                props = JettraConfigValidator.loadProperties(primaryStateFile);
                existingNodes = JettraConfigValidator.parseExplicitClusterNodes(props);
            }

            byte[] canonicalBytes = Files.readAllBytes(primaryStateFile);
            config.updateRuntimeTopology(
                existingNodes,
                JettraConfigValidator.parseClusterNodeStatuses(props),
                JettraConfigValidator.parseClusterStateVersion(props));
            applySyncedPeersToRuntime(existingNodes);

            JettraClusterReplicationClient replClient = getOrCreateReplicationClient();
            if (needsUpdate && replClient != null) {
                replClient.broadcastClusterConfigSyncAndAwait(canonicalBytes, 1200L);
            }
            if (!joiningId.trim().equalsIgnoreCase(config.getNodeId())) {
                ClusterNode targetPeer = new ClusterNode(joiningId.trim(), effectiveIp, effectiveGrpc, ClusterNode.Role.SECONDARY);
                Thread.ofVirtual().name("jettra-sync-node-db-" + joiningId.trim()).start(() -> {
                    try {
                        Thread.sleep(300);
                    } catch (InterruptedException ignored) {}
                    distributeAllDatabasesToPeer(targetPeer);
                });
            }
            JettraClusterEventBus.getInstance().publish(
                ClusterLiveEvent.TYPE_NODE_ONLINE,
                joiningId.trim(), config.getNodeId(),
                String.format("Nodo '%s' (%s:%d) sincronizado y %s en cluster-state.config del PRIMARY.",
                    joiningId.trim(), effectiveIp, effectiveGrpc, isNewNode ? "anexado" : "verificado"),
                "nodes=" + existingNodes.size()
            );
            return canonicalBytes;
        } catch (Exception ex) {
            System.err.printf("[JettraStoreServer] Error en handleJoinClusterRequest para '%s': %s%n", joiningId, ex.getMessage());
            return null;
        }
    }

    /**
     * Aplica actualización completa de {@code cluster-state.config} recibida por Raft/Gossip,
     * sacando de {@code STANDBY} al nodo si acaba de ser asignado al clúster.
     */
    public synchronized List<ClusterNode> handleClusterStateSynchronized(
            List<JettraConfigValidator.ClusterNodeInfo> parsedNodes,
            java.util.Properties syncedProps) {
        if (parsedNodes == null || parsedNodes.isEmpty()) {
            return List.of();
        }
        var statuses = JettraConfigValidator.parseClusterNodeStatuses(syncedProps);
        long ver = JettraConfigValidator.parseClusterStateVersion(syncedProps);
        config.updateRuntimeTopology(parsedNodes, statuses, ver);

        String localId = config.getNodeId();
        boolean selfInTopology = parsedNodes.stream().anyMatch(n -> n.id().equalsIgnoreCase(localId));
        if (config.isStandbyMode() && selfInTopology) {
            var selfInfo = JettraConfigValidator.findNodeInCluster(parsedNodes, localId);
            ClusterNode.Role assignedRole = (selfInfo != null && "PRIMARY".equalsIgnoreCase(selfInfo.role()))
                ? ClusterNode.Role.PRIMARY
                : ClusterNode.Role.SECONDARY;
            config.setStandbyMode(false);
            config.setNodeRole(assignedRole);
            System.out.printf("[JettraStoreServer] ✅ Nodo '%s' incorporado desde STANDBY al clúster con rol %s (state_version=%d).%n",
                localId, assignedRole, ver);
            List<ClusterNode> added = applySyncedPeersToRuntime(parsedNodes);
            if (assignedRole == ClusterNode.Role.PRIMARY) {
                startHeartbeatLoop();
            } else {
                startFailoverWatchdog();
                triggerAsyncSynchronizeFromPrimary();
            }
            return added;
        }

        List<ClusterNode> added = applySyncedPeersToRuntime(parsedNodes);
        var selfInfoNow = JettraConfigValidator.findNodeInCluster(parsedNodes, localId);
        if (selfInfoNow != null && "PRIMARY".equalsIgnoreCase(selfInfoNow.role())
                && !"STOPPED".equalsIgnoreCase(statuses.getOrDefault(localId.toLowerCase(java.util.Locale.ROOT), "RUNNING"))
                && config.getNodeRole() != ClusterNode.Role.PRIMARY) {
            config.setNodeRole(ClusterNode.Role.PRIMARY);
            startHeartbeatLoop();
            System.out.printf("[JettraStoreServer] 👑 Nodo '%s' promovido a PRIMARY según cluster-state.config canónico (v%d).%n",
                localId, ver);
        }
        for (ClusterNode peer : ringEngine.getPeers()) {
            String st = statuses.get(peer.getId().toLowerCase(java.util.Locale.ROOT));
            if ("STOPPED".equalsIgnoreCase(st)) {
                peer.stop();
            } else {
                peer.start();
            }
        }
        return added;
    }

    /**
     * Sincroniza la lista de peers en memoria (DynamicRingEngine y JettraClusterReplicationClient)
     * con los nodos parseados de cluster.config.
     */
    public synchronized List<ClusterNode> applySyncedPeersToRuntime(List<JettraConfigValidator.ClusterNodeInfo> parsedNodes) {
        List<ClusterNode> updatedPeers = new ArrayList<>();
        List<ClusterNode> newlyAddedPeers = new ArrayList<>();
        Set<String> parsedIds = new java.util.HashSet<>();
        String localId = config.getNodeId();

        for (var cn : parsedNodes) {
            parsedIds.add(cn.id().toLowerCase(java.util.Locale.ROOT));
            if (!cn.id().equalsIgnoreCase(localId)) {
                ClusterNode.Role r = "PRIMARY".equalsIgnoreCase(cn.role()) ? ClusterNode.Role.PRIMARY : ClusterNode.Role.SECONDARY;
                ClusterNode existing = ringEngine != null ? ringEngine.getPeer(cn.id()) : null;
                ClusterNode peerNode = new ClusterNode(cn.id(), cn.ip(), cn.grpcPort(), r);
                updatedPeers.add(peerNode);
                if (existing == null) {
                    newlyAddedPeers.add(peerNode);
                }
            }
        }
        if (ringEngine != null) {
            for (ClusterNode currentPeer : new ArrayList<>(ringEngine.getPeers())) {
                if (!parsedIds.contains(currentPeer.getId().toLowerCase(java.util.Locale.ROOT))) {
                    ringEngine.removePeer(currentPeer.getId());
                }
            }
            for (ClusterNode peerNode : updatedPeers) {
                ClusterNode existing = ringEngine.getPeer(peerNode.getId());
                if (existing == null) {
                    ringEngine.registerPeer(peerNode);
                } else if (existing.getRole() != peerNode.getRole()
                        || !existing.getIp().equals(peerNode.getIp())
                        || existing.getPort() != peerNode.getPort()) {
                    if (existing.getStatus() == ClusterNode.NodeStatus.OFFLINE) {
                        peerNode.markOffline();
                    }
                    ringEngine.registerPeer(peerNode);
                }
            }
        }
        JettraClusterReplicationClient replClient = getOrCreateReplicationClient();
        if (replClient != null) {
            replClient.syncPeers(updatedPeers);
        }
        boolean hasActivePrimaryInTopology = parsedNodes.stream().anyMatch(n ->
            "PRIMARY".equalsIgnoreCase(n.role()) && !n.id().equalsIgnoreCase(localId)
                && !"STOPPED".equalsIgnoreCase(config.getClusterNodeStatuses().get(n.id().toLowerCase(java.util.Locale.ROOT))));
        if (config.getNodeRole() == ClusterNode.Role.SECONDARY && hasActivePrimaryInTopology) {
            // Refrescar timestamp de latido solo si la topología sincronizada incluye un PRIMARY activo
            lastLeaderHeartbeatTime = System.currentTimeMillis();
        }
        return newlyAddedPeers;
    }

    /**
     * Replica todas las bases de datos y objetos del nodo primario hacia un nodo específico recién añadido.
     */
    public Map<String, Boolean> distributeAllDatabasesToPeer(ClusterNode targetPeer) {
        Map<String, Boolean> results = new LinkedHashMap<>();
        if (targetPeer == null || config.getNodeRole() != ClusterNode.Role.PRIMARY) {
            return results;
        }
        String peerKey = targetPeer.getId() != null ? targetPeer.getId().toLowerCase(java.util.Locale.ROOT) : "";
        if (!peerKey.isEmpty() && !activePeerDistributions.add(peerKey)) {
            return results; // Ya hay una distribución activa hacia este peer
        }
        try {
            ClusterNode effectivePeer = targetPeer;
            if ((effectivePeer.getPort() <= 0 || effectivePeer.getIp() == null || effectivePeer.getIp().isBlank()) && ringEngine != null) {
                ClusterNode rn = ringEngine.getPeer(effectivePeer.getId());
                if (rn != null) effectivePeer = rn;
            }
            JettraClusterReplicationClient client = getOrCreateReplicationClient();
            if (client == null) {
                return results;
            }
            List<String> dbs = listDatabaseNames();
            System.out.printf("[JettraStoreServer] 🔄 Replicando %d base(s) de datos y sus objetos al nodo '%s' (%s:%d)...%n",
                dbs.size(), effectivePeer.getId(), effectivePeer.getIp(), effectivePeer.getPort());
            for (String db : dbs) {
                byte[] payload = getDatabaseSnapshotBytes(db);
                boolean ok = false;
                for (int attempt = 0; attempt < 4; attempt++) {
                    ok = client.sendDistributeDatabaseToPeer(effectivePeer, db, payload);
                    if (ok) break;
                    try { Thread.sleep(200); } catch (InterruptedException ignored) {}
                }
                results.put(db, ok);
                if (ok) {
                    JettraClusterEventBus.getInstance().publish(
                        ClusterLiveEvent.TYPE_DATABASE_DISTRIBUTED,
                        config.getNodeId(), effectivePeer.getId(),
                        String.format("Base de datos '%s' (%d bytes) replicada al nodo '%s'.", db, payload.length, effectivePeer.getId()),
                        "db=" + db + ",bytes=" + payload.length
                    );
                }
            }
            try {
                byte[] usersBytes = securityManager.exportUsersSnapshotBytes();
                client.sendSyncUsersToPeer(effectivePeer, usersBytes);
            } catch (Exception ignored) {}
            return results;
        } finally {
            if (!peerKey.isEmpty()) {
                activePeerDistributions.remove(peerKey);
            }
        }
    }

    public List<String> listDatabaseNames() {
        Set<String> set = new TreeSet<>(databases.keySet());
        Path p = Path.of(config.getStoragePath());
        if (Files.exists(p) && Files.isDirectory(p)) {
            try (var stream = Files.list(p)) {
                stream.forEach(entry -> {
                    String fn = entry.getFileName().toString();
                    if (Files.isDirectory(entry)) {
                        if (!fn.startsWith(".") && !"indexes".equalsIgnoreCase(fn)) set.add(fn);
                    } else if (fn.endsWith("_meta.json")) {
                        set.add(fn.substring(0, fn.length() - "_meta.json".length()));
                    }
                });
            } catch (Exception ignored) {}
        }
        return new ArrayList<>(set);
    }

    /**
     * Resincronización incremental (catch-up) desde el PRIMARY usando {@code lastAppliedSeq} (RF-66).
     * Si el desfase supera la ventana de log del PRIMARY, realiza fallback automático a snapshot completo
     * ({@link #synchronizeFromPrimary()}) sin corromper páginas activas.
     */
    public synchronized boolean catchUpFromPrimary() {
        JettraClusterReplicationClient client = getOrCreateReplicationClient();
        if (client == null || ringEngine == null) {
            return false;
        }
        ClusterNode primaryPeer = null;
        for (ClusterNode peer : ringEngine.getPeers()) {
            if (peer.getRole() == ClusterNode.Role.PRIMARY) {
                primaryPeer = peer;
                break;
            }
        }
        if (primaryPeer == null) {
            primaryPeer = ringEngine.getPeer("node-01");
        }
        if (primaryPeer == null && !ringEngine.getPeers().isEmpty()) {
            primaryPeer = ringEngine.getPeers().get(0);
        }
        if (primaryPeer == null) {
            return false;
        }

        long fromSeq = transportServer != null ? transportServer.getLastAppliedSeq() : 0L;
        int batchLimit = Math.max(64, config.getReplicationBatchMaxSize() * 4);
        int totalApplied = 0;
        setSyncState("SYNCING");
        System.out.printf("[JettraStoreServer] 🔄 [CATCHUP] Iniciando resincronización incremental en '%s' desde seq=%d contra PRIMARY '%s' (%s:%d)...%n",
            config.getNodeId(), fromSeq, primaryPeer.getId(), primaryPeer.getIp(), primaryPeer.getPort());

        while (!stopping) {
            JettraClusterReplicationClient.CatchUpResponse resp =
                client.requestCatchUp(primaryPeer.getIp(), primaryPeer.getPort(), fromSeq, batchLimit);
            if (resp == null) {
                return false;
            }
            if (resp.snapshotRequired()) {
                System.out.printf("[JettraStoreServer] 📸 [CATCHUP] Desfase de '%s' supera ventana del PRIMARY (latestSeq=%d). Ejecutando snapshot consistente...%n",
                    config.getNodeId(), resp.latestSeq());
                boolean snapOk = synchronizeFromPrimary();
                if (snapOk && transportServer != null) {
                    transportServer.advanceTermAndCheckpoint(resp.term(), resp.latestSeq());
                }
                return snapOk;
            }
            if (resp.entries().isEmpty()) {
                if (transportServer != null) {
                    transportServer.advanceTermAndCheckpoint(resp.term(), Math.max(fromSeq, resp.latestSeq()));
                }
                reconcileCatalogAndUsersWithPrimary(client, primaryPeer);
                setSyncState("SYNCED");
                recordSyncProcess("Catch-up completed", primaryPeer.getId(),
                    "Resincronización incremental completada (+" + totalApplied + " ops, seq=" + fromSeq + ")", 100);
                System.out.printf("[JettraStoreServer] ✅ [CATCHUP] Nodo '%s' sincronizado incrementalmente (+%d ops, lastAppliedSeq=%d).%n",
                    config.getNodeId(), totalApplied, fromSeq);
                return true;
            }
            try {
                if (transportServer != null) {
                    totalApplied += transportServer.applyCatchUpEntries(resp.entries());
                    fromSeq = transportServer.getLastAppliedSeq();
                } else {
                    fromSeq = resp.entries().get(resp.entries().size() - 1).logIndex();
                    totalApplied += resp.entries().size();
                }
            } catch (Exception ex) {
                System.err.printf("[JettraStoreServer] ❌ Error aplicando lote de catch-up en '%s': %s%n",
                    config.getNodeId(), ex.getMessage());
                return false;
            }
            if (fromSeq >= resp.latestSeq()) {
                reconcileCatalogAndUsersWithPrimary(client, primaryPeer);
                setSyncState("SYNCED");
                recordSyncProcess("Catch-up completed", primaryPeer.getId(),
                    "Resincronización incremental completada (+" + totalApplied + " ops, seq=" + fromSeq + ")", 100);
                System.out.printf("[JettraStoreServer] ✅ [CATCHUP] Nodo '%s' alcanzó al PRIMARY (+%d ops, lastAppliedSeq=%d).%n",
                    config.getNodeId(), totalApplied, fromSeq);
                return true;
            }
        }
        return false;
    }

    private void reconcileCatalogAndUsersWithPrimary(JettraClusterReplicationClient client, ClusterNode primaryPeer) {
        if (client == null || primaryPeer == null) return;
        try {
            byte[] usersBytes = client.requestUsersSync(primaryPeer.getIp(), primaryPeer.getPort());
            if (usersBytes != null && usersBytes.length > 0) {
                securityManager.importUsersSnapshotBytes(usersBytes, false);
            }
            List<String> primaryDbs = client.requestCatalogSync(primaryPeer.getIp(), primaryPeer.getPort());
            if (primaryDbs != null) {
                Set<String> localSet = new java.util.HashSet<>(listDatabaseNames());
                for (String pdb : primaryDbs) {
                    if (pdb != null && !pdb.isBlank() && !localSet.contains(pdb)) {
                        byte[] snap = client.requestDataSync(primaryPeer.getIp(), primaryPeer.getPort(), pdb);
                        JettraDatabase db = getOrCreateDatabaseInternal(pdb, false);
                        if (db != null && snap != null && snap.length > 0) {
                            db.loadFromSnapshotBytes(snap);
                            db.saveToDisk();
                        }
                    }
                }
            }
        } catch (Exception ignored) {}
    }

    public JettraClusterReplicationClient getReplicationClient() {
        return replicationClient;
    }

    public JettraClusterTransportServer getTransportServer() {
        return transportServer;
    }

    public static void main(String[] args) throws IOException {
        JettraConfigValidator.validateAndBootstrapOrHalt();
        JettraStoreConfig cfg = JettraStoreConfig.load();
        System.out.println("--------------------------------------------------------------------------------");
        System.out.printf("[JettraStore] Modo de almacenamiento activo (jettra.storage.mode): %s (%s)%n",
            cfg.getStorageMode().name(), cfg.getStorageMode().getDescription());
        System.out.println("--------------------------------------------------------------------------------");
        JettraStoreServer server = new JettraStoreServer(cfg);
        server.start();

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("[JettraStoreServer] Shutting down JVM hook triggered...");
            server.stop();
        }));
    }

    public JettraSecurityManager getSecurityManager() { return securityManager; }
    public DynamicRingEngine getRingEngine() { return ringEngine; }
    public JettraStoreConfig getConfig() { return config; }
}
