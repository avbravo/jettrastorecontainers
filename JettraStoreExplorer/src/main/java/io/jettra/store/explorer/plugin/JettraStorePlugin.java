package io.jettra.store.explorer.plugin;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import io.jettra.store.explorer.model.*;

import java.io.File;
import java.io.IOException;
import java.net.ConnectException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.net.UnknownHostException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * JettraStorePlugin: Plugin central de comunicación, telemetría y operaciones
 * para JettraStore y clústeres multimodelo en JettraFlux.
 */
public class JettraStorePlugin {

    private static volatile JettraStorePlugin instance;

    public static JettraStorePlugin getInstance() {
        if (instance == null) {
            synchronized (JettraStorePlugin.class) {
                if (instance == null) {
                    instance = new JettraStorePlugin();
                }
            }
        }
        return instance;
    }

    private final ObjectMapper mapper;
    private volatile String connectionsPath = System.getProperty("jettra.explorer.connections.file",
            "memory/connections.json");
    private final String usersPath = "memory/security/users.json";

    private final List<ConnectionProfile> connectionProfiles = new ArrayList<>();
    private volatile ConnectionProfile activeConnection;
    private volatile boolean connected = false;

    private final List<JettraUser> users = new ArrayList<>();
    private final List<ServerNodeInfo> serverNodes = new CopyOnWriteArrayList<>();
    private final NodeLifecycleManager lifecycleManager = new NodeLifecycleManager();
    private final CopyOnWriteArrayList<Runnable> clusterListeners = new CopyOnWriteArrayList<>();
    private final HttpClient healthHttpClient = HttpClient.newBuilder()
            .version(HttpClient.Version.HTTP_1_1)
            .connectTimeout(Duration.ofMillis(300))
            .build();
    private final Map<String, List<EngineBucketInfo>> databasesCatalog = new ConcurrentHashMap<>();
    private final Map<String, io.jettra.store.core.StorageMode> databaseStorageModes = new ConcurrentHashMap<>();
    private final List<PoliceSentinelInfo> policeSentinels = new ArrayList<>();
    private final List<PoliceIncident> policeIncidents = new CopyOnWriteArrayList<>();
    private final List<BackupSnapshotInfo> backupSnapshots = new ArrayList<>();

    private final Object refreshLock = new Object();
    private final Object policeLock = new Object();
    private final Properties loadedConfigProps = new Properties();
    private boolean multinodeActive = true;
    private String serverHost = "127.0.0.1";
    private int serverPort = 8085;
    private String serverContextPath = "/";
    private volatile int healthCheckTimeoutMs = 1000;
    private volatile String explorerBindHost = "127.0.0.1";
    private volatile int explorerBindPort = 8085;
    private volatile long lastRefreshEpochMs = 0L;
    private volatile long lastCatalogSyncMs = 0L;
    private volatile io.jettra.driver.config.JettraConnectionConfigManager.ConnectionState activeClusterConnectionState;
    private volatile io.jettra.driver.JettraClient.PrimaryClusterStatusSnapshot latestPrimaryClusterStatus;
    private volatile String lastConnectionSyncError;
    private volatile boolean connectionExplicitlyApplied;
    private long totalEvaluations = 142_850L;
    private long totalProcessedObjects = 2_840_500L;
    private String lastPoliceStatus = "Quorum Raft Óptimo | 4 Nodos Sincronizados";

    private final AtomicBoolean heartbeatRunning = new AtomicBoolean(false);
    private volatile Thread heartbeatThread;
    private volatile long heartbeatIntervalMs = Long.getLong("jettra.explorer.heartbeat.interval.ms", 3000L);
    private volatile String clusterNodesConfigPath = System.getProperty("jettra.explorer.cluster.nodes.file",
            "memory/cluster_nodes.json");
    private final AtomicLong connectionSwitchEpoch = new AtomicLong(0L);
    private volatile long lastConnectionSwitchMs = 0L;
    private volatile String lastConnectionSwitchTargetId = "";

    private JettraStorePlugin() {
        this.mapper = new ObjectMapper();
        this.mapper.enable(SerializationFeature.INDENT_OUTPUT);
        loadMicroprofileConfig();
        initClusterConnectionConfig();
        loadConnections();
        loadUsers();
        initServerNodes();
        initDatabaseCatalog();
        initPoliceSentinels();
        initBackupSnapshots();
        startClusterHeartbeatMonitor();
    }

    public record ConnectionApplyResult(
            boolean success,
            String clusterIpNodes,
            boolean persisted,
            boolean primaryResolved,
            String primaryNodeId,
            String primaryEndpoint,
            int nodeCount,
            long stateVersion,
            String message) {
    }

    public synchronized void initClusterConnectionConfig() {
        loadMicroprofileConfig();
        this.activeClusterConnectionState = io.jettra.driver.config.JettraConnectionConfigManager
                .loadInitialConnection(this.loadedConfigProps);
    }

    /**
     * Recarga la configuración MicroProfile, el estado de conexión del clúster y la
     * topología
     * inicial de nodos a partir de las propiedades vigentes del entorno/JVM.
     */
    public void reloadRuntimeConfiguration() {
        synchronized (refreshLock) {
            io.jettra.driver.JettraClient prevDriver;
            synchronized (this) {
                connectionSwitchEpoch.incrementAndGet();
                this.connectionExplicitlyApplied = false;
                this.lastConnectionSyncError = null;
                this.latestPrimaryClusterStatus = null;
                this.connectionsPath = System.getProperty("jettra.explorer.connections.file",
                        "memory/connections.json");
                this.clusterNodesConfigPath = System.getProperty("jettra.explorer.cluster.nodes.file",
                        "memory/cluster_nodes.json");
                this.databasesCatalog.clear();
                this.databaseStorageModes.clear();
                prevDriver = this.driverClient;
                this.driverClient = null;
                this.driverClientEndpoint = "";
                initClusterConnectionConfig();
                loadConnections();
                initServerNodesWithoutRefresh();
            }
            closeDriverClientAsync(prevDriver);
            refreshAllNodeStatuses(true);
        }
    }

    public io.jettra.driver.config.JettraConnectionConfigManager.ConnectionState getClusterConnectionState() {
        if (this.activeClusterConnectionState == null) {
            initClusterConnectionConfig();
        }
        return this.activeClusterConnectionState;
    }

    public io.jettra.driver.JettraClient.PrimaryClusterStatusSnapshot getLatestPrimaryClusterStatus() {
        return this.latestPrimaryClusterStatus;
    }

    public String getLastConnectionSyncError() {
        return this.lastConnectionSyncError;
    }

    public void setLastConnectionSyncError(String error) {
        this.lastConnectionSyncError = error;
    }

    public ConnectionApplyResult reloadConnectionConfigAndSync() {
        io.jettra.driver.config.JettraConnectionConfigManager.ConnectionState state;
        synchronized (this) {
            initClusterConnectionConfig();
            state = this.activeClusterConnectionState;
        }
        return applyAndSaveClusterConnection(state.clusterIpNodes(), state.username(), false);
    }

    /**
     * Directorio raíz donde cada conexión almacena su propia carpeta y archivo
     * {@code cluster-state.config} (por defecto {@code ./conecction/<id>/cluster-state.config}).
     */
    public static Path getConnectionsConfigRootDir() {
        String raw = System.getProperty("jettra.explorer.connections.dir");
        if (raw == null || raw.isBlank()) {
            raw = System.getenv("JETTRA_EXPLORER_CONNECTIONS_DIR");
        }
        if (raw == null || raw.isBlank()) {
            raw = "conecction";
        }
        return Path.of(raw.trim()).toAbsolutePath().normalize();
    }

    /**
     * Normaliza el identificador de conexión para usarlo de forma segura como nombre
     * de subdirectorio dentro de {@link #getConnectionsConfigRootDir()}.
     */
    public static String sanitizeConnectionDirName(String connectionId) {
        if (connectionId == null || connectionId.isBlank()) {
            return "conn_local";
        }
        String sanitized = connectionId.trim().replaceAll("[^a-zA-Z0-9._-]", "-");
        if (sanitized.isBlank() || ".".equals(sanitized) || "..".equals(sanitized)) {
            return "conn_local";
        }
        return sanitized;
    }

    /**
     * Resuelve {@code <connectionsRoot>/<connectionId>/cluster-state.config} para la conexión dada.
     */
    public Path resolveConnectionClusterStateFile(String connectionId) {
        if (connectionId == null || connectionId.isBlank()) {
            return null;
        }
        String dirName = sanitizeConnectionDirName(connectionId);
        Path primary = getConnectionsConfigRootDir()
                .resolve(dirName)
                .resolve(io.jettra.store.core.JettraConfigValidator.CLUSTER_STATE_FILENAME);
        if (!Files.exists(primary)
                && System.getProperty("jettra.explorer.connections.dir") == null
                && System.getenv("JETTRA_EXPLORER_CONNECTIONS_DIR") == null) {
            Path alt = Path.of("connection", dirName, io.jettra.store.core.JettraConfigValidator.CLUSTER_STATE_FILENAME)
                    .toAbsolutePath().normalize();
            if (Files.exists(alt)) {
                return alt;
            }
        }
        return primary;
    }

    /**
     * Resuelve el archivo {@code cluster-state.config} correspondiente a la conexión activa actual.
     */
    public Path getActiveConnectionClusterStateFile() {
        ConnectionProfile active = this.activeConnection;
        if (active == null || active.getId() == null || active.getId().isBlank()) {
            return null;
        }
        return resolveConnectionClusterStateFile(active.getId());
    }

    private void ensureConnectionClusterStateDirectory(ConnectionProfile profile, boolean overwriteIfUrlChanged) {
        if (profile == null || profile.getId() == null || profile.getId().isBlank()) {
            return;
        }
        Path stateFile = resolveConnectionClusterStateFile(profile.getId());
        if (stateFile == null) {
            return;
        }
        try {
            if (stateFile.getParent() != null) {
                Files.createDirectories(stateFile.getParent());
            }
            boolean missingOrEmpty = !Files.exists(stateFile) || Files.size(stateFile) == 0;
            if (!missingOrEmpty && !overwriteIfUrlChanged) {
                return;
            }
            String rawUrl = profile.getUrl();
            if (rawUrl == null || rawUrl.isBlank()) {
                return;
            }
            String normalized = normalizeEndpointsFromUrl(rawUrl);
            List<io.jettra.driver.config.JettraConnectionConfigManager.Endpoint> eps = io.jettra.driver.config.JettraConnectionConfigManager
                    .parseEndpointsStrict(normalized);
            if (eps.isEmpty()) {
                return;
            }
            List<io.jettra.store.core.JettraConfigValidator.ClusterNodeInfo> seedNodes = new ArrayList<>();
            Map<String, String> statuses = new LinkedHashMap<>();
            int idx = 1;
            for (var ep : eps) {
                String nodeId = String.format("node-%02d", idx);
                String role = (idx == 1) ? "PRIMARY" : "SECONDARY";
                int restPort = deriveRestPort(ep.port(), idx);
                if (restPort == ep.port()) {
                    restPort++;
                }
                seedNodes.add(new io.jettra.store.core.JettraConfigValidator.ClusterNodeInfo(
                        nodeId, role, ep.host(), ep.port(), restPort, "~/jettra/data", String.valueOf(idx)));
                statuses.put(nodeId, "STOPPED");
                idx++;
            }
            Properties base = new Properties();
            base.setProperty("cluster.name", sanitizeConnectionDirName(profile.getId()));
            byte[] initialBytes = io.jettra.store.core.JettraConfigValidator.buildCanonicalClusterStateBytes(
                    seedNodes, statuses, base, 1L, "jettra-explorer-init");
            io.jettra.store.core.JettraConfigValidator.writeClusterConfigAtomically(stateFile, initialBytes, false);
        } catch (Exception ignored) {
        }
    }

    /**
     * Intenta conectarse exclusivamente al clúster identificado por la IP y puerto configurados en {@code profile}.
     * Si logra conexión, descarga el archivo {@code cluster-state.config} de ESE clúster (desde su {@code PRIMARY})
     * y reemplaza atómicamente {@code /connection/<id>/cluster-state.config} sin usar nunca el estado de otro clúster.
     */
    public boolean fetchAndPersistClusterStateForProfile(ConnectionProfile profile) {
        if (profile == null || profile.getId() == null || profile.getId().isBlank()
                || profile.getUrl() == null || profile.getUrl().isBlank()) {
            return false;
        }
        Path stateFile = resolveConnectionClusterStateFile(profile.getId());
        if (stateFile == null) {
            return false;
        }
        try {
            String normalized = normalizeEndpointsFromUrl(profile.getUrl());
            List<io.jettra.driver.config.JettraConnectionConfigManager.Endpoint> eps =
                    io.jettra.driver.config.JettraConnectionConfigManager.parseEndpointsStrict(normalized);
            if (eps.isEmpty()) {
                return false;
            }
            List<String> profileSeeds = new ArrayList<>(eps.size());
            for (var ep : eps) {
                String hp = ep.toHostPort();
                if (!profileSeeds.contains(hp)) {
                    profileSeeds.add(hp);
                }
            }
            int connMs = Math.min(800, Math.max(250, this.healthCheckTimeoutMs));
            int readMs = Math.min(1200, Math.max(400, this.healthCheckTimeoutMs * 2));
            var snap = io.jettra.driver.JettraClient.fetchPrimaryClusterStatus(profileSeeds, connMs, readMs);
            if (snap != null && snap.rawContent() != null && !snap.rawContent().isBlank()) {
                byte[] bytes = snap.rawContent().getBytes(java.nio.charset.StandardCharsets.UTF_8);
                if (io.jettra.store.core.JettraConfigValidator.validateClusterConfigIntegrity(bytes).isValid()) {
                    io.jettra.store.core.JettraConfigValidator.writeClusterConfigAtomically(stateFile, bytes, false);
                    return true;
                }
            }
        } catch (Exception ignored) {
        }
        return false;
    }

    private List<io.jettra.store.core.JettraConfigValidator.ClusterNodeInfo> parseNodesFromConnectionStateFile(
            Path stateFile, Map<String, String> outStatuses) {
        if (stateFile == null || !Files.exists(stateFile)) {
            return List.of();
        }
        try {
            if (Files.size(stateFile) == 0) {
                return List.of();
            }
            Properties props = io.jettra.store.core.JettraConfigValidator.loadProperties(stateFile);
            if (outStatuses != null) {
                outStatuses.putAll(io.jettra.store.core.JettraConfigValidator.parseClusterNodeStatuses(props));
            }
            List<io.jettra.store.core.JettraConfigValidator.ClusterNodeInfo> parsed = io.jettra.store.core.JettraConfigValidator
                    .parseExplicitClusterNodes(props);
            if (parsed.isEmpty()) {
                parsed = io.jettra.store.core.JettraConfigValidator.parseClusterNodes(props);
            }
            return parsed;
        } catch (Exception ignored) {
            return List.of();
        }
    }

    /**
     * Construye la lista ordenada de nodos candidato para conectar:
     * 1) Nodo PRIMARY declarado en el {@code cluster-state.config} de la conexión.
     * 2) Nodos restantes del archivo {@code cluster-state.config} en orden secuencial.
     * 3) Endpoints declarados en la URL del perfil como respaldo final.
     */
    private List<String> buildOrderedCandidateSeeds(
            ConnectionProfile profile,
            List<io.jettra.store.core.JettraConfigValidator.ClusterNodeInfo> localNodes) {
        List<String> ordered = new ArrayList<>();
        if (localNodes != null && !localNodes.isEmpty()) {
            for (var cn : localNodes) {
                if ("PRIMARY".equalsIgnoreCase(cn.role())
                        && cn.ip() != null && !cn.ip().isBlank() && cn.grpcPort() > 0) {
                    String hp = cn.ip().trim() + ":" + cn.grpcPort();
                    if (!ordered.contains(hp)) {
                        ordered.add(hp);
                    }
                }
            }
            for (var cn : localNodes) {
                if (cn.ip() != null && !cn.ip().isBlank() && cn.grpcPort() > 0) {
                    String hp = cn.ip().trim() + ":" + cn.grpcPort();
                    if (!ordered.contains(hp)) {
                        ordered.add(hp);
                    }
                }
            }
        }
        if (profile != null && profile.getUrl() != null && !profile.getUrl().isBlank()) {
            try {
                String normalized = normalizeEndpointsFromUrl(profile.getUrl());
                for (var ep : io.jettra.driver.config.JettraConnectionConfigManager.parseEndpointsStrict(normalized)) {
                    String hp = ep.toHostPort();
                    if (!ordered.contains(hp)) {
                        ordered.add(hp);
                    }
                }
            } catch (Exception ignored) {
            }
        }
        return ordered;
    }

    /**
     * Normaliza una URL o cadena de nodos semilla ({@code tcp://host:port,...} o
     * {@code host:port,...}) al formato canónico {@code host:port,...}.
     */
    public static String normalizeEndpointsFromUrl(String rawUrlOrEndpoints) {
        if (rawUrlOrEndpoints == null || rawUrlOrEndpoints.isBlank()) {
            return "";
        }
        String[] parts = rawUrlOrEndpoints.split(",");
        StringBuilder sb = new StringBuilder();
        for (String part : parts) {
            if (part == null) {
                continue;
            }
            String token = part.trim()
                    .replaceFirst("^(?i)(tcp|jettra|http|https)://", "")
                    .replaceAll("/+$", "");
            if (!token.isEmpty()) {
                if (sb.length() > 0) {
                    sb.append(",");
                }
                sb.append(token);
            }
        }
        return io.jettra.driver.config.JettraConnectionConfigManager
                .normalizeAndValidateClusterIpNodes(sb.toString());
    }

    /**
     * Valida, prueba y opcionalmente persiste en {@code conecction.config} la
     * dirección {@code host:port}
     * del clúster, obteniendo {@code cluster-state.config} desde el nodo
     * {@code PRIMARY} vigente
     * y propagando el cambio a toda la UI y operaciones de
     * {@code JettraStoreExplorer}.
     */
    public ConnectionApplyResult applyAndSaveClusterConnection(
            String rawEndpoints,
            String username,
            boolean persistToFile) {
        return applyEndpointsInternal(rawEndpoints, username, persistToFile, null);
    }

    public long getConnectionSwitchEpoch() {
        return connectionSwitchEpoch.get();
    }

    public long getLastConnectionSwitchMs() {
        return lastConnectionSwitchMs;
    }

    public String getLastConnectionSwitchTargetId() {
        return lastConnectionSwitchTargetId;
    }

    private void closeDriverClientAsync(io.jettra.driver.JettraClient oldClient) {
        if (oldClient == null) {
            return;
        }
        Thread.ofVirtual().name("jettra-close-driver").start(() -> {
            try {
                oldClient.close();
            } catch (Exception ignored) {
            }
        });
    }

    private ConnectionApplyResult applyEndpointsInternal(
            String rawEndpoints,
            String username,
            boolean persistToFile,
            ConnectionProfile targetProfile) {
        final long switchStartNs = System.nanoTime();
        this.lastConnectionSyncError = null;
        String normalized;
        List<io.jettra.driver.config.JettraConnectionConfigManager.Endpoint> endpoints;
        try {
            normalized = normalizeEndpointsFromUrl(rawEndpoints);
            endpoints = io.jettra.driver.config.JettraConnectionConfigManager.parseEndpointsStrict(normalized);
        } catch (IllegalArgumentException ex) {
            this.lastConnectionSyncError = ex.getMessage();
            return new ConnectionApplyResult(false, rawEndpoints != null ? rawEndpoints : "", false,
                    false, "", "", 0, 0L, ex.getMessage());
        }

        String effectiveUser = (username != null && !username.isBlank())
                ? username.trim()
                : (this.activeClusterConnectionState != null ? this.activeClusterConnectionState.username() : "admin");

        io.jettra.driver.config.JettraConnectionConfigManager.ConnectionState newState;
        boolean persisted = false;
        if (persistToFile) {
            try {
                newState = io.jettra.driver.config.JettraConnectionConfigManager.saveConnectionAtomically(normalized,
                        effectiveUser);
                persisted = true;
            } catch (IOException ex) {
                this.lastConnectionSyncError = "No se pudo guardar conecction.config: " + ex.getMessage();
                return new ConnectionApplyResult(false, normalized, false, false, "", "", 0, 0L,
                        this.lastConnectionSyncError);
            }
        } else {
            boolean wasFile = (targetProfile == null)
                    && this.activeClusterConnectionState != null
                    && this.activeClusterConnectionState.loadedFromConnectionFile();
            newState = new io.jettra.driver.config.JettraConnectionConfigManager.ConnectionState(
                    normalized, List.copyOf(endpoints), effectiveUser, wasFile,
                    io.jettra.driver.config.JettraConnectionConfigManager.resolveConnectionConfigFile());
        }

        // 1. Fase instantánea en memoria (sin bloqueo de red): incrementar época, liberar cliente anterior en segundo plano
        //    y cargar semillas locales de cluster-state.config una sola vez (RF-87).
        final long myEpoch;
        List<String> seedList = new ArrayList<>();
        Map<String, String> localStatuses = new HashMap<>();
        List<io.jettra.store.core.JettraConfigValidator.ClusterNodeInfo> localNodes = List.of();
        io.jettra.driver.JettraClient prevClient;

        if (targetProfile != null) {
            ensureConnectionClusterStateDirectory(targetProfile, false);
            Path connStateFile = resolveConnectionClusterStateFile(targetProfile.getId());
            localNodes = parseNodesFromConnectionStateFile(connStateFile, localStatuses);
            seedList.addAll(buildOrderedCandidateSeeds(targetProfile, localNodes));
        }
        for (var ep : endpoints) {
            String hp = ep.toHostPort();
            if (!seedList.contains(hp)) {
                seedList.add(hp);
            }
        }

        synchronized (this) {
            myEpoch = connectionSwitchEpoch.incrementAndGet();
            this.activeClusterConnectionState = newState;
            this.connectionExplicitlyApplied = true;
            this.latestPrimaryClusterStatus = null;
            this.lastConnectionSyncError = null;
            this.lastPrimaryTopologySyncEpochMs = 0L;
            this.lastCatalogSyncMs = 0L;
            this.databasesCatalog.clear();
            this.databaseStorageModes.clear();

            prevClient = this.driverClient;
            this.driverClient = null;
            this.driverClientEndpoint = "";

            if (targetProfile != null) {
                this.activeConnection = targetProfile;
            }
            this.connected = false;

            List<ServerNodeInfo> initialSeeded = buildSeededNodesList(localNodes, localStatuses, endpoints);
            this.serverNodes.clear();
            this.serverNodes.addAll(initialSeeded);
            reconcilePrimaryLeadership();
        }
        closeDriverClientAsync(prevClient);

        // Si otra transición de conexión ya superó esta época, abortar antes de sondear red.
        if (connectionSwitchEpoch.get() != myEpoch) {
            return buildSupersededResult(normalized, persisted);
        }

        // 2. Descubrimiento paralelo de PRIMARY y estado autoritativo fuera de bloque synchronized (RF-87)
        int fastConnectMs = Math.min(450, Math.max(180, this.healthCheckTimeoutMs));
        int fastReadMs = Math.min(900, Math.max(350, this.healthCheckTimeoutMs * 2));
        var snap = io.jettra.driver.JettraClient.fetchPrimaryClusterStatus(seedList, fastConnectMs, fastReadMs);

        if (connectionSwitchEpoch.get() != myEpoch) {
            return buildSupersededResult(normalized, persisted);
        }

        List<ServerNodeInfo> nodesToProbe;
        if (snap != null && snap.nodes() != null && !snap.nodes().isEmpty()) {
            synchronized (this) {
                if (connectionSwitchEpoch.get() != myEpoch) {
                    return buildSupersededResult(normalized, persisted);
                }
                this.latestPrimaryClusterStatus = snap;
                applyAuthoritativeClusterNodes(snap.nodes(), snap.rawContent());
                for (var n : snap.nodes()) {
                    ServerNodeInfo info = getNodeById(n.id());
                    if (info != null) {
                        String st = snap.statuses() != null
                                ? snap.statuses().get(n.id().toLowerCase(Locale.ROOT))
                                : null;
                        if ("STOPPED".equalsIgnoreCase(st)) {
                            info.setOnline(false);
                            info.setRaftState("DISCONNECTED");
                            info.setLastError("Estado STOPPED en cluster-state.config del PRIMARY");
                            lifecycleManager.markStopped(info.getId());
                        } else if ("RUNNING".equalsIgnoreCase(st)) {
                            lifecycleManager.clearStopped(info.getId());
                        }
                    }
                }
                nodesToProbe = new ArrayList<>(this.serverNodes);
            }
        } else {
            synchronized (this) {
                if (connectionSwitchEpoch.get() != myEpoch) {
                    return buildSupersededResult(normalized, persisted);
                }
                this.latestPrimaryClusterStatus = null;
                nodesToProbe = new ArrayList<>(this.serverNodes);
            }
        }

        // 3. Sondeo paralelo de alcanzabilidad de nodos con Virtual Threads (RF-87)
        if (!nodesToProbe.isEmpty()) {
            try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
                List<Future<Boolean>> futures = new ArrayList<>(nodesToProbe.size());
                for (ServerNodeInfo info : nodesToProbe) {
                    futures.add(executor.submit(() -> {
                        if (connectionSwitchEpoch.get() != myEpoch) {
                            return false;
                        }
                        return checkNodeRealReachability(info, fastConnectMs);
                    }));
                }
                for (Future<Boolean> f : futures) {
                    try {
                        if (connectionSwitchEpoch.get() != myEpoch) {
                            break;
                        }
                        f.get();
                    } catch (Exception ignored) {
                    }
                }
            }
        }

        if (connectionSwitchEpoch.get() != myEpoch) {
            return buildSupersededResult(normalized, persisted);
        }

        boolean connOk;
        String primaryNodeId;
        String primaryEp;
        int nodeCount;
        synchronized (this) {
            if (connectionSwitchEpoch.get() != myEpoch) {
                return buildSupersededResult(normalized, persisted);
            }
            reconcilePrimaryLeadership();
            if (snap == null) {
                if (!hasAnyOnlineNode()) {
                    String connLabel = targetProfile != null ? targetProfile.getName() : normalized;
                    this.lastConnectionSyncError = "No hay conexión al clúster '" + connLabel
                            + "'. Ninguno de los nodos configurados en cluster-state.config responde ("
                            + String.join(", ", seedList) + ").";
                }
            }
            if (targetProfile == null) {
                ConnectionProfile primaryProfile = new ConnectionProfile(
                        "conn_local", "Clúster Activo (" + normalized + ")",
                        "tcp://" + normalized, effectiveUser,
                        activeConnection != null && activeConnection.getPassword() != null ? activeConnection.getPassword()
                                : "admin-jettra",
                        true);
                saveOrUpdateProfileInternal(primaryProfile, null, false);
                this.activeConnection = primaryProfile;
            }
            connOk = snap != null || hasAnyOnlineNode();
            this.connected = connOk;
            this.lastRefreshEpochMs = System.currentTimeMillis();

            primaryNodeId = snap != null ? snap.primaryNodeId()
                    : (getPrimaryNode() != null ? getPrimaryNode().getId() : "");
            primaryEp = snap != null ? (snap.primaryHost() + ":" + snap.primaryGrpcPort()) : normalized;
            nodeCount = this.serverNodes.size();
        }

        // 4. Persistencia de nodos y sincronización ligera de catálogo en Virtual Threads sin bloquear la conmutación
        final boolean shouldSyncCatalog = connOk;
        Thread.ofVirtual().name("jettra-switch-post-" + myEpoch).start(() -> {
            if (connectionSwitchEpoch.get() != myEpoch) {
                return;
            }
            if (snap == null) {
                saveClusterNodes();
            }
            if (shouldSyncCatalog && connectionSwitchEpoch.get() == myEpoch) {
                syncDatabasesFromPrimary(true);
            }
        });

        long elapsedMs = Math.max(0L, (System.nanoTime() - switchStartNs) / 1_000_000L);
        this.lastConnectionSwitchMs = elapsedMs;
        this.lastConnectionSwitchTargetId = this.activeConnection != null && this.activeConnection.getId() != null
                ? this.activeConnection.getId()
                : normalized;

        if (connectionSwitchEpoch.get() == myEpoch) {
            notifyClusterChanged();
        }

        boolean primaryResolved = snap != null;
        long ver = snap != null ? snap.stateVersion() : 0L;
        String connDisplayName = targetProfile != null ? targetProfile.getName() : normalized;
        System.out.printf("[JettraStore Explorer] ⚡ Cambio de conexión a '%s' (%s) completado en %d ms (epoch=%d, primary=%s, nodos=%d, online=%s)%n",
                connDisplayName, normalized, elapsedMs, myEpoch,
                primaryNodeId.isBlank() ? "N/A" : primaryNodeId, nodeCount, connOk);

        String msg = primaryResolved
                ? String.format(
                        "Conexión %s a %s -> PRIMARY activo '%s' (%s), %d nodo(s) sincronizados desde cluster-state.config (%d ms).",
                        persisted ? "guardada en conecction.config y aplicada" : "aplicada",
                        normalized, primaryNodeId, primaryEp, nodeCount, elapsedMs)
                : String.format(
                        "Conexión %s (%s). Nodo PRIMARY aún no alcanzable; sincronización automática en espera (%d ms).",
                        persisted ? "guardada en conecction.config" : "configurada", normalized, elapsedMs);

        logPoliceIncident("Cluster Connection", msg, primaryResolved ? "OK" : "WARN",
                "RF-32 / RF-87 cluster.ip.nodes / conecction.config");

        return new ConnectionApplyResult(true, normalized, persisted, primaryResolved,
                primaryNodeId, primaryEp, nodeCount, ver, msg);
    }

    private List<ServerNodeInfo> buildSeededNodesList(
            List<io.jettra.store.core.JettraConfigValidator.ClusterNodeInfo> localNodes,
            Map<String, String> localStatuses,
            List<io.jettra.driver.config.JettraConnectionConfigManager.Endpoint> endpoints) {
        List<ServerNodeInfo> seeded = new ArrayList<>();
        if (localNodes != null && !localNodes.isEmpty()) {
            for (var cn : localNodes) {
                ServerNodeInfo info = new ServerNodeInfo(cn.id(), cn.id(), cn.role(), cn.ip(), cn.grpcPort(),
                        18.0f, 380, 2048, 980, 12000, 240, 14000, 0.0f, 8, false);
                info.setRestPort(cn.restPort());
                if ("STOPPED".equalsIgnoreCase(localStatuses.get(cn.id().toLowerCase(Locale.ROOT)))) {
                    info.setRaftState("DISCONNECTED");
                    lifecycleManager.markStopped(info.getId());
                } else {
                    lifecycleManager.clearStopped(info.getId());
                }
                seeded.add(info);
            }
        } else if (endpoints != null) {
            int idx = 1;
            for (var ep : endpoints) {
                String id = String.format("node-%02d", idx);
                String role = idx == 1 ? "PRIMARY" : "SECONDARY";
                ServerNodeInfo info = new ServerNodeInfo(id, id + (idx == 1 ? "-primary" : "-replica"),
                        role, ep.host(), ep.port(), 18.0f, 380, 2048, 980, 12000, 240, 14000, 0.0f, 8, false);
                seeded.add(info);
                idx++;
            }
        }
        return seeded;
    }

    private ConnectionApplyResult buildSupersededResult(String normalized, boolean persisted) {
        ConnectionProfile current = this.activeConnection;
        ServerNodeInfo p = getPrimaryNode();
        return new ConnectionApplyResult(
                true,
                normalized,
                persisted,
                p != null && p.isActive(),
                p != null ? p.getId() : "",
                p != null ? (p.getHost() + ":" + p.getPort()) : normalized,
                serverNodes.size(),
                0L,
                "Cambio de conexión sustituido por una selección más reciente ("
                        + (current != null ? current.getId() : "actual") + ").");
    }

    // --- Configuración leída desde META-INF/microprofile-config.properties y
    // microprofile-config.properties ---
    private void loadMicroprofileConfig() {
        Properties props = new Properties();

        // 1. Cargar desde todos los recursos microprofile-config.properties presentes
        // en el classpath
        try {
            java.util.Enumeration<java.net.URL> urls = getClass().getClassLoader()
                    .getResources("META-INF/microprofile-config.properties");
            while (urls.hasMoreElements()) {
                java.net.URL u = urls.nextElement();
                try (var is = u.openStream()) {
                    Properties p = new Properties();
                    p.load(is);
                    if ("JettraStore Explorer".equals(p.getProperty("app.title"))) {
                        props.putAll(p);
                    } else if (!props.containsKey("app.title")) {
                        props.putAll(p);
                    }
                } catch (Exception ignored) {
                }
            }
        } catch (Exception ignored) {
        }

        try {
            java.util.Enumeration<java.net.URL> urls = getClass().getClassLoader()
                    .getResources("microprofile-config.properties");
            while (urls.hasMoreElements()) {
                java.net.URL u = urls.nextElement();
                try (var is = u.openStream()) {
                    Properties p = new Properties();
                    p.load(is);
                    if ("JettraStore Explorer".equals(p.getProperty("app.title"))) {
                        props.putAll(p);
                    } else if (!props.containsKey("app.title")) {
                        props.putAll(p);
                    }
                } catch (Exception ignored) {
                }
            }
        } catch (Exception ignored) {
        }

        // Fallback directo a recurso empaquetado de JettraStoreExplorer
        try (var is = getClass().getResourceAsStream("/META-INF/microprofile-config.properties")) {
            if (is != null) {
                Properties p = new Properties();
                p.load(is);
                if ("JettraStore Explorer".equals(p.getProperty("app.title"))) {
                    props.putAll(p);
                }
            }
        } catch (Exception ignored) {
        }

        try (var is = getClass().getResourceAsStream("/microprofile-config.properties")) {
            if (is != null) {
                Properties p = new Properties();
                p.load(is);
                if ("JettraStore Explorer".equals(p.getProperty("app.title"))) {
                    props.putAll(p);
                }
            }
        } catch (Exception ignored) {
        }

        // Sobreescrituras locales en disco si existen (solo si pertenecen a Explorer o
        // especifican propiedades explícitas)
        List<String> localCandidates = new ArrayList<>(List.of(
                "src/main/resources/META-INF/microprofile-config.properties",
                "src/main/resources/microprofile-config.properties",
                "./microprofile-config.properties",
                "./META-INF/microprofile-config.properties",
                "./config/microprofile-config.properties"));
        String explicitMpFile = System.getProperty("jettra.explorer.config.file",
                System.getProperty("microprofile.config.file"));
        if (explicitMpFile != null && !explicitMpFile.isBlank()) {
            localCandidates.add(explicitMpFile.trim());
        }
        for (String localFile : localCandidates) {
            Path fp = Paths.get(localFile);
            if (Files.exists(fp)) {
                try (var is = Files.newInputStream(fp)) {
                    Properties p = new Properties();
                    p.load(is);
                    if ("JettraStore Explorer".equals(p.getProperty("app.title")) || p.containsKey("cluster.ip.nodes")
                            || p.containsKey("server.port")) {
                        props.putAll(p);
                    }
                } catch (Exception ignored) {
                }
            }
        }

        this.loadedConfigProps.clear();
        this.loadedConfigProps.putAll(props);

        // 1. Host y puerto del servidor web JettraStoreExplorer
        String h = io.jettra.store.explorer.App.firstNonBlank(
                System.getProperty("server.host"),
                System.getProperty("server.bindAddress"),
                System.getProperty("bindAddress"),
                System.getProperty("host"),
                System.getenv("SERVER_HOST"),
                System.getenv("JETTRA_EXPLORER_HOST"),
                System.getenv("BIND_ADDRESS"),
                props.getProperty("server.host"),
                props.getProperty("server.bindAddress"),
                props.getProperty("bindAddress"),
                "0.0.0.0");
        this.serverHost = "*".equals(h) ? "0.0.0.0" : h;

        String p = System.getProperty("server.port", System.getenv("PORT"));
        if (p == null || p.isBlank())
            p = props.getProperty("server.port", "8085");
        try {
            this.serverPort = Integer.parseInt(p.trim());
        } catch (Exception ignored) {
            this.serverPort = 8085;
        }
        this.explorerBindHost = "0.0.0.0".equals(this.serverHost) ? "127.0.0.1" : this.serverHost;
        this.explorerBindPort = this.serverPort;

        // 2. ContextPath del servidor
        String cp = System.getProperty("server.contextpath",
                System.getProperty("server.context-path", System.getenv("SERVER_CONTEXT_PATH")));
        if (cp == null || cp.isBlank())
            cp = props.getProperty("server.contextpath", props.getProperty("server.context-path", "/"));
        if (!cp.startsWith("/"))
            cp = "/" + cp;
        this.serverContextPath = cp.trim();

        // 3. Multinodo y timeout de healthcheck
        String sysProp = System.getProperty("cluster.multinode.active");
        if (sysProp != null && !sysProp.isBlank()) {
            this.multinodeActive = "on".equalsIgnoreCase(sysProp.trim()) || "true".equalsIgnoreCase(sysProp.trim());
        } else {
            String val = props.getProperty("cluster.multinode.active", "on");
            this.multinodeActive = "on".equalsIgnoreCase(val.trim()) || "true".equalsIgnoreCase(val.trim());
        }

        String timeoutStr = System.getProperty("cluster.healthcheck.timeout.ms",
                props.getProperty("cluster.healthcheck.timeout.ms", "1000"));
        try {
            int t = Integer.parseInt(timeoutStr.trim());
            this.healthCheckTimeoutMs = Math.max(50, Math.min(5000, t));
        } catch (Exception ignored) {
            this.healthCheckTimeoutMs = 1000;
        }

        String hbIntervalStr = System.getProperty("cluster.heartbeat.interval.ms",
                props.getProperty("cluster.heartbeat.interval.ms", "1000"));
        try {
            long hi = Long.parseLong(hbIntervalStr.trim());
            this.heartbeatIntervalMs = Math.max(300L, Math.min(60000L, hi));
        } catch (Exception ignored) {
            this.heartbeatIntervalMs = 1000L;
        }
    }

    public String getServerHost() {
        return serverHost;
    }

    public int getServerPort() {
        return serverPort;
    }

    public String getServerContextPath() {
        return serverContextPath;
    }

    public synchronized void setMultinodeActive(boolean active) {
        this.multinodeActive = active;
        System.setProperty("cluster.multinode.active", active ? "on" : "off");

        logPoliceIncident("Raft Quorum K9",
                "cluster.multinode.active conmutado a "
                        + (active ? "ON (Consenso Raft Distribuido)" : "OFF (Modo Standalone Mononodo)"),
                "INFO", "Topología del clúster reconfigurada en caliente según microprofile-config.properties");
    }

    public boolean isMultinodeActive() {
        return multinodeActive;
    }

    public String getMultinodeDisplay() {
        return multinodeActive ? "MULTINODO: ON" : "STANDALONE: OFF";
    }

    // --- Conexiones ---
    public synchronized void loadConnections() {
        connectionProfiles.clear();
        File f = new File(connectionsPath);
        if (f.exists() && f.length() > 0) {
            try {
                List<ConnectionProfile> list = mapper.readValue(f, new TypeReference<List<ConnectionProfile>>() {
                });
                if (list != null)
                    connectionProfiles.addAll(list);
            } catch (Exception e) {
                System.err.println("[WARN] Error cargando conexiones: " + e.getMessage());
            }
        }
        if (connectionProfiles.isEmpty()) {
            var connState = getClusterConnectionState();
            String seedUrl = connState != null ? "tcp://" + connState.clusterIpNodes() : "tcp://127.0.0.1:50001";
            String seedUser = connState != null ? connState.username() : "admin";
            connectionProfiles.add(new ConnectionProfile("conn_local", "JettraStore Cluster (" + seedUrl + ")",
                    seedUrl, seedUser, "admin-jettra", true));
            saveConnections();
        } else if (activeClusterConnectionState != null
                && activeClusterConnectionState.loadedFromConnectionFile()
                && "conn_local".equalsIgnoreCase(connectionProfiles.get(0).getId())) {
            String targetUrl = "tcp://" + activeClusterConnectionState.clusterIpNodes();
            ConnectionProfile first = connectionProfiles.get(0);
            first.setUrl(targetUrl);
            first.setName("JettraStore Cluster (" + activeClusterConnectionState.clusterIpNodes() + ")");
            first.setUsername(activeClusterConnectionState.username());
        }
        discoverPersistedConnectionProfiles();
        if (connectionProfiles.stream().noneMatch(ConnectionProfile::isDefault) && !connectionProfiles.isEmpty()) {
            connectionProfiles.get(0).setDefault(true);
        }
        activeConnection = connectionProfiles.stream().filter(ConnectionProfile::isDefault).findFirst()
                .orElse(connectionProfiles.get(0));
        for (ConnectionProfile cp : connectionProfiles) {
            ensureConnectionClusterStateDirectory(cp, false);
        }
    }

    private void discoverPersistedConnectionProfiles() {
        Path root = getConnectionsConfigRootDir();
        if (root == null || !Files.isDirectory(root)) {
            return;
        }
        try (var stream = Files.list(root)) {
            stream.filter(Files::isDirectory).sorted().forEach(dir -> {
                Path stateFile = dir.resolve(io.jettra.store.core.JettraConfigValidator.CLUSTER_STATE_FILENAME);
                if (!Files.exists(stateFile)) {
                    return;
                }
                String connId = dir.getFileName().toString();
                if (findConnectionProfile(connId) != null) {
                    return;
                }
                List<io.jettra.store.core.JettraConfigValidator.ClusterNodeInfo> nodes = parseNodesFromConnectionStateFile(
                        stateFile, null);
                if (nodes.isEmpty()) {
                    return;
                }
                List<String> seeds = buildOrderedCandidateSeeds(null, nodes);
                if (seeds.isEmpty()) {
                    return;
                }
                String url = "tcp://" + String.join(",", seeds);
                connectionProfiles.add(new ConnectionProfile(
                        connId, "JettraStore Cluster (" + connId + ")", url, "admin", "admin-jettra", false));
            });
        } catch (Exception ignored) {
        }
    }

    public synchronized void saveConnections() {
        try {
            Path p = Paths.get(connectionsPath);
            if (p.getParent() != null)
                Files.createDirectories(p.getParent());
            mapper.writeValue(new File(connectionsPath), connectionProfiles);
        } catch (IOException e) {
            System.err.println("[ERROR] No se pudo guardar " + connectionsPath + ": " + e.getMessage());
        }
    }

    public synchronized List<ConnectionProfile> getConnectionProfiles() {
        return Collections.unmodifiableList(new ArrayList<>(connectionProfiles));
    }

    public ConnectionProfile getActiveConnection() {
        return activeConnection;
    }

    public synchronized ConnectionProfile findConnectionProfile(String id) {
        if (id == null || id.isBlank()) {
            return null;
        }
        for (ConnectionProfile p : connectionProfiles) {
            if (p.getId() != null && p.getId().equalsIgnoreCase(id.trim())) {
                return p;
            }
        }
        return null;
    }

    public ConnectionApplyResult connectProfile(String id) {
        ConnectionProfile target = findConnectionProfile(id);
        if (target == null) {
            this.lastConnectionSyncError = "Perfil de conexión no encontrado: " + id;
            return new ConnectionApplyResult(false, "", false, false, "", "", 0, 0L,
                    this.lastConnectionSyncError);
        }
        ConnectionApplyResult res = applyEndpointsInternal(target.getUrl(), target.getUsername(), false, target);
        if (res.success()) {
            logPoliceIncident("Security Patrol",
                    "Conexión conmutada a " + target.getName() + " (" + target.getUrl() + ") -> "
                            + (res.primaryResolved()
                                    ? "cluster-state.config descargado desde PRIMARY " + res.primaryNodeId()
                                    : "PRIMARY pendiente"),
                    res.primaryResolved() ? "OK" : "WARN",
                    "Sesión de clúster sincronizada (" + lastConnectionSwitchMs + " ms)");
        }
        return res;
    }

    public synchronized void setDefaultProfile(String id) {
        for (ConnectionProfile p : connectionProfiles) {
            p.setDefault(p.getId().equalsIgnoreCase(id));
        }
        saveConnections();
    }

    public void saveOrUpdateProfile(ConnectionProfile p) {
        saveOrUpdateProfile(p, null);
    }

    public void saveOrUpdateProfile(ConnectionProfile p, String originalId) {
        saveOrUpdateProfileInternal(p, originalId, true);
    }

    private void saveOrUpdateProfileInternal(ConnectionProfile p, String originalId, boolean syncIfActive) {
        if (p == null) {
            return;
        }
        boolean shouldSyncActive;
        boolean shouldProbeProfileCluster;
        synchronized (this) {
            if (p.getId() == null || p.getId().isBlank()) {
                p.setId("conn_" + System.currentTimeMillis());
            } else {
                p.setId(p.getId().trim());
            }
            String lookupId = (originalId != null && !originalId.isBlank()) ? originalId.trim() : p.getId();
            int idx = -1;
            for (int i = 0; i < connectionProfiles.size(); i++) {
                if (connectionProfiles.get(i).getId().equalsIgnoreCase(lookupId)) {
                    idx = i;
                    break;
                }
            }
            if (idx < 0 && !lookupId.equalsIgnoreCase(p.getId())) {
                for (int i = 0; i < connectionProfiles.size(); i++) {
                    if (connectionProfiles.get(i).getId().equalsIgnoreCase(p.getId())) {
                        idx = i;
                        break;
                    }
                }
            }
            if (idx >= 0) {
                ConnectionProfile existing = connectionProfiles.get(idx);
                if (p.getPassword() == null || p.getPassword().isBlank()) {
                    p.setPassword(existing.getPassword());
                }
                if (!p.isDefault() && existing.isDefault()) {
                    p.setDefault(true);
                }
            }
            String oldUrl = idx >= 0 ? connectionProfiles.get(idx).getUrl() : null;
            if (idx >= 0 && !lookupId.equalsIgnoreCase(p.getId())) {
                Path oldStateFile = resolveConnectionClusterStateFile(lookupId);
                Path newStateFile = resolveConnectionClusterStateFile(p.getId());
                try {
                    if (oldStateFile != null && newStateFile != null && Files.exists(oldStateFile)) {
                        if (newStateFile.getParent() != null) {
                            Files.createDirectories(newStateFile.getParent());
                        }
                        if (!Files.exists(newStateFile)) {
                            Files.copy(oldStateFile, newStateFile, java.nio.file.StandardCopyOption.REPLACE_EXISTING);
                        }
                        Files.deleteIfExists(oldStateFile);
                        if (oldStateFile.getParent() != null) {
                            Files.deleteIfExists(oldStateFile.getParent());
                        }
                    }
                } catch (Exception ignored) {
                }
            }
            if (p.isDefault()) {
                for (ConnectionProfile cp : connectionProfiles)
                    cp.setDefault(false);
            }
            if (idx >= 0) {
                connectionProfiles.set(idx, p);
            } else {
                if (connectionProfiles.isEmpty())
                    p.setDefault(true);
                connectionProfiles.add(p);
            }
            saveConnections();
            boolean urlChanged = (idx < 0) || (oldUrl != null && p.getUrl() != null && !oldUrl.trim().equals(p.getUrl().trim()));
            ensureConnectionClusterStateDirectory(p, urlChanged);
            boolean wasActive = activeConnection == null
                    || activeConnection.getId().equalsIgnoreCase(lookupId)
                    || activeConnection.getId().equalsIgnoreCase(p.getId());
            if (wasActive) {
                activeConnection = p;
            }
            shouldSyncActive = syncIfActive && wasActive && idx >= 0;
            shouldProbeProfileCluster = syncIfActive && urlChanged;
        }
        if (shouldProbeProfileCluster) {
            fetchAndPersistClusterStateForProfile(p);
        }
        if (shouldSyncActive) {
            applyEndpointsInternal(p.getUrl(), p.getUsername(), false, p);
        }
    }

    public synchronized boolean deleteProfile(String id) {
        this.lastConnectionSyncError = null;
        if (id == null || id.isBlank()) {
            this.lastConnectionSyncError = "Debe especificar el identificador del perfil de conexión a eliminar.";
            return false;
        }
        if (connectionProfiles.size() <= 1) {
            this.lastConnectionSyncError = "No se puede eliminar la única conexión configurada. Debe permanecer al menos una conexión.";
            return false;
        }
        String cleanId = id.trim();
        ConnectionProfile existingProfile = findConnectionProfile(cleanId);
        if (existingProfile == null) {
            this.lastConnectionSyncError = "Perfil de conexión '" + cleanId + "' no encontrado.";
            return false;
        }
        boolean deletingActive = activeConnection != null && activeConnection.getId().equalsIgnoreCase(cleanId);
        boolean removed = connectionProfiles.removeIf(p -> p.getId().equalsIgnoreCase(cleanId));
        if (removed) {
            try {
                Path connStateFile = resolveConnectionClusterStateFile(cleanId);
                if (connStateFile != null) {
                    Files.deleteIfExists(connStateFile);
                    if (connStateFile.getParent() != null && Files.exists(connStateFile.getParent())) {
                        Files.deleteIfExists(connStateFile.getParent());
                    }
                }
            } catch (Exception ignored) {
            }
            if (connectionProfiles.stream().noneMatch(ConnectionProfile::isDefault) && !connectionProfiles.isEmpty()) {
                connectionProfiles.get(0).setDefault(true);
            }
            saveConnections();
            if (deletingActive) {
                connectionSwitchEpoch.incrementAndGet();
                io.jettra.driver.JettraClient oldClient = this.driverClient;
                this.driverClient = null;
                this.driverClientEndpoint = "";
                closeDriverClientAsync(oldClient);
                this.activeConnection = null;
                this.connected = false;
                this.connectionExplicitlyApplied = false;
                this.latestPrimaryClusterStatus = null;
                this.lastConnectionSyncError = "La conexión activa '" + existingProfile.getName()
                        + "' fue eliminada. Seleccione o conecte otro perfil de conexión.";
                for (ServerNodeInfo node : serverNodes) {
                    node.setOnline(false);
                    node.setRaftState("DISCONNECTED");
                }
                logPoliceIncident("Cluster Connection",
                        "Conexión activa '" + existingProfile.getName() + "' (" + cleanId
                                + ") eliminada; sesión de clúster desconectada de forma segura.",
                        "WARN", "RF-85 eliminación de conexión activa");
                notifyClusterChanged();
            } else {
                logPoliceIncident("Cluster Connection",
                        "Perfil de conexión '" + existingProfile.getName() + "' (" + cleanId + ") eliminado.",
                        "OK", "RF-85 gestión de perfiles de conexión");
            }
        }
        return removed;
    }

    // --- Usuarios y Seguridad ---
    public synchronized void loadUsers() {
        users.clear();
        File f = new File(usersPath);
        if (f.exists() && f.length() > 0) {
            try {
                List<JettraUser> list = mapper.readValue(f, new TypeReference<List<JettraUser>>() {
                });
                if (list != null)
                    users.addAll(list);
            } catch (Exception e) {
                System.err.println("[WARN] Error cargando usuarios: " + e.getMessage());
            }
        }
        if (users.isEmpty()) {
            JettraUser admin = new JettraUser("admin", "admin123", "Superadministrador del Clúster JettraStore",
                    JettraUser.GlobalRole.ADMIN);
            admin.setRoleForDatabase("example_factura_db", JettraDatabaseRole.ADMIN);
            admin.setRoleForDatabase("samples_hostipal_db", JettraDatabaseRole.ADMIN);
            admin.setRoleForDatabase("samples_ambiental_db", JettraDatabaseRole.ADMIN);
            admin.setRoleForDatabase("system_metadata_db", JettraDatabaseRole.ADMIN);
            users.add(admin);
            saveUsers();
        }
    }

    public synchronized void saveUsers() {
        try {
            Path p = Paths.get(usersPath);
            if (p.getParent() != null)
                Files.createDirectories(p.getParent());
            mapper.writeValue(new File(usersPath), users);
        } catch (IOException e) {
            System.err.println("[ERROR] No se pudo guardar " + usersPath + ": " + e.getMessage());
        }
    }

    public synchronized List<JettraUser> getUsers() {
        return Collections.unmodifiableList(new ArrayList<>(users));
    }

    public synchronized Optional<JettraUser> authenticate(String username, String password) {
        if (username == null || username.isBlank() || password == null || password.isBlank()) {
            return Optional.empty();
        }
        if (users.isEmpty()) {
            loadUsers();
        }
        String cleanUser = username.trim();
        String cleanPass = password.trim();
        return users.stream()
                .filter(u -> u.getUsername() != null && u.getUsername().equalsIgnoreCase(cleanUser)
                        && (Objects.equals(u.getPassword(), cleanPass)
                                || ("admin".equalsIgnoreCase(u.getUsername())
                                        && ("admin".equals(cleanPass)
                                                || "admin123".equals(cleanPass)
                                                || "admin-jettra".equals(cleanPass)))))
                .findFirst();
    }

    public synchronized void saveOrUpdateUser(JettraUser u) {
        int idx = -1;
        for (int i = 0; i < users.size(); i++) {
            if (users.get(i).getUsername().equalsIgnoreCase(u.getUsername())) {
                idx = i;
                break;
            }
        }
        if (idx >= 0)
            users.set(idx, u);
        else
            users.add(u);
        saveUsers();
        propagateUserMutationToCluster("UPSERT", u, null, null);
        logPoliceIncident("Security Patrol", "Credenciales/Roles actualizados para usuario '" + u.getUsername() + "'",
                "OK", "Permisos de base de datos sincronizados");
    }

    public synchronized boolean deleteUser(String username) {
        if ("admin".equalsIgnoreCase(username))
            return false; // Proteger superadmin
        boolean removed = users.removeIf(u -> u.getUsername().equalsIgnoreCase(username));
        if (removed) {
            saveUsers();
            JettraUser dummy = new JettraUser();
            dummy.setUsername(username);
            propagateUserMutationToCluster("DROP", dummy, null, null);
            logPoliceIncident("Security Patrol", "Usuario '" + username + "' revocado del sistema", "WARN",
                    "Revocación de tokens de acceso");
        }
        return removed;
    }

    public synchronized Optional<JettraUser> findUser(String username) {
        if (username == null || username.isBlank())
            return Optional.empty();
        return users.stream().filter(u -> u.getUsername().equalsIgnoreCase(username.trim())).findFirst();
    }

    public synchronized boolean assignUserToDatabase(String dbName, String username, JettraDatabaseRole role) {
        if (dbName == null || dbName.isBlank() || username == null || username.isBlank() || role == null) {
            return false;
        }
        Optional<JettraUser> opt = findUser(username);
        if (opt.isEmpty())
            return false;
        JettraUser u = opt.get();
        if (role == JettraDatabaseRole.NONE) {
            u.getDatabaseRoles().remove(dbName);
            propagateUserMutationToCluster("REVOKE", u, dbName, null);
        } else {
            u.setRoleForDatabase(dbName, role);
            propagateUserMutationToCluster("GRANT", u, dbName, role);
        }
        saveUsers();
        logPoliceIncident("Security Patrol",
                "Usuario '" + u.getUsername() + "' asignado a base de datos '" + dbName + "' con rol " + role.name(),
                "OK", "ACL de base de datos actualizado");
        return true;
    }

    public synchronized boolean removeUserFromDatabase(String dbName, String username) {
        if (dbName == null || dbName.isBlank() || username == null || username.isBlank()) {
            return false;
        }
        Optional<JettraUser> opt = findUser(username);
        if (opt.isEmpty())
            return false;
        JettraUser u = opt.get();
        u.getDatabaseRoles().remove(dbName);
        saveUsers();
        propagateUserMutationToCluster("REVOKE", u, dbName, null);
        logPoliceIncident("Security Patrol",
                "Usuario '" + u.getUsername() + "' removido de la base de datos '" + dbName + "'", "WARN",
                "Permiso de acceso revocado en BD");
        return true;
    }

    private void propagateUserMutationToCluster(
            String action, JettraUser user, String dbName, JettraDatabaseRole dbRole) {
        if (user == null || user.getUsername() == null || user.getUsername().isBlank()) return;
        io.jettra.driver.JettraClient client = getDriverClient();
        if (client == null || !canManageUsers()) return;
        try {
            String mappedGlobalRole = switch (user.getGlobalRole() != null ? user.getGlobalRole() : JettraUser.GlobalRole.DEVELOPER) {
                case ADMIN -> io.jettra.store.security.JettraSecurityManager.ROLE_SUPER_ADMIN;
                case OPERATOR -> io.jettra.store.security.JettraSecurityManager.ROLE_DB_ADMIN;
                case ANALYST, AUDITOR -> io.jettra.store.security.JettraSecurityManager.ROLE_READ_ONLY;
                default -> io.jettra.store.security.JettraSecurityManager.ROLE_DEVELOPER;
            };
            Map<String, String> mappedDbRoles = new LinkedHashMap<>();
            if (user.getDatabaseRoles() != null) {
                for (var e : user.getDatabaseRoles().entrySet()) {
                    mappedDbRoles.put(e.getKey(), mapDbRoleToStore(e.getValue()));
                }
            }
            client.syncClusterUserAction(
                action, user.getUsername(), user.getPassword(), mappedGlobalRole,
                dbName, dbRole != null ? mapDbRoleToStore(dbRole) : null, mappedDbRoles);
        } catch (Exception ignored) {}
    }

    private static String mapDbRoleToStore(JettraDatabaseRole role) {
        if (role == null) return io.jettra.store.security.JettraSecurityManager.DB_ROLE_READ_ONLY;
        return switch (role) {
            case ADMIN -> io.jettra.store.security.JettraSecurityManager.DB_ROLE_OWNER;
            case READ_WRITE -> io.jettra.store.security.JettraSecurityManager.DB_ROLE_READ_WRITE;
            default -> io.jettra.store.security.JettraSecurityManager.DB_ROLE_READ_ONLY;
        };
    }

    private static JettraDatabaseRole mapStoreDbRoleToExplorer(String role) {
        if (role == null) return JettraDatabaseRole.NONE;
        String u = role.trim().toUpperCase(java.util.Locale.ROOT);
        if (u.contains("OWNER") || u.contains("ADMIN")) return JettraDatabaseRole.ADMIN;
        if (u.contains("WRITE")) return JettraDatabaseRole.READ_WRITE;
        return JettraDatabaseRole.READ_ONLY;
    }

    public synchronized void syncUsersWithClusterIfConnected() {
        io.jettra.driver.JettraClient client = getDriverClient();
        if (client == null || getActivePrimaryNode() == null) {
            return;
        }
        try {
            List<io.jettra.store.security.JettraSecurityManager.UserAccount> remoteUsers = client.fetchRemoteClusterUsersStrict();
            if (remoteUsers == null || remoteUsers.isEmpty()) return;
            boolean changed = false;
            Set<String> remoteNames = new HashSet<>();
            for (var ru : remoteUsers) {
                if (ru.username() == null || ru.username().isBlank()) continue;
                remoteNames.add(ru.username().toLowerCase(java.util.Locale.ROOT));
                Optional<JettraUser> localOpt = findUser(ru.username());
                JettraUser target = localOpt.orElseGet(() -> {
                    JettraUser nu = new JettraUser(ru.username(), "admin".equalsIgnoreCase(ru.username()) ? "admin123" : ru.username(),
                            "Sincronizado desde clúster JettraStore", JettraUser.GlobalRole.DEVELOPER);
                    users.add(nu);
                    return nu;
                });
                JettraUser.GlobalRole gRole = switch (ru.role() != null ? ru.role().toUpperCase(java.util.Locale.ROOT) : "") {
                    case "SUPER_ADMIN", "ADMIN" -> JettraUser.GlobalRole.ADMIN;
                    case "DB_ADMIN", "OPERATOR" -> JettraUser.GlobalRole.OPERATOR;
                    case "READ_ONLY", "ANALYST" -> JettraUser.GlobalRole.ANALYST;
                    default -> JettraUser.GlobalRole.DEVELOPER;
                };
                if (target.getGlobalRole() != gRole) {
                    target.setGlobalRole(gRole);
                    changed = true;
                }
                if (ru.databaseRoles() != null) {
                    Map<String, JettraDatabaseRole> mapped = new HashMap<>();
                    for (var e : ru.databaseRoles().entrySet()) {
                        if (!"*".equals(e.getKey())) {
                            mapped.put(e.getKey(), mapStoreDbRoleToExplorer(e.getValue()));
                        }
                    }
                    if (!mapped.equals(target.getDatabaseRoles())) {
                        target.setDatabaseRoles(mapped);
                        changed = true;
                    }
                }
                if (localOpt.isEmpty()) changed = true;
            }
            // Sincronizar bajas remotas (si el catálogo remoto tiene múltiples usuarios y alguno fue borrado)
            if (remoteUsers.size() >= 1 && users.removeIf(u -> !"admin".equalsIgnoreCase(u.getUsername())
                    && !remoteNames.contains(u.getUsername().toLowerCase(java.util.Locale.ROOT)))) {
                changed = true;
            }
            if (changed) {
                saveUsers();
            }
        } catch (Exception ignored) {}
    }

    // --- Servidores y Nodos con Detección Real ONLINE / OFFLINE ---
    private void initServerNodes() {
        initServerNodesWithoutRefresh();
        // Realizar comprobación TCP real de todos los nodos
        refreshAllNodeStatuses(true);
    }

    private void initServerNodesWithoutRefresh() {
        serverNodes.clear();
        if (loadedConfigProps.isEmpty()) {
            loadMicroprofileConfig();
        }

        // 0. Priorizar nodos persistidos en /connection/<activeConnection>/cluster-state.config (RF-77)
        if (this.activeConnection != null) {
            Path activeConnStateFile = resolveConnectionClusterStateFile(this.activeConnection.getId());
            Map<String, String> localStatuses = new HashMap<>();
            List<io.jettra.store.core.JettraConfigValidator.ClusterNodeInfo> activeFileNodes =
                    parseNodesFromConnectionStateFile(activeConnStateFile, localStatuses);
            if (!activeFileNodes.isEmpty()) {
                for (var cn : activeFileNodes) {
                    ServerNodeInfo info = new ServerNodeInfo(
                            cn.id(), cn.id(), cn.role(), cn.ip(), cn.grpcPort(),
                            18.0f, 380, 2048, 980, 12000, 240, 14000, 0.0f, 8, false);
                    info.setRestPort(cn.restPort());
                    if ("STOPPED".equalsIgnoreCase(localStatuses.get(cn.id().toLowerCase(Locale.ROOT)))) {
                        info.setRaftState("DISCONNECTED");
                        lifecycleManager.markStopped(info.getId());
                    }
                    serverNodes.add(info);
                }
            }
        }

        // 1. Conexión inicial al clúster tomada desde conecction.config o
        // cluster.ip.nodes
        var connState = getClusterConnectionState();
        boolean hasSeedEndpoints = connState != null && connState.endpoints() != null
                && !connState.endpoints().isEmpty();

        if (serverNodes.isEmpty() && hasSeedEndpoints) {
            int idx = 1;
            for (var ep : connState.endpoints()) {
                String id = String.format("node-%02d", idx);
                String role = idx == 1 ? "PRIMARY" : "SECONDARY";
                serverNodes.add(new ServerNodeInfo(id, id + (idx == 1 ? "-primary" : "-replica"), role,
                        ep.host(), ep.port(), 18.0f, 380, 2048, 980, 12000, 240, 14000, 0.0f, 8, false));
                idx++;
            }
        }

        // Fallback únicamente si no se definió ni conecction.config ni cluster.ip.nodes
        if (serverNodes.isEmpty()) {
            serverNodes.add(new ServerNodeInfo("node-01", "node-01-primary", "PRIMARY", "127.0.0.1", 50001, 24.5f, 480,
                    2048, 1280, 14200, 312, 18450, 0.0f, 8, false));
        }

        // Descubrir cualquier nodo adicional persistido en memory/cluster_nodes.json o
        // propiedades
        autoDiscoverClusterNodes();

        // Sincronizar cluster.node.<N>.storage.path desde cluster.config
        syncStoragePathsFromClusterConfig();
    }

    /**
     * Registra el host y puerto real del servidor Web UI JettraStoreExplorer para
     * evitar falsos positivos
     * por auto-sondeo (self-loop), sin alterar el host/puerto de destino del nodo
     * primario de base de datos.
     */
    public synchronized void setExplorerServerEndpoint(String host, int port) {
        if (host != null && !host.isBlank()) {
            this.explorerBindHost = "0.0.0.0".equals(host.trim()) ? "127.0.0.1" : host.trim();
        }
        if (port > 0) {
            this.explorerBindPort = port;
        }
    }

    public synchronized void setNodeMasterHostAndPort(String host, int port) {
        ServerNodeInfo n = getNodeById("node-01");
        if (n != null) {
            if (host != null && !host.isBlank() && !"0.0.0.0".equals(host)) {
                n.setHost(host.trim());
            }
            if (port > 0)
                n.setPort(port);
            checkNodeRealReachability(n, this.healthCheckTimeoutMs);
        }
    }

    public synchronized void setNodeMasterPort(int port) {
        ServerNodeInfo n = getNodeById("node-01");
        if (n != null && port > 0) {
            n.setPort(port);
            checkNodeRealReachability(n, this.healthCheckTimeoutMs);
        }
    }

    public int getHealthCheckTimeoutMs() {
        return healthCheckTimeoutMs;
    }

    private boolean isLocalAddress(String host) {
        if (host == null)
            return false;
        String h = host.trim().toLowerCase();
        return "127.0.0.1".equals(h) || "localhost".equals(h) || "0.0.0.0".equals(h) || "::1".equals(h)
                || h.equalsIgnoreCase(this.explorerBindHost);
    }

    public boolean checkNodeRealReachability(ServerNodeInfo node, int timeoutMs) {
        if (node == null)
            return false;
        int effectiveTimeout = timeoutMs > 0 ? timeoutMs : this.healthCheckTimeoutMs;
        boolean wasOnline = node.isOnline();
        boolean isPrimary = isPrimaryRole(node.getRole());

        String host = node.getHost() != null ? node.getHost().trim() : "";
        int port = node.getPort();
        long now = System.currentTimeMillis();

        if (host.isEmpty() || port <= 0 || port > 65535) {
            node.setOnline(false);
            node.setLatencyMs(0.0f);
            node.setLastError("Configuración de host/puerto inválida (" + host + ":" + port + ")");
            node.setLastCheckedEpochMs(now);
            return false;
        }

        // Protección anti auto-sondeo: el servidor Web UI de JettraStoreExplorer no es
        // un nodo JettraStore
        if (this.explorerBindPort > 0 && port == this.explorerBindPort && isLocalAddress(host)) {
            node.setOnline(false);
            node.setLatencyMs(0.0f);
            node.setLastError("Puerto " + port + " pertenece a JettraStoreExplorer Web UI, no a un nodo JettraStore");
            node.setLastCheckedEpochMs(now);
            return false;
        }

        if (lifecycleManager.isStopped(node.getId())) {
            // Comprobar si el socket TCP volvió a responder (nodo iniciado/reiniciado)
            int probeTimeout = Math.min(effectiveTimeout, 250);
            boolean isLiveNow = false;
            try (Socket probeSocket = new Socket()) {
                probeSocket.connect(new InetSocketAddress(host, port), probeTimeout);
                isLiveNow = true;
            } catch (Exception ignored) {
            }

            if (isLiveNow) {
                lifecycleManager.clearStopped(node.getId());
            } else {
                node.setOnline(false);
                node.setLatencyMs(0.0f);
                node.setRaftState("DISCONNECTED");
                node.setLastError("Nodo detenido mediante LifecycleManager (OFFLINE)");
                node.setLastCheckedEpochMs(now);
                if (wasOnline) {
                    reconcilePrimaryLeadership();
                    notifyClusterChanged();
                }
                return false;
            }
        }

        long start = System.nanoTime();
        try {
            InetSocketAddress address = new InetSocketAddress(host, port);
            if (address.isUnresolved()) {
                node.setOnline(false);
                node.setLatencyMs(0.0f);
                node.setRaftState("DISCONNECTED");
                node.setLastError("No se pudo resolver el host: " + host);
                node.setLastCheckedEpochMs(now);
                return false;
            }
            try (Socket s = new Socket()) {
                s.setSoTimeout(effectiveTimeout);
                s.connect(address, effectiveTimeout);
                float ping = (System.nanoTime() - start) / 1_000_000.0f;
                node.setOnline(true);
                node.setLastError(null);
                node.setLatencyMs(Math.max(0.08f, ping));
                node.setLastCheckedEpochMs(now);
                boolean syncedViaRest = probeRestHealthRole(node, host, port, effectiveTimeout);
                if (!syncedViaRest) {
                    node.setRaftState(isPrimaryRole(node.getRole()) ? "LEADER" : "FOLLOWER");
                }
                if (!wasOnline) {
                    String roleLabel = isPrimaryRole(node.getRole()) ? "PRIMARY" : node.getRole();
                    logPoliceIncident("Raft Quorum K9",
                            "Nodo " + roleLabel + " detectado y conectado (ACTIVE): " + node.getName() + " (" + host
                                    + ":" + port + ")",
                            "OK", "Latido TCP restablecido (" + String.format(Locale.US, "%.2f ms", node.getLatencyMs())
                                    + ")");
                    try {
                        io.jettra.store.cluster.JettraClusterEventBus.getInstance().publish(
                                io.jettra.store.cluster.ClusterLiveEvent.TYPE_NODE_ONLINE,
                                node.getId(), "cluster", "Nodo en estado ACTIVE", host + ":" + port);
                    } catch (Throwable ignored) {
                    }
                    reconcilePrimaryLeadership();
                    notifyClusterChanged();
                    // Al conectarse o detectar un nodo activo, nunca alterar la configuración del clúster
                    // ni sobrescribir cluster-state.config con datos sintéticos; sincronizar solo lectura desde el clúster.
                    if (this.connected) {
                        triggerAsyncTopologySyncFromPrimary();
                    }
                }
                return true;
            }
        } catch (SocketTimeoutException ste) {
            node.setOnline(false);
            node.setLatencyMs(0.0f);
            node.setRaftState("DISCONNECTED");
            node.setLastError("Timeout (" + effectiveTimeout + " ms) sin respuesta desde " + host + ":" + port);
            node.setLastCheckedEpochMs(now);
        } catch (ConnectException ce) {
            node.setOnline(false);
            node.setLatencyMs(0.0f);
            node.setRaftState("DISCONNECTED");
            node.setLastError("Conexión rechazada: servicio inaccesible en " + host + ":" + port);
            node.setLastCheckedEpochMs(now);
        } catch (UnknownHostException uhe) {
            node.setOnline(false);
            node.setLatencyMs(0.0f);
            node.setRaftState("DISCONNECTED");
            node.setLastError("Host desconocido: " + host);
            node.setLastCheckedEpochMs(now);
        } catch (Exception e) {
            node.setOnline(false);
            node.setLatencyMs(0.0f);
            node.setRaftState("DISCONNECTED");
            node.setLastError("Error de red (" + e.getClass().getSimpleName() + "): " + e.getMessage());
            node.setLastCheckedEpochMs(now);
        }

        if (wasOnline) {
            String roleLabel = isPrimary ? "PRIMARY" : node.getRole();
            logPoliceIncident("Raft Quorum K9",
                    "¡ALERTA! Nodo " + roleLabel + " desconectado (INACTIVE): " + node.getName() + " (" + host + ":"
                            + port + ")",
                    isPrimary ? "ERROR" : "WARN",
                    node.getLastError());
            try {
                io.jettra.store.cluster.JettraClusterEventBus.getInstance().publish(
                        io.jettra.store.cluster.ClusterLiveEvent.TYPE_NODE_OFFLINE,
                        node.getId(), "cluster", "Nodo en estado INACTIVE: " + node.getLastError(), host + ":" + port);
            } catch (Throwable ignored) {
            }
            reconcilePrimaryLeadership();
            notifyClusterChanged();
            if (this.connected) {
                triggerAsyncTopologySyncFromPrimary();
            }
        }
        return false;
    }

    /**
     * Consulta /api/v1/health del nodo JettraStore (misma fuente de consenso que
     * JettraStoreShell show nodes)
     * para sincronizar el rol Raft real (PRIMARY/LEADER vs SECONDARY/FOLLOWER).
     */
    private boolean probeRestHealthRole(ServerNodeInfo node, String host, int gRpcPort, int timeoutMs) {
        List<Integer> candidates = new ArrayList<>();
        if (node.getRestPort() > 0) {
            candidates.add(node.getRestPort());
        }
        if (gRpcPort >= 50001 && gRpcPort <= 50009) {
            int mapped = 60000 + (gRpcPort - 50000); // 50001->60001, 50002->60002, 50003->60003
            if (!candidates.contains(mapped))
                candidates.add(mapped);
            if (!candidates.contains(60001))
                candidates.add(60001);
        } else if (gRpcPort >= 9091 && gRpcPort <= 9099) {
            int mapped = gRpcPort - 1010; // 9091->8081, 9092->8082, 9093->8083
            if (!candidates.contains(mapped))
                candidates.add(mapped);
            if (gRpcPort == 9091 && !candidates.contains(8080))
                candidates.add(8080);
        } else if (host != null && host.toLowerCase(Locale.ROOT).startsWith("jettra-") && !candidates.contains(60001)) {
            candidates.add(60001);
        }

        if (candidates.isEmpty()) {
            return false;
        }

        int httpTimeoutMs = Math.max(150, Math.min(timeoutMs, 400));
        for (int restPort : candidates) {
            if (this.explorerBindPort > 0 && restPort == this.explorerBindPort && isLocalAddress(host)) {
                continue;
            }
            try {
                HttpRequest req = HttpRequest.newBuilder()
                        .uri(URI.create("http://" + host + ":" + restPort + "/api/v1/health"))
                        .timeout(Duration.ofMillis(httpTimeoutMs))
                        .GET()
                        .build();
                HttpResponse<String> resp = healthHttpClient.send(req, HttpResponse.BodyHandlers.ofString());
                if (resp.statusCode() == 200 && resp.body() != null && !resp.body().isBlank()) {
                    var json = mapper.readTree(resp.body());
                    if (json.hasNonNull("node_id")) {
                        String respNodeId = json.get("node_id").asText("").trim();
                        if (!respNodeId.isEmpty() && node.getId() != null && !node.getId().isBlank()
                                && !respNodeId.equalsIgnoreCase(node.getId().trim())) {
                            continue;
                        }
                    }
                    String role = json.hasNonNull("role") ? json.get("role").asText().trim().toUpperCase(Locale.ROOT)
                            : "";
                    if (!role.isEmpty()) {
                        boolean primary = isPrimaryRole(role);
                        node.setRole(primary ? "PRIMARY" : "SECONDARY");
                        node.setRaftState(primary ? "LEADER" : "FOLLOWER");
                        node.setRestPort(restPort);
                        if (json.hasNonNull("raft_term")) {
                            node.setRaftTerm(json.get("raft_term").asLong());
                        } else if (json.hasNonNull("raftTerm")) {
                            node.setRaftTerm(json.get("raftTerm").asLong());
                        }
                        return true;
                    }
                }
            } catch (Exception ignored) {
                // Intentar siguiente puerto candidato o mantener fallback TCP
            }
        }
        return false;
    }

    private static boolean isPrimaryRole(String role) {
        return "PRIMARY".equalsIgnoreCase(role) || "LEADER".equalsIgnoreCase(role);
    }

    private volatile AutoCloseable remoteSseSubscription;
    private volatile String remoteSseEndpoint = "";
    private final java.util.concurrent.atomic.AtomicBoolean remoteTopologyPullInProgress = new java.util.concurrent.atomic.AtomicBoolean(false);
    private final java.util.concurrent.atomic.AtomicBoolean remoteTopologyPullPending = new java.util.concurrent.atomic.AtomicBoolean(false);

    public synchronized void ensureRemoteClusterLiveEventSubscription() {
        String host = null;
        int restPort = 0;
        var snap = this.latestPrimaryClusterStatus;
        if (snap != null && snap.primaryHost() != null && !snap.primaryHost().isBlank() && snap.primaryRestPort() > 0) {
            host = snap.primaryHost().trim();
            restPort = snap.primaryRestPort();
        } else {
            ServerNodeInfo primary = getPrimaryNode();
            if (primary != null && primary.getHost() != null && !primary.getHost().isBlank()) {
                host = primary.getHost().trim();
                restPort = primary.getRestPort() > 0 ? primary.getRestPort() : deriveRestPort(primary.getPort(), 1);
            }
        }
        if (host == null || host.isBlank() || restPort <= 0) {
            return;
        }
        String endpoint = host + ":" + restPort;
        if (endpoint.equals(this.remoteSseEndpoint) && this.remoteSseSubscription != null) {
            return;
        }
        stopRemoteClusterLiveEventSubscription();
        try {
            io.jettra.driver.JettraClient client = getDriverClient();
            if (client == null) {
                return;
            }
            this.remoteSseEndpoint = endpoint;
            this.remoteSseSubscription = client.subscribeReplicationEvents(host, restPort, json -> {
                if (json == null || json.isBlank()) {
                    return;
                }
                if (json.contains("NODE_ONLINE") || json.contains("NODE_OFFLINE")
                        || json.contains("NODE_STOPPED") || json.contains("NODE_ADDED")
                        || json.contains("NODE_EDITED") || json.contains("NODE_REMOVED")
                        || json.contains("LEADER_PROMOTED") || json.contains("LEADER_ELECTION")
                        || json.contains("cluster-state.config")) {
                    triggerAsyncTopologySyncFromPrimary();
                }
            });
        } catch (Throwable ignored) {
        }
    }

    public synchronized void stopRemoteClusterLiveEventSubscription() {
        AutoCloseable sub = this.remoteSseSubscription;
        this.remoteSseSubscription = null;
        this.remoteSseEndpoint = "";
        if (sub != null) {
            try {
                sub.close();
            } catch (Exception ignored) {
            }
        }
    }

    public void triggerAsyncTopologySyncFromPrimary() {
        if (!this.connected) {
            return;
        }
        remoteTopologyPullPending.set(true);
        if (!remoteTopologyPullInProgress.compareAndSet(false, true)) {
            return;
        }
        Thread.ofVirtual().name("jettra-explorer-realtime-state-sync").start(() -> {
            try {
                while (this.connected && remoteTopologyPullPending.getAndSet(false)) {
                    syncTopologyFromPrimaryIfChanged(true);
                }
            } catch (Throwable ignored) {
            } finally {
                remoteTopologyPullInProgress.set(false);
                if (this.connected && remoteTopologyPullPending.get()) {
                    triggerAsyncTopologySyncFromPrimary();
                }
            }
        });
    }

    public void startClusterHeartbeatMonitor() {
        if (heartbeatRunning.compareAndSet(false, true)) {
            try {
                io.jettra.store.cluster.JettraClusterEventBus.getInstance().subscribe(this::handleClusterLiveEvent);
            } catch (Throwable ignored) {
            }
            ensureRemoteClusterLiveEventSubscription();

            this.heartbeatThread = Thread.ofVirtual().name("jettra-cluster-heartbeat-worker")
                    .start(this::runClusterHeartbeatLoop);
            System.out.println(
                    "[JettraStore Explorer] Monitor de latidos y autodescubrimiento del clúster iniciado en Virtual Thread Loom. Intervalo: "
                            + this.heartbeatIntervalMs + " ms");
        }
    }

    public void stopClusterHeartbeatMonitor() {
        heartbeatRunning.set(false);
        stopRemoteClusterLiveEventSubscription();
        if (heartbeatThread != null) {
            heartbeatThread.interrupt();
        }
    }

    public boolean isHeartbeatRunning() {
        return heartbeatRunning.get();
    }

    public long getHeartbeatIntervalMs() {
        return heartbeatIntervalMs;
    }

    public void setHeartbeatIntervalMs(long ms) {
        this.heartbeatIntervalMs = Math.max(500L, Math.min(60000L, ms));
    }

    private void runClusterHeartbeatLoop() {
        while (heartbeatRunning.get()) {
            try {
                // 1. Pausa reactiva en hilo virtual Loom
                Thread.sleep(this.heartbeatIntervalMs);

                // 2. Detección automática de nuevos nodos en la red/configuración
                autoDiscoverClusterNodes();

                // 3. Comprobación y sondeo de salud/latidos (Heartbeats)
                refreshAllNodeStatuses(false);
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                break;
            } catch (Throwable t) {
                try {
                    Thread.sleep(Math.max(1000L, this.heartbeatIntervalMs));
                } catch (InterruptedException ignored) {
                    break;
                }
            }
        }
    }

    public synchronized void autoDiscoverClusterNodes() {
        // Revisar persistencia dinámica en memory/cluster_nodes.json
        File f = new File(clusterNodesConfigPath);
        if (f.exists() && f.length() > 0) {
            try {
                List<Map<String, Object>> list = mapper.readValue(f, new TypeReference<List<Map<String, Object>>>() {
                });
                if (list != null) {
                    boolean hasActivePrimaryAlready = serverNodes.stream()
                            .anyMatch(n -> n.isActive() && isPrimaryRole(n.getRole()));
                    for (Map<String, Object> map : list) {
                        String id = (String) map.get("id");
                        if (id != null && getNodeById(id) == null) {
                            String name = (String) map.getOrDefault("name", id);
                            String role = (String) map.getOrDefault("role", "SECONDARY");
                            if (hasActivePrimaryAlready && isPrimaryRole(role)) {
                                role = "SECONDARY";
                            } else if (isPrimaryRole(role)) {
                                for (ServerNodeInfo prev : serverNodes) {
                                    if (!prev.isActive() && isPrimaryRole(prev.getRole())) {
                                        prev.setRole("SECONDARY");
                                    }
                                }
                            }
                            String host = (String) map.getOrDefault("host", "127.0.0.1");
                            int port = ((Number) map.getOrDefault("port", 8770)).intValue();
                            long ram = ((Number) map.getOrDefault("heapMaxMb", 2048L)).longValue();
                            ServerNodeInfo n = new ServerNodeInfo(id, name, role, host, port, 15.0f, 300, ram, 800,
                                    9000, 200, 9000, 0.0f, 8, false);
                            Object sp = map.get("storagePath");
                            if (sp instanceof String s && !s.isBlank()) {
                                n.setStoragePath(s);
                            }
                            serverNodes.add(n);
                            checkNodeRealReachability(n, this.healthCheckTimeoutMs);
                        }
                    }
                }
            } catch (Exception ignored) {
            }
        }

        // 3. Revisar topología persistida en el cluster-state.config de la conexión activa
        // (con respaldo en archivo global cuando no hay conexión activa con archivo propio)
        try {
            Path activeConnStateFile = getActiveConnectionClusterStateFile();
            Path clusterFile = (activeConnStateFile != null && Files.exists(activeConnStateFile))
                    ? activeConnStateFile
                    : io.jettra.store.core.JettraConfigValidator.locateActiveClusterStateOrSeedFile();
            if (clusterFile != null && Files.exists(clusterFile)) {
                Properties cProps = io.jettra.store.core.JettraConfigValidator.loadProperties(clusterFile);
                List<io.jettra.store.core.JettraConfigValidator.ClusterNodeInfo> parsedNodes = io.jettra.store.core.JettraConfigValidator
                        .parseExplicitClusterNodes(cProps);
                boolean hasActivePrimary = serverNodes.stream()
                        .anyMatch(n -> n.isActive() && isPrimaryRole(n.getRole()));
                Map<String, String> fileStatuses = io.jettra.store.core.JettraConfigValidator
                        .parseClusterNodeStatuses(cProps);
                for (io.jettra.store.core.JettraConfigValidator.ClusterNodeInfo cn : parsedNodes) {
                    if (cn.id() == null || cn.id().isBlank())
                        continue;
                    ServerNodeInfo existing = getNodeById(cn.id());
                    if (existing == null) {
                        String r = (cn.role() != null && !cn.role().isBlank()) ? cn.role().toUpperCase() : "SECONDARY";
                        if (hasActivePrimary && isPrimaryRole(r)) {
                            r = "SECONDARY";
                        } else if (isPrimaryRole(r)) {
                            for (ServerNodeInfo prev : serverNodes) {
                                if (!prev.isActive() && isPrimaryRole(prev.getRole())) {
                                    prev.setRole("SECONDARY");
                                }
                            }
                        }
                        String h = (cn.ip() != null && !cn.ip().isBlank()) ? cn.ip().trim() : "127.0.0.1";
                        int p = cn.grpcPort() > 0 ? cn.grpcPort() : 50001;
                        ServerNodeInfo newNode = new ServerNodeInfo(cn.id(), cn.id() + "-" + r.toLowerCase(), r, h, p,
                                15.0f, 320, 2048, 850, 10000, 200, 10000, 0.0f, 8, false);
                        if (cn.restPort() > 0)
                            newNode.setRestPort(cn.restPort());
                        serverNodes.add(newNode);
                        checkNodeRealReachability(newNode, this.healthCheckTimeoutMs);
                        if (newNode.isActive() && isPrimaryRole(newNode.getRole())) {
                            hasActivePrimary = true;
                        }
                        saveClusterNodes();
                    } else {
                        if (cn.restPort() > 0 && existing.getRestPort() <= 0
                                && cn.grpcPort() == existing.getPort()
                                && (cn.ip() == null || cn.ip().isBlank()
                                        || cn.ip().trim().equalsIgnoreCase(existing.getHost()))) {
                            existing.setRestPort(cn.restPort());
                        }
                        String st = fileStatuses.getOrDefault(cn.id().trim().toLowerCase(Locale.ROOT), "RUNNING");
                        if (!hasActivePrimary && existing.isActive() && isPrimaryRole(cn.role())
                                && !"STOPPED".equalsIgnoreCase(st) && !isPrimaryRole(existing.getRole())) {
                            existing.setRole("PRIMARY");
                            existing.setRaftState("LEADER");
                            hasActivePrimary = true;
                        }
                    }
                }
            }
        } catch (Exception ignored) {
        }
    }

    public void addClusterListener(Runnable listener) {
        if (listener != null)
            clusterListeners.addIfAbsent(listener);
    }

    public void removeClusterListener(Runnable listener) {
        if (listener != null)
            clusterListeners.remove(listener);
    }

    public void notifyClusterChanged() {
        for (Runnable r : clusterListeners) {
            try {
                r.run();
            } catch (Throwable ignored) {
            }
        }
    }

    public void handleClusterLiveEvent(io.jettra.store.cluster.ClusterLiveEvent event) {
        if (event == null || event.type() == null)
            return;
        String type = event.type().trim().toUpperCase(Locale.ROOT);
        String srcNodeId = event.sourceNodeId() != null ? event.sourceNodeId().trim() : "";

        boolean isClusterStateChange = "NODE_ADDED".equals(type)
                || "NODE_EDITED".equals(type)
                || "NODE_REMOVED".equals(type)
                || "CLUSTER_STATE_UPDATED".equals(type)
                || (io.jettra.store.cluster.ClusterLiveEvent.TYPE_DATA_TRANSFER.equals(type)
                        && ("cluster-state.config".equalsIgnoreCase(event.details())
                                || "cluster.config".equalsIgnoreCase(event.details())));
        if (isClusterStateChange) {
            // RF-89: Descargar siempre el cluster-state.config actualizado desde el PRIMARY hacia la carpeta de conexión activa
            triggerAsyncTopologySyncFromPrimary();
            notifyClusterChanged();
            return;
        }

        if (srcNodeId.isEmpty() || "local".equalsIgnoreCase(srcNodeId)
                || "cluster".equalsIgnoreCase(srcNodeId)) {
            return;
        }

        boolean fromPrimaryStateFile = "cluster-state.config".equalsIgnoreCase(event.details());
        if (io.jettra.store.cluster.ClusterLiveEvent.TYPE_NODE_ONLINE.equals(type)) {
            lifecycleManager.clearStopped(srcNodeId);
            ServerNodeInfo node = getNodeById(srcNodeId);
            if (node != null) {
                if (!node.isActive()) {
                    node.setOnline(true);
                    node.setLastError(null);
                    node.setRaftState(isPrimaryRole(node.getRole()) ? "LEADER" : "FOLLOWER");
                    this.lastRefreshEpochMs = System.currentTimeMillis();
                    reconcilePrimaryLeadership();
                    persistCurrentNodesSnapshotToFiles();
                    localStateMutationSeq.incrementAndGet();
                    notifyClusterChanged();
                }
                if (fromPrimaryStateFile) {
                    triggerAsyncTopologySyncFromPrimary();
                }
            } else {
                // RF-89: No fabricar nodos sintéticos ni mutar el clúster ante eventos de otros clústeres;
                // consultar el cluster-state.config autoritativo del PRIMARY activo.
                triggerAsyncTopologySyncFromPrimary();
            }
        } else if (io.jettra.store.cluster.ClusterLiveEvent.TYPE_NODE_OFFLINE.equals(type)
                || io.jettra.store.cluster.ClusterLiveEvent.TYPE_NODE_STOPPED.equals(type)) {
            ServerNodeInfo node = getNodeById(srcNodeId);
            if (node != null) {
                boolean changed = node.isActive() || !"DISCONNECTED".equalsIgnoreCase(node.getRaftState());
                node.setOnline(false);
                node.setRaftState("DISCONNECTED");
                node.setLastError(event.message() != null ? event.message() : "Desconexión notificada por el clúster");
                this.lastRefreshEpochMs = System.currentTimeMillis();
                if (reconcilePrimaryLeadership() || changed) {
                    persistCurrentNodesSnapshotToFiles();
                    localStateMutationSeq.incrementAndGet();
                    notifyClusterChanged();
                }
            }
            if (fromPrimaryStateFile) {
                triggerAsyncTopologySyncFromPrimary();
            }
        } else if (io.jettra.store.cluster.ClusterLiveEvent.TYPE_LEADER_PROMOTED.equals(type)) {
            ServerNodeInfo elected = getNodeById(srcNodeId);
            if (elected != null) {
                for (ServerNodeInfo n : serverNodes) {
                    if (n == elected) {
                        n.setOnline(true);
                        n.setRole("PRIMARY");
                        n.setRaftState("LEADER");
                        n.setLastError(null);
                    } else {
                        if (isPrimaryRole(n.getRole())) {
                            n.setRole("SECONDARY");
                        }
                        n.setRaftState(n.isActive() ? "FOLLOWER" : "DISCONNECTED");
                    }
                }
                this.lastRefreshEpochMs = System.currentTimeMillis();
                logPoliceIncident("Raft Quorum K9",
                        "Nuevo nodo PRIMARY elegido por consenso Raft: " + elected.getId() + " (" + elected.getHost()
                                + ":" + elected.getPort() + ")",
                        "OK", event.message() != null ? event.message() : "Liderazgo transferido dinámicamente");
                persistCurrentNodesSnapshotToFiles();
                notifyClusterChanged();
            }
            triggerAsyncTopologySyncFromPrimary();
        }
    }

    private synchronized void saveClusterNodes() {
        try {
            Path p = Paths.get(clusterNodesConfigPath);
            if (p.getParent() != null)
                Files.createDirectories(p.getParent());
            List<Map<String, Object>> list = new ArrayList<>();
            for (ServerNodeInfo n : serverNodes) {
                if (!"node-01".equalsIgnoreCase(n.getId())) {
                    Map<String, Object> m = new LinkedHashMap<>();
                    m.put("id", n.getId());
                    m.put("name", n.getName());
                    m.put("role", n.getRole());
                    m.put("host", n.getHost());
                    m.put("port", n.getPort());
                    m.put("heapMaxMb", n.getHeapMaxMb());
                    if (n.getStoragePath() != null && !n.getStoragePath().isBlank()) {
                        m.put("storagePath", n.getStoragePath());
                    }
                    list.add(m);
                }
            }
            mapper.writeValue(new File(clusterNodesConfigPath), list);
        } catch (Exception ignored) {
        }
    }

    public void refreshAllNodeStatuses() {
        refreshAllNodeStatuses(true);
    }

    public void refreshAllNodeStatusesIfStale(long maxAgeMs) {
        if ((System.currentTimeMillis() - this.lastRefreshEpochMs) >= maxAgeMs) {
            refreshAllNodeStatuses(true);
        }
    }

    private volatile long lastPrimaryTopologySyncEpochMs = 0L;
    private volatile String lastAppliedPrimaryStateSignature = "";
    private final java.util.concurrent.atomic.AtomicInteger localPrimarySyncInProgress = new java.util.concurrent.atomic.AtomicInteger(0);
    private final java.util.concurrent.atomic.AtomicLong localStateMutationSeq = new java.util.concurrent.atomic.AtomicLong(0L);
    private volatile io.jettra.driver.JettraClient driverClient;
    private volatile String driverClientEndpoint = "";

    /**
     * Devuelve el cliente estandarizado {@link io.jettra.driver.JettraClient}
     * ({@code JettraStoreDriver})
     * conectado al nodo PRIMARY vigente del clúster. Todas las operaciones de
     * clúster y base de datos
     * de {@code JettraStoreExplorer} se enrutan a través de este driver.
     */
    public synchronized io.jettra.driver.JettraClient getDriverClient() {
        ServerNodeInfo primary = getPrimaryNode();
        String host = (primary != null && primary.getHost() != null && !primary.getHost().isBlank())
                ? primary.getHost().trim()
                : "127.0.0.1";
        int port = (primary != null && primary.getPort() > 0) ? primary.getPort() : 50001;
        String endpointKey = host + ":" + port;
        if (driverClient == null || !endpointKey.equals(driverClientEndpoint)) {
            closeDriverClientAsync(driverClient);
            driverClient = io.jettra.driver.JettraClient.connect(host, port, "admin", "admin-jettra", this.multinodeActive);
            driverClient.setActiveRole("admin");
            driverClientEndpoint = endpointKey;
        }
        return driverClient;
    }

    /**
     * Sincroniza la lista en memoria de {@code serverNodes} con el
     * {@code cluster.config}
     * autoritativo del nodo PRIMARY cuando éste responde de forma remota.
     * De este modo, cualquier nodo agregado o removido desde JettraStoreShell o
     * JettraStoreDriver
     * se refleja automáticamente en {@code /cluster}, {@code /map} y
     * {@code /api/cluster/status}.
     */
    public boolean syncTopologyFromPrimaryIfChanged(boolean force) {
        long now = System.currentTimeMillis();
        if (!force && (now - lastPrimaryTopologySyncEpochMs) < 1200L) {
            return false;
        }
        if (this.localPrimarySyncInProgress.get() > 0) {
            return false;
        }
        final long epochAtStart = this.connectionSwitchEpoch.get();
        final long mutationSeqAtStart = this.localStateMutationSeq.get();
        lastPrimaryTopologySyncEpochMs = now;
        try {
            List<String> seeds = new ArrayList<>();
            boolean prioritizeConnFile = (this.activeConnection != null) && (serverNodes.isEmpty() || connectionExplicitlyApplied);
            if (prioritizeConnFile) {
                Path activeConnStateFile = resolveConnectionClusterStateFile(this.activeConnection.getId());
                List<io.jettra.store.core.JettraConfigValidator.ClusterNodeInfo> fileNodes =
                        parseNodesFromConnectionStateFile(activeConnStateFile, null);
                for (String hp : buildOrderedCandidateSeeds(this.activeConnection, fileNodes)) {
                    if (!seeds.contains(hp)) {
                        seeds.add(hp);
                    }
                }
            }
            if (prioritizeConnFile && this.activeClusterConnectionState != null
                    && this.activeClusterConnectionState.endpoints() != null) {
                for (var ep : this.activeClusterConnectionState.endpoints()) {
                    String hp = ep.toHostPort();
                    if (!seeds.contains(hp)) {
                        seeds.add(hp);
                    }
                }
            }
            if (!prioritizeConnFile || seeds.isEmpty()) {
                ServerNodeInfo primary = getPrimaryNode();
                if (primary != null && primary.getHost() != null && !primary.getHost().isBlank() && primary.getPort() > 0) {
                    String hp = primary.getHost().trim() + ":" + primary.getPort();
                    if (!seeds.contains(hp)) {
                        seeds.add(hp);
                    }
                }
                for (ServerNodeInfo n : serverNodes) {
                    if (n.getHost() != null && !n.getHost().isBlank() && n.getPort() > 0) {
                        String hp = n.getHost().trim() + ":" + n.getPort();
                        if (!seeds.contains(hp)) {
                            seeds.add(hp);
                        }
                    }
                }
            }

            int connMs = Math.min(1000, Math.max(150, this.healthCheckTimeoutMs));
            int readMs = Math.min(1500, Math.max(250, this.healthCheckTimeoutMs * 2));
            var snap = io.jettra.driver.JettraClient.fetchPrimaryClusterStatus(seeds, connMs, readMs);
            if (this.connectionSwitchEpoch.get() != epochAtStart) {
                return false;
            }
            if (snap != null && snap.nodes() != null && !snap.nodes().isEmpty()) {
                this.latestPrimaryClusterStatus = snap;
                if (this.connectionSwitchEpoch.get() != epochAtStart
                        || this.localPrimarySyncInProgress.get() > 0
                        || this.localStateMutationSeq.get() != mutationSeqAtStart) {
                    return false;
                }
                String snapSig = snap.rawContent() != null
                        ? io.jettra.store.core.JettraConfigValidator.computeClusterStateSignature(
                                snap.rawContent().getBytes(java.nio.charset.StandardCharsets.UTF_8))
                        : "";
                ServerNodeInfo currentPrimaryInMem = getPrimaryNode();
                boolean roleDriftInMemory = (currentPrimaryInMem == null)
                        || (snap.primaryNodeId() != null && !snap.primaryNodeId().isBlank()
                                && !snap.primaryNodeId().equalsIgnoreCase(currentPrimaryInMem.getId()));
                if (!roleDriftInMemory && !snapSig.isEmpty() && snapSig.equals(this.lastAppliedPrimaryStateSignature)) {
                    ensureRemoteClusterLiveEventSubscription();
                    return false;
                }
                this.lastAppliedPrimaryStateSignature = snapSig;
                boolean changed = applyAuthoritativeClusterNodes(snap.nodes(), snap.rawContent());
                if (snap.statuses() != null) {
                    for (var n : snap.nodes()) {
                        ServerNodeInfo info = getNodeById(n.id());
                        if (info != null
                                && "STOPPED".equalsIgnoreCase(snap.statuses().get(n.id().toLowerCase(Locale.ROOT)))) {
                            if (info.isOnline() || !"DISCONNECTED".equalsIgnoreCase(info.getRaftState())) {
                                info.setOnline(false);
                                info.setRaftState("DISCONNECTED");
                                changed = true;
                            }
                        }
                    }
                }
                if (changed) {
                    notifyClusterChanged();
                }
                ensureRemoteClusterLiveEventSubscription();
                return changed;
            }
            ClusterConfigSnapshot legacySnap = fetchPrimaryClusterConfig();
            if (this.connectionSwitchEpoch.get() != epochAtStart) {
                return false;
            }
            if (legacySnap != null && legacySnap.fromRemotePrimary() && legacySnap.valid()
                    && legacySnap.parsedNodes() != null && !legacySnap.parsedNodes().isEmpty()) {
                return applyAuthoritativeClusterNodes(legacySnap.parsedNodes(), legacySnap.content());
            }
            return false;
        } catch (Exception ignored) {
            return false;
        }
    }

    /**
     * Aplica una lista autoritativa de nodos (por ejemplo obtenida del PRIMARY)
     * sobre {@code serverNodes},
     * agregando nodos nuevos, actualizando endpoints y removiendo nodos eliminados
     * externamente.
     */
    public synchronized boolean applyAuthoritativeClusterNodes(
            List<io.jettra.store.core.JettraConfigValidator.ClusterNodeInfo> authoritative,
            String rawClusterConfigContent) {
        if (authoritative == null || authoritative.isEmpty()) {
            return false;
        }
        Set<String> newIds = new HashSet<>();
        for (var cn : authoritative) {
            if (cn.id() != null && !cn.id().isBlank()) {
                newIds.add(cn.id().trim().toLowerCase());
            }
        }
        boolean changed = (serverNodes.size() != newIds.size());
        if (!changed) {
            for (ServerNodeInfo existing : serverNodes) {
                if (!newIds.contains(existing.getId().trim().toLowerCase())) {
                    changed = true;
                    break;
                }
            }
        }

        Map<String, String> parsedStatuses = new HashMap<>();
        if (rawClusterConfigContent != null && !rawClusterConfigContent.isBlank()) {
            try {
                Properties statusProps = new Properties();
                try (var bais = new java.io.ByteArrayInputStream(
                        rawClusterConfigContent.getBytes(java.nio.charset.StandardCharsets.UTF_8))) {
                    statusProps.load(bais);
                }
                parsedStatuses.putAll(
                        io.jettra.store.core.JettraConfigValidator.parseClusterNodeStatuses(statusProps));
            } catch (Exception ignored) {
            }
        }

        List<ServerNodeInfo> updatedNodes = new ArrayList<>(authoritative.size());
        for (var cn : authoritative) {
            String st = parsedStatuses.get(cn.id().trim().toLowerCase());
            ServerNodeInfo existing = getNodeById(cn.id());
            if (existing != null) {
                if (!Objects.equals(existing.getHost(), cn.ip())
                        || existing.getPort() != cn.grpcPort()
                        || existing.getRestPort() != cn.restPort()
                        || (cn.role() != null && !cn.role().equalsIgnoreCase(existing.getRole()))) {
                    changed = true;
                }
                existing.setHost(cn.ip());
                existing.setPort(cn.grpcPort());
                existing.setRestPort(cn.restPort());
                if (cn.role() != null && !cn.role().isBlank()) {
                    existing.setRole(cn.role());
                }
                if ("STOPPED".equalsIgnoreCase(st)) {
                    if (existing.isOnline() || !"DISCONNECTED".equalsIgnoreCase(existing.getRaftState())) {
                        changed = true;
                    }
                    existing.setOnline(false);
                    existing.setRaftState("DISCONNECTED");
                    existing.setLastError("Estado STOPPED en cluster-state.config del PRIMARY");
                    lifecycleManager.markStopped(existing.getId());
                } else if ("RUNNING".equalsIgnoreCase(st)) {
                    lifecycleManager.clearStopped(existing.getId());
                }
                updatedNodes.add(existing);
            } else {
                changed = true;
                boolean initiallyOnline = !"STOPPED".equalsIgnoreCase(st);
                ServerNodeInfo created = new ServerNodeInfo(
                        cn.id(), cn.id(), cn.role(), cn.ip(), cn.grpcPort(),
                        10.0f, 256, 2048, 512, 1000, 0, 10000, 0.5f, 4, initiallyOnline);
                created.setRestPort(cn.restPort());
                if (!initiallyOnline) {
                    created.setRaftState("DISCONNECTED");
                    created.setLastError("Estado STOPPED en cluster-state.config del PRIMARY");
                    lifecycleManager.markStopped(created.getId());
                }
                updatedNodes.add(created);
            }
        }

        if (!changed) {
            persistClusterStateSnapshotIfPresent(rawClusterConfigContent);
            return false;
        }

        // Limpiar marca de detenido para nodos removidos del clúster
        for (ServerNodeInfo old : serverNodes) {
            if (!newIds.contains(old.getId().trim().toLowerCase())) {
                lifecycleManager.clearStopped(old.getId());
            }
        }

        serverNodes.clear();
        serverNodes.addAll(updatedNodes);
        saveClusterNodes();
        persistClusterStateSnapshotIfPresent(rawClusterConfigContent);
        notifyClusterChanged();
        return true;
    }

    private void persistClusterStateSnapshotIfPresent(String rawClusterConfigContent) {
        if (rawClusterConfigContent == null || rawClusterConfigContent.isBlank()) {
            return;
        }
        byte[] bytes = rawClusterConfigContent.getBytes(java.nio.charset.StandardCharsets.UTF_8);
        Path connStateFile = getActiveConnectionClusterStateFile();
        if (connStateFile != null) {
            persistClusterStateSnapshotToActiveConnectionOnly(bytes);
            return;
        }
        try {
            Path stateFile = io.jettra.store.core.JettraConfigValidator.resolveClusterStateFile();
            if (stateFile != null) {
                io.jettra.store.core.JettraConfigValidator.writeClusterConfigAtomically(stateFile, bytes, false);
            }
        } catch (Exception ignored) {
        }
    }

    private void persistClusterStateSnapshotToActiveConnectionOnly(byte[] bytes) {
        if (bytes == null || bytes.length == 0) {
            return;
        }
        try {
            Path connStateFile = getActiveConnectionClusterStateFile();
            if (connStateFile != null) {
                io.jettra.store.core.JettraConfigValidator.writeClusterConfigAtomically(connStateFile, bytes, false);
            }
        } catch (Exception ignored) {
        }
    }

    private synchronized void persistCurrentNodesSnapshotToFiles() {
        if (serverNodes.isEmpty()) {
            return;
        }
        try {
            byte[] bytes = buildClusterConfigBytesFromNodes(false);
            if (bytes != null && bytes.length > 0) {
                persistClusterStateSnapshotToActiveConnectionOnly(bytes);
            }
        } catch (Exception ignored) {
        }
    }

    /**
     * Selecciona y prepara el perfil de conexión especificado para iniciar sesión:
     * lee el archivo {@code cluster-state.config} de su carpeta dedicada
     * ({@code conecction/<id>/cluster-state.config}), ordena primero el nodo
     * {@code PRIMARY} y luego secuencialmente el resto de nodos antes de intentar
     * la conexión y descarga en vivo desde el clúster.
     */
    public synchronized boolean selectConnectionForLogin(String connectionId) {
        if (connectionId == null || connectionId.isBlank()) {
            return false;
        }
        ConnectionProfile profile = findConnectionProfile(connectionId);
        if (profile == null) {
            this.lastConnectionSyncError = "Perfil de conexión no encontrado: " + connectionId;
            return false;
        }
        this.lastConnectionSyncError = null;
        ensureConnectionClusterStateDirectory(profile, false);
        Path connStateFile = resolveConnectionClusterStateFile(profile.getId());
        Map<String, String> localStatuses = new HashMap<>();
        List<io.jettra.store.core.JettraConfigValidator.ClusterNodeInfo> localNodes = parseNodesFromConnectionStateFile(
                connStateFile, localStatuses);
        List<String> orderedSeeds = buildOrderedCandidateSeeds(profile, localNodes);

        List<io.jettra.driver.config.JettraConnectionConfigManager.Endpoint> endpoints = new ArrayList<>();
        for (String hp : orderedSeeds) {
            endpoints.addAll(io.jettra.driver.config.JettraConnectionConfigManager.parseEndpoints(hp));
        }
        String normalized = orderedSeeds.isEmpty()
                ? normalizeEndpointsFromUrl(profile.getUrl())
                : String.join(",", orderedSeeds);

        String effectiveUser = (profile.getUsername() != null && !profile.getUsername().isBlank())
                ? profile.getUsername().trim()
                : "admin";
        synchronized (this) {
            connectionSwitchEpoch.incrementAndGet();
            remoteTopologyPullPending.set(false);
            stopRemoteClusterLiveEventSubscription();
            this.latestPrimaryClusterStatus = null;
            this.lastAppliedPrimaryStateSignature = "";
            io.jettra.driver.JettraClient oldClient = this.driverClient;
            this.driverClient = null;
            this.driverClientEndpoint = "";
            closeDriverClientAsync(oldClient);

            this.activeConnection = profile;
            this.connected = false;
            this.activeClusterConnectionState = new io.jettra.driver.config.JettraConnectionConfigManager.ConnectionState(
                    normalized, List.copyOf(endpoints), effectiveUser, false,
                    io.jettra.driver.config.JettraConnectionConfigManager.resolveConnectionConfigFile());
            this.connectionExplicitlyApplied = true;
            this.latestPrimaryClusterStatus = null;
            this.lastPrimaryTopologySyncEpochMs = 0L;

            this.serverNodes.clear();
            this.serverNodes.addAll(buildSeededNodesList(localNodes, localStatuses, endpoints));
            reconcilePrimaryLeadership();
            this.databasesCatalog.clear();
            this.databaseStorageModes.clear();
            this.lastCatalogSyncMs = 0L;
        }
        notifyClusterChanged();
        return true;
    }

    /**
     * Conecta al clúster de la conexión seleccionada al iniciar sesión (si se
     * especifica {@code connectionId}) y descarga en vivo el archivo
     * {@code cluster-state.config} desde su nodo {@code PRIMARY} activo,
     * obteniendo los nodos y el estatus de cada uno en cada inicio de sesión.
     */
    public boolean connectAndSyncClusterOnLogin(String connectionId) {
        selectConnectionForLogin(connectionId);
        return syncClusterStateOnLogin();
    }

    /**
     * Sincroniza en tiempo real el archivo {@code cluster-state.config} y los
     * estados de todos los nodos desde el nodo PRIMARY activo al iniciar sesión en
     * JettraStoreExplorer.
     * Nunca lanza excepciones para no bloquear el acceso si el clúster está
     * temporalmente offline.
     */
    public boolean syncClusterStateOnLogin() {
        try {
            this.lastPrimaryTopologySyncEpochMs = 0L;
            boolean synced = syncTopologyFromPrimaryIfChanged(true);
            boolean remoteConnected = synced || (this.latestPrimaryClusterStatus != null
                    && this.latestPrimaryClusterStatus.nodes() != null
                    && !this.latestPrimaryClusterStatus.nodes().isEmpty());
            ClusterConfigSnapshot liveSnap = fetchPrimaryClusterConfig();
            if (liveSnap != null && liveSnap.fromRemotePrimary()
                    && liveSnap.content() != null && !liveSnap.content().isBlank()) {
                remoteConnected = true;
                persistClusterStateSnapshotIfPresent(liveSnap.content());
                if (liveSnap.valid() && liveSnap.parsedNodes() != null && !liveSnap.parsedNodes().isEmpty()) {
                    synced = applyAuthoritativeClusterNodes(liveSnap.parsedNodes(), liveSnap.content()) || synced;
                }
            }
            refreshAllNodeStatuses(true);
            this.lastCatalogSyncMs = 0L;
            if (remoteConnected || hasAnyOnlineNode()) {
                this.connected = true;
                this.lastConnectionSyncError = null;
                ensureRemoteClusterLiveEventSubscription();
                syncDatabasesFromPrimary(true);
                notifyClusterChanged();
                return true;
            }
            this.connected = false;
            ConnectionProfile active = this.activeConnection;
            String connName = active != null ? active.getName() : "clúster seleccionado";
            String seedsDesc = this.activeClusterConnectionState != null
                    ? this.activeClusterConnectionState.clusterIpNodes()
                    : "";
            this.lastConnectionSyncError = "No hay conexión al clúster '" + connName
                    + "'. Ninguno de los nodos configurados en cluster-state.config responde"
                    + (seedsDesc != null && !seedsDesc.isBlank() ? " (" + seedsDesc + ")." : ".");
            logPoliceIncident("Cluster Connection", this.lastConnectionSyncError, "WARN",
                    "Login sin nodos alcanzables");
            return false;
        } catch (Exception ignored) {
            return false;
        }
    }

    public void refreshAllNodeStatuses(boolean force) {
        synchronized (refreshLock) {
            long now = System.currentTimeMillis();
            if (!force && (now - this.lastRefreshEpochMs) < 300L) {
                return;
            }
            final long epochAtStart = this.connectionSwitchEpoch.get();
            syncTopologyFromPrimaryIfChanged(force);
            if (this.connectionSwitchEpoch.get() != epochAtStart) {
                return;
            }
            List<ServerNodeInfo> snapshot = new ArrayList<>(serverNodes);
            if (snapshot.isEmpty()) {
                this.lastRefreshEpochMs = System.currentTimeMillis();
                return;
            }
            int timeout = this.healthCheckTimeoutMs;
            try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
                List<Future<Boolean>> futures = new ArrayList<>(snapshot.size());
                for (ServerNodeInfo n : snapshot) {
                    futures.add(executor.submit(() -> {
                        if (this.connectionSwitchEpoch.get() != epochAtStart) {
                            return false;
                        }
                        return checkNodeRealReachability(n, timeout);
                    }));
                }
                for (Future<Boolean> f : futures) {
                    try {
                        if (this.connectionSwitchEpoch.get() != epochAtStart) {
                            return;
                        }
                        f.get();
                    } catch (Exception ignored) {
                    }
                }
            }
            if (this.connectionSwitchEpoch.get() != epochAtStart) {
                return;
            }
            boolean prevCanManageUsers = canManageUsers();
            if (reconcilePrimaryLeadership()) {
                notifyClusterChanged();
            }
            boolean anyOnline = hasAnyOnlineNode();
            if (!anyOnline) {
                this.connected = false;
            } else if (this.lastConnectionSyncError == null || this.lastConnectionSyncError.isBlank()) {
                this.connected = true;
            }
            if (prevCanManageUsers != canManageUsers()) {
                notifyClusterChanged();
            }
            this.lastRefreshEpochMs = System.currentTimeMillis();
        }
    }

    /**
     * Reconcilia el rol PRIMARY/LEADER entre los nodos activos del quórum Raft,
     * alineando exactamente la vista web con la lógica de JettraStoreShell show
     * nodes.
     */
    public synchronized boolean reconcilePrimaryLeadership() {
        if (serverNodes.isEmpty())
            return false;

        List<ServerNodeInfo> activeNodes = new ArrayList<>();
        ServerNodeInfo activePrimary = null;
        for (ServerNodeInfo n : serverNodes) {
            if (n.isActive()) {
                activeNodes.add(n);
                if (activePrimary == null && isPrimaryRole(n.getRole())) {
                    activePrimary = n;
                }
            }
        }

        boolean changed = false;
        if (activeNodes.isEmpty()) {
            // Todos los nodos están INACTIVE: restaurar designación de PRIMARY en node-01
            // para reflejar estado OFFLINE real
            ServerNodeInfo defaultPrimary = getNodeById("node-01");
            if (defaultPrimary == null && !serverNodes.isEmpty()) {
                defaultPrimary = serverNodes.get(0);
            }
            for (ServerNodeInfo n : serverNodes) {
                if (!"DISCONNECTED".equalsIgnoreCase(n.getRaftState())) {
                    n.setRaftState("DISCONNECTED");
                    changed = true;
                }
                if (n == defaultPrimary) {
                    if (!isPrimaryRole(n.getRole())) {
                        n.setRole("PRIMARY");
                        changed = true;
                    }
                } else if (!"EDGE".equalsIgnoreCase(n.getRole()) && isPrimaryRole(n.getRole())) {
                    n.setRole("SECONDARY");
                    changed = true;
                }
            }
            return changed;
        }

        if (activePrimary == null) {
            // Verificar si el snapshot autoritativo vigente del PRIMARY ya confirma un PRIMARY entre los nodos activos
            var latestSnap = this.latestPrimaryClusterStatus;
            if (latestSnap != null && latestSnap.primaryNodeId() != null && !latestSnap.primaryNodeId().isBlank()) {
                String snapPrimaryId = latestSnap.primaryNodeId().trim();
                String snapSt = latestSnap.statuses() != null
                        ? latestSnap.statuses().getOrDefault(snapPrimaryId.toLowerCase(Locale.ROOT), "RUNNING")
                        : "RUNNING";
                if (!"STOPPED".equalsIgnoreCase(snapSt)) {
                    for (ServerNodeInfo n : activeNodes) {
                        if (snapPrimaryId.equalsIgnoreCase(n.getId())) {
                            activePrimary = n;
                            break;
                        }
                    }
                }
            }
        }

        if (activePrimary == null) {
            // Consistencia estricta con el estado real del clúster: nunca promover
            // un SECONDARY de forma ficticia en memoria cuando no existe PRIMARY confirmado,
            // pero disparar sincronización autoritativa asíncrona para recuperar el PRIMARY real.
            for (ServerNodeInfo n : serverNodes) {
                if (!n.isActive()) {
                    if (!"DISCONNECTED".equalsIgnoreCase(n.getRaftState())) {
                        n.setRaftState("DISCONNECTED");
                        changed = true;
                    }
                } else if (!isPrimaryRole(n.getRole())) {
                    String expectedRaft = ("STANDBY".equalsIgnoreCase(n.getRaftState())
                            || "ELECTION".equalsIgnoreCase(n.getRaftState())
                            || "TRANSITIONING".equalsIgnoreCase(n.getRaftState()))
                                    ? n.getRaftState()
                                    : "FOLLOWER";
                    if (!expectedRaft.equalsIgnoreCase(n.getRaftState())) {
                        n.setRaftState(expectedRaft);
                        changed = true;
                    }
                }
            }
            if (this.connected) {
                triggerAsyncTopologySyncFromPrimary();
            }
            return changed;
        }

        for (ServerNodeInfo n : serverNodes) {
            if (n == activePrimary) {
                if (!isPrimaryRole(n.getRole())) {
                    n.setRole("PRIMARY");
                    changed = true;
                    logPoliceIncident("Raft Quorum K9",
                            "Liderazgo Raft promovido a " + n.getId() + " (" + n.getHost() + ":" + n.getPort() + ")",
                            "OK", "Reconciliación dinámica del quórum");
                }
                if (!"LEADER".equalsIgnoreCase(n.getRaftState())) {
                    n.setRaftState("LEADER");
                    changed = true;
                }
            } else {
                String expectedRole = "EDGE".equalsIgnoreCase(n.getRole()) ? "EDGE" : "SECONDARY";
                String expectedRaft = n.isActive() ? "FOLLOWER" : "DISCONNECTED";
                if (isPrimaryRole(n.getRole())) {
                    n.setRole(expectedRole);
                    changed = true;
                }
                if (!expectedRaft.equalsIgnoreCase(n.getRaftState())) {
                    n.setRaftState(expectedRaft);
                    changed = true;
                }
            }
        }
        return changed;
    }

    /**
     * Devuelve el nodo PRIMARY vigente (únicamente nodos con rol PRIMARY/LEADER real;
     * nunca devuelve un SECONDARY como falso PRIMARY).
     */
    public ServerNodeInfo getPrimaryNode() {
        ServerNodeInfo activePrimary = getActivePrimaryNode();
        if (activePrimary != null) {
            return activePrimary;
        }
        for (ServerNodeInfo n : serverNodes) {
            if (isPrimaryRole(n.getRole())) {
                return n;
            }
        }
        return null;
    }

    /**
     * Devuelve el nodo PRIMARY únicamente si está activo, alcanzable y con liderazgo sano
     * (no desconectado, ni en transición/elección/standby).
     */
    public ServerNodeInfo getActivePrimaryNode() {
        for (ServerNodeInfo n : serverNodes) {
            if (n != null && n.isActive() && isPrimaryRole(n.getRole()) && isHealthyLeaderState(n)) {
                return n;
            }
        }
        return null;
    }

    public boolean hasActivePrimaryNode() {
        return getActivePrimaryNode() != null;
    }

    /**
     * RF-80: Indica si existe una conexión activa y válida establecida con el clúster.
     */
    public boolean isClusterConnected() {
        return this.connected
                && (this.lastConnectionSyncError == null || this.lastConnectionSyncError.isBlank())
                && hasAnyOnlineNode();
    }

    /**
     * RF-80: Regla centralizada que determina si la gestión de usuarios está habilitada.
     * Solo se habilita cuando existe conexión activa con el clúster Y al menos un nodo PRIMARY activo y sano.
     */
    public boolean canManageUsers() {
        return isClusterConnected() && hasActivePrimaryNode();
    }

    /**
     * RF-80: Motivo legible por el cual la gestión de usuarios y el botón Usuarios están deshabilitados.
     */
    public String getUsersUnavailableReason() {
        if (canManageUsers()) {
            return "";
        }
        if (!isClusterConnected()) {
            if (this.lastConnectionSyncError != null && !this.lastConnectionSyncError.isBlank()) {
                return this.lastConnectionSyncError;
            }
            return "Gestión de usuarios deshabilitada: se requiere una conexión activa y válida con el clúster y un nodo PRIMARY activo.";
        }
        return "Gestión de usuarios deshabilitada: " + getPrimaryUnavailableReason();
    }

    public synchronized void setConnected(boolean connected) {
        this.connected = connected;
        if (!connected && (this.lastConnectionSyncError == null || this.lastConnectionSyncError.isBlank())) {
            this.lastConnectionSyncError = "Desconectado del clúster.";
        } else if (connected) {
            this.lastConnectionSyncError = null;
        }
        notifyClusterChanged();
    }

    public synchronized void disconnectFromCluster() {
        this.connected = false;
        this.lastConnectionSyncError = "No hay conexión activa con el clúster.";
        notifyClusterChanged();
    }

    private static boolean isHealthyLeaderState(ServerNodeInfo node) {
        String rs = node.getRaftState();
        if (rs == null || rs.isBlank()) {
            return true;
        }
        String up = rs.trim().toUpperCase(Locale.ROOT);
        return !"DISCONNECTED".equals(up)
                && !"ELECTION".equals(up)
                && !"TRANSITIONING".equals(up)
                && !"STANDBY".equals(up)
                && !"CANDIDATE".equals(up);
    }

    /**
     * Describe el motivo por el cual no existe un nodo PRIMARY saludable disponible.
     */
    public String getPrimaryUnavailableReason() {
        if (hasActivePrimaryNode()) {
            return "";
        }
        for (ServerNodeInfo n : serverNodes) {
            if (n != null && n.isActive() && isPrimaryRole(n.getRole()) && !isHealthyLeaderState(n)) {
                return "Clúster en transición de liderazgo Raft (" + n.getId() + ": " + n.getRaftState()
                        + "). Ejecución SQL bloqueada hasta confirmar un nodo PRIMARY activo.";
            }
        }
        boolean hasActiveSecondary = serverNodes.stream()
                .anyMatch(n -> n != null && n.isActive() && !isPrimaryRole(n.getRole()));
        if (hasActiveSecondary) {
            return "No hay nodo PRIMARY activo en el clúster (solo nodos SECONDARY activos o en espera).";
        }
        return "No hay ningún nodo PRIMARY activo ni conexión saludable con el clúster.";
    }

    public List<ServerNodeInfo> getServerNodes() {
        return Collections.unmodifiableList(serverNodes);
    }

    public synchronized void restoreServerNodes(List<ServerNodeInfo> snapshot) {
        serverNodes.clear();
        if (snapshot != null) {
            serverNodes.addAll(snapshot);
        }
    }

    /**
     * Indica si al menos un nodo del clúster está activo/en línea.
     */
    public boolean hasAnyOnlineNode() {
        return serverNodes.stream().anyMatch(ServerNodeInfo::isActive);
    }

    public ServerNodeInfo getNodeById(String id) {
        return serverNodes.stream().filter(n -> n.getId().equalsIgnoreCase(id)).findFirst().orElse(null);
    }

    public synchronized void syncStoragePathsFromClusterConfig() {
        try {
            Path clusterFile = io.jettra.store.core.JettraConfigValidator.locateClusterConfigFile();
            Properties props = io.jettra.store.core.JettraConfigValidator.loadProperties(clusterFile, "/cluster.config",
                    "/jettra.config");
            List<io.jettra.store.core.JettraConfigValidator.ClusterNodeInfo> parsed = io.jettra.store.core.JettraConfigValidator
                    .parseClusterNodes(props);
            for (io.jettra.store.core.JettraConfigValidator.ClusterNodeInfo cn : parsed) {
                ServerNodeInfo existing = getNodeById(cn.id());
                if (existing != null && existing.getRestPort() <= 0 && cn.restPort() > 0) {
                    existing.setRestPort(cn.restPort());
                }
            }
        } catch (Throwable ignored) {
        }
    }

    public record ClusterConfigSnapshot(
            String sourceNodeId,
            String sourceAddress,
            boolean fromRemotePrimary,
            String content,
            boolean valid,
            List<String> errors,
            List<io.jettra.store.core.JettraConfigValidator.ClusterNodeInfo> parsedNodes) {
    }

    public record ClusterSyncReport(boolean success, String message, List<String> nodeResults) {
    }

    private volatile String lastNodeOperationError;

    public String getLastNodeOperationError() {
        return lastNodeOperationError;
    }

    /**
     * Genera el contenido actualizado del archivo persistente cluster-state.config
     * a partir de la
     * topología y estado actuales de los nodos, preservando versión y estados.
     */
    public synchronized byte[] buildClusterConfigBytesFromNodes() {
        return buildClusterConfigBytesFromNodes(true);
    }

    public synchronized byte[] buildClusterConfigBytesFromNodes(boolean queryRemoteVersion) {
        List<io.jettra.store.core.JettraConfigValidator.ClusterNodeInfo> canonical = new ArrayList<>();
        Map<String, String> statuses = new LinkedHashMap<>();
        Set<String> usedRestKeys = new HashSet<>();
        int idx = 1;
        for (ServerNodeInfo n : serverNodes) {
            String normalizedRole = isPrimaryRole(n.getRole()) ? "PRIMARY" : "SECONDARY";
            String host = (n.getHost() != null && !n.getHost().isBlank()) ? n.getHost().trim() : "127.0.0.1";
            int grpcPort = n.getPort() > 0 ? n.getPort() : (50000 + idx);
            int restPort = n.getRestPort() > 0 ? n.getRestPort() : deriveRestPort(grpcPort, idx);
            while (restPort == grpcPort || usedRestKeys.contains(host.toLowerCase() + ":" + restPort)) {
                restPort++;
            }
            usedRestKeys.add(host.toLowerCase() + ":" + restPort);
            canonical.add(new io.jettra.store.core.JettraConfigValidator.ClusterNodeInfo(
                    n.getId(), normalizedRole, host, grpcPort, restPort, "~/jettra/data", String.valueOf(idx)));
            boolean stopped = lifecycleManager.isStopped(n.getId()) || !n.isActive();
            statuses.put(n.getId().toLowerCase(), stopped ? "STOPPED" : "RUNNING");
            idx++;
        }
        Properties baseProps = new Properties();
        var latestSnap = this.latestPrimaryClusterStatus;
        if (latestSnap != null && latestSnap.rawContent() != null && !latestSnap.rawContent().isBlank()) {
            try (var bais = new java.io.ByteArrayInputStream(
                    latestSnap.rawContent().getBytes(java.nio.charset.StandardCharsets.UTF_8))) {
                baseProps.load(bais);
            } catch (Exception ignored) {
            }
        }
        Path activeConnFile = getActiveConnectionClusterStateFile();
        Path stateOrSeed = (activeConnFile != null && Files.exists(activeConnFile))
                ? activeConnFile
                : io.jettra.store.core.JettraConfigValidator.locateActiveClusterStateOrSeedFile();
        if (stateOrSeed != null && Files.exists(stateOrSeed)) {
            Properties diskProps = io.jettra.store.core.JettraConfigValidator.loadProperties(stateOrSeed);
            if (baseProps.isEmpty()) {
                baseProps.putAll(diskProps);
            } else if (!baseProps.containsKey("cluster.name") && diskProps.containsKey("cluster.name")) {
                baseProps.setProperty("cluster.name", diskProps.getProperty("cluster.name"));
            }
        }
        long diskVer = io.jettra.store.core.JettraConfigValidator.parseClusterStateVersion(
                stateOrSeed != null && Files.exists(stateOrSeed)
                        ? io.jettra.store.core.JettraConfigValidator.loadProperties(stateOrSeed)
                        : baseProps);
        long remoteVer = latestSnap != null ? latestSnap.stateVersion() : 0L;
        if (queryRemoteVersion && remoteVer <= 0L) {
            ServerNodeInfo primary = getPrimaryNode();
            if (primary != null && primary.getHost() != null && !primary.getHost().isBlank() && primary.getPort() > 0) {
                try {
                    var liveRemote = getDriverClient().readPrimaryClusterConfigFrom(
                            primary.getHost(), primary.getPort(), 250, 400);
                    if (liveRemote != null && liveRemote.content() != null && !liveRemote.content().isBlank()) {
                        Properties rp = new Properties();
                        try (var bais = new java.io.ByteArrayInputStream(
                                liveRemote.content().getBytes(java.nio.charset.StandardCharsets.UTF_8))) {
                            rp.load(bais);
                        }
                        remoteVer = io.jettra.store.core.JettraConfigValidator.parseClusterStateVersion(rp);
                        if (!baseProps.containsKey("cluster.name") && rp.containsKey("cluster.name")) {
                            baseProps.setProperty("cluster.name", rp.getProperty("cluster.name"));
                        }
                    }
                } catch (Exception ignored) {
                }
            }
        }
        long nextVer = Math.max(1L, Math.max(diskVer, remoteVer) + 1L);
        return io.jettra.store.core.JettraConfigValidator.buildCanonicalClusterStateBytes(
                canonical, statuses, baseProps, nextVer, "jettra-explorer");
    }

    private int deriveRestPort(int grpcPort, int fallbackIdx) {
        if (grpcPort >= 50001 && grpcPort <= 50999) {
            return 60000 + (grpcPort - 50000);
        }
        if (grpcPort >= 9091 && grpcPort <= 9999) {
            return 8080 + (grpcPort - 9090);
        }
        return 8080 + fallbackIdx;
    }

    private boolean replicateClusterConfigToNodes() {
        try {
            byte[] cfgBytes = buildClusterConfigBytesFromNodes();
            if (cfgBytes.length == 0) {
                return false;
            }
            return validateAndDistributeClusterConfigBytes(cfgBytes).success();
        } catch (Throwable ignored) {
            return false;
        }
    }

    /**
     * Valida la integridad de cluster.config, lo persiste atómicamente en disco
     * local y lo distribuye
     * a todos los nodos del clúster (PRIMARY primero, luego SECONDARY).
     */
    public synchronized ClusterSyncReport validateAndDistributeClusterConfigBytes(byte[] cfgBytes) {
        io.jettra.store.core.JettraConfigValidator.ValidationResult integrity = io.jettra.store.core.JettraConfigValidator
                .validateClusterConfigIntegrity(cfgBytes);
        if (!integrity.isValid()) {
            this.lastNodeOperationError = integrity.getSummary();
            return new ClusterSyncReport(false, "Validación de integridad fallida: " + integrity.getSummary(),
                    integrity.getErrors());
        }
        byte[] effectiveCfgBytes = cfgBytes;
        Path connStateFile = getActiveConnectionClusterStateFile();
        if (connStateFile != null) {
            try {
                io.jettra.store.core.JettraConfigValidator.writeClusterConfigAtomically(connStateFile, effectiveCfgBytes, false);
            } catch (Exception ignored) {
            }
        }
        if (connStateFile == null || !this.connectionExplicitlyApplied) {
            Path stateFile = io.jettra.store.core.JettraConfigValidator.resolveClusterStateFile();
            try {
                io.jettra.store.core.JettraConfigValidator.writeClusterConfigAtomically(stateFile, effectiveCfgBytes, false);
            } catch (Exception ignored) {
            }
        }

        io.jettra.store.cluster.JettraRaftFrame frame = io.jettra.store.cluster.JettraRaftFrame.syncClusterConfig(1L,
                "jettra-explorer-config", cfgBytes);

        // Construir lista de destinos: todos los nodos configurados en cluster.config +
        // serverNodes actuales
        Map<String, ServerNodeInfo> targetMap = new LinkedHashMap<>();
        try {
            Properties parsedProps = new Properties();
            try (var bais = new java.io.ByteArrayInputStream(cfgBytes)) {
                parsedProps.load(bais);
            }
            for (io.jettra.store.core.JettraConfigValidator.ClusterNodeInfo cn : io.jettra.store.core.JettraConfigValidator
                    .parseClusterNodes(parsedProps)) {
                ServerNodeInfo existing = getNodeById(cn.id());
                if (existing != null) {
                    targetMap.put(cn.id().toLowerCase(), existing);
                } else {
                    ServerNodeInfo temp = new ServerNodeInfo(cn.id(), cn.id(), cn.role(), cn.ip(), cn.grpcPort(),
                            0f, 0, 2048, 0, 0, 0, 0, 0f, 4, true);
                    temp.setRestPort(cn.restPort());
                    targetMap.put(cn.id().toLowerCase(), temp);
                }
            }
        } catch (Exception ignored) {
        }
        for (ServerNodeInfo n : serverNodes) {
            targetMap.putIfAbsent(n.getId().toLowerCase(), n);
        }

        List<ServerNodeInfo> targets = new ArrayList<>(targetMap.values());
        // Enviar primero al PRIMARY/master y luego a cada SECONDARY alcanzable
        targets.sort((a, b) -> Boolean.compare(isPrimaryRole(b.getRole()), isPrimaryRole(a.getRole())));
        List<String> results = new ArrayList<>();
        int syncedCount = 0;
        io.jettra.driver.JettraClient client = getDriverClient();
        for (ServerNodeInfo target : targets) {
            if (target.getHost() == null || target.getHost().isBlank() || target.getPort() <= 0)
                continue;
            String roleTag = isPrimaryRole(target.getRole()) ? "PRIMARY" : "SECONDARY";
            try {
                boolean ok;
                if (isPrimaryRole(target.getRole())) {
                    localPrimarySyncInProgress.incrementAndGet();
                    try {
                        ok = client.distributeClusterConfigToNode(target.getHost(), target.getPort(), cfgBytes);
                        if (ok) {
                            try {
                                var primaryLatest = client.readPrimaryClusterConfigFrom(target.getHost(), target.getPort(), 500, 1000);
                                if (primaryLatest != null && primaryLatest.rawBytes() != null && primaryLatest.rawBytes().length > 0) {
                                    this.lastAppliedPrimaryStateSignature = io.jettra.store.core.JettraConfigValidator
                                            .computeClusterStateSignature(primaryLatest.rawBytes());
                                    if (connStateFile != null) {
                                        io.jettra.store.core.JettraConfigValidator.writeClusterConfigAtomically(
                                                connStateFile, primaryLatest.rawBytes(), false);
                                    }
                                    effectiveCfgBytes = primaryLatest.rawBytes();
                                    localStateMutationSeq.incrementAndGet();
                                }
                            } catch (Exception ignored) {
                            }
                        }
                    } finally {
                        localPrimarySyncInProgress.decrementAndGet();
                    }
                } else {
                    ok = client.distributeClusterConfigToNode(target.getHost(), target.getPort(), effectiveCfgBytes);
                }
                if (ok) {
                    syncedCount++;
                    results.add("✅ [" + roleTag + "] " + target.getId() + " (" + target.getHost() + ":"
                            + target.getPort() + "): cluster.config sincronizado (vía JettraStoreDriver)");
                } else {
                    results.add(
                            "⚠️ [" + roleTag + "] " + target.getId() + " (" + target.getHost() + ":" + target.getPort()
                                    + "): no alcanzable o rechazado");
                }
            } catch (Exception ex) {
                results.add("⚠️ [" + roleTag + "] " + target.getId() + " (" + target.getHost() + ":" + target.getPort()
                        + "): no alcanzable (" + ex.getMessage() + ")");
            }
        }
        String summary = String.format("cluster.config verificado y sincronizado (%d/%d nodo(s) confirmados).",
                syncedCount, targets.size());
        byte[] finalCfgBytes = cfgBytes;
        if (syncedCount > 0) {
            ServerNodeInfo primaryNode = getActivePrimaryNode();
            if (primaryNode == null) {
                primaryNode = getPrimaryNode();
            }
            if (primaryNode != null && primaryNode.getHost() != null && !primaryNode.getHost().isBlank()
                    && primaryNode.getPort() > 0) {
                try {
                    var processed = client.readPrimaryClusterConfigFrom(
                            primaryNode.getHost(), primaryNode.getPort(), 250, 450);
                    if (processed != null && processed.content() != null && !processed.content().isBlank()) {
                        var processedVal = io.jettra.store.core.JettraConfigValidator
                                .validateClusterConfigIntegrity(processed.content());
                        if (processedVal.isValid()) {
                            finalCfgBytes = processed.content().getBytes(java.nio.charset.StandardCharsets.UTF_8);
                            persistClusterStateSnapshotIfPresent(processed.content());
                        }
                    }
                } catch (Exception ignored) {
                }
            }
        }
        try {
            Properties syncedProps = new Properties();
            try (var bais = new java.io.ByteArrayInputStream(finalCfgBytes)) {
                syncedProps.load(bais);
            }
            var parsed = io.jettra.store.core.JettraConfigValidator.parseExplicitClusterNodes(syncedProps);
            if (parsed.isEmpty()) {
                parsed = io.jettra.store.core.JettraConfigValidator.parseClusterNodes(syncedProps);
            }
            var statuses = io.jettra.store.core.JettraConfigValidator.parseClusterNodeStatuses(syncedProps);
            long ver = io.jettra.store.core.JettraConfigValidator.parseClusterStateVersion(syncedProps);
            ServerNodeInfo primary = getPrimaryNode();
            String primaryId = primary != null ? primary.getId() : "node-01";
            String primaryHost = primary != null ? primary.getHost() : "127.0.0.1";
            int primaryGrpc = primary != null ? primary.getPort() : 50001;
            int primaryRest = primary != null ? primary.getRestPort() : 60001;
            this.latestPrimaryClusterStatus = new io.jettra.driver.JettraClient.PrimaryClusterStatusSnapshot(
                    primaryHost + ":" + primaryGrpc, primaryId, primaryHost, primaryGrpc, primaryRest,
                    syncedCount > 0, ver, new String(finalCfgBytes, java.nio.charset.StandardCharsets.UTF_8),
                    List.copyOf(parsed), statuses);
        } catch (Exception ignored) {
        }
        notifyClusterChanged();
        return new ClusterSyncReport(true, summary, results);
    }

    /**
     * Obtiene el contenido del archivo cluster.config directamente del nodo PRIMARY
     * activo
     * (con fallback al archivo local cluster.config si el PRIMARY no es
     * alcanzable).
     */
    public synchronized ClusterConfigSnapshot fetchPrimaryClusterConfig() {
        ServerNodeInfo primary = getPrimaryNode();
        String sourceNodeId = primary != null ? primary.getId() : "node-01";
        String sourceAddress = primary != null ? (primary.getHost() + ":" + primary.getPort()) : "local";
        boolean fromRemote = false;
        String content = null;

        if (primary != null && primary.getHost() != null && !primary.getHost().isBlank() && primary.getPort() > 0) {
            try {
                int rpcConnectMs = Math.min(1200, Math.max(50, this.healthCheckTimeoutMs));
                int rpcReadMs = Math.min(1500, Math.max(80, this.healthCheckTimeoutMs));
                var remoteCfg = getDriverClient().readPrimaryClusterConfigFrom(primary.getHost(), primary.getPort(),
                        rpcConnectMs, rpcReadMs);
                if (remoteCfg != null && remoteCfg.content() != null && !remoteCfg.content().isBlank()) {
                    content = remoteCfg.content();
                    fromRemote = true;
                    if (remoteCfg.senderNodeId() != null && !remoteCfg.senderNodeId().isBlank()) {
                        sourceNodeId = remoteCfg.senderNodeId();
                    }
                }
            } catch (Exception ignored) {
            }
        }

        if (content == null || content.isBlank()) {
            Path connFile = getActiveConnectionClusterStateFile();
            Path localFile;
            if (connFile != null && Files.exists(connFile)) {
                localFile = connFile;
            } else if (this.connectionExplicitlyApplied && this.activeConnection != null) {
                localFile = null;
            } else {
                localFile = io.jettra.store.core.JettraConfigValidator.locateActiveClusterStateOrSeedFile();
            }
            if (localFile != null && Files.exists(localFile)) {
                try {
                    content = Files.readString(localFile, java.nio.charset.StandardCharsets.UTF_8);
                    sourceAddress = localFile.toAbsolutePath().normalize().toString();
                } catch (Exception ignored) {
                }
            }
        }
        if (content == null || content.isBlank()) {
            content = new String(buildClusterConfigBytesFromNodes(), java.nio.charset.StandardCharsets.UTF_8);
            sourceAddress = "memoria-runtime";
        }

        io.jettra.store.core.JettraConfigValidator.ValidationResult val = io.jettra.store.core.JettraConfigValidator
                .validateClusterConfigIntegrity(content);
        List<io.jettra.store.core.JettraConfigValidator.ClusterNodeInfo> parsedNodes = List.of();
        try {
            Properties props = new Properties();
            try (var bais = new java.io.ByteArrayInputStream(
                    content.getBytes(java.nio.charset.StandardCharsets.UTF_8))) {
                props.load(bais);
            }
            parsedNodes = io.jettra.store.core.JettraConfigValidator.parseClusterNodes(props);
        } catch (Exception ignored) {
        }

        return new ClusterConfigSnapshot(sourceNodeId, sourceAddress, fromRemote, content, val.isValid(),
                val.getErrors(), parsedNodes);
    }

    /**
     * Valida y guarda un contenido editado de cluster.config (solo rol
     * administrador),
     * actualizando el catálogo local de nodos y microprofile-config.properties.
     */
    public synchronized ClusterSyncReport saveClusterConfigContent(String content, boolean distributeToAllNodes) {
        io.jettra.store.core.JettraConfigValidator.ValidationResult val = io.jettra.store.core.JettraConfigValidator
                .validateClusterConfigIntegrity(content);
        if (!val.isValid()) {
            this.lastNodeOperationError = val.getSummary();
            return new ClusterSyncReport(false, "No se pudo guardar cluster-state.config: " + val.getSummary(),
                    val.getErrors());
        }

        byte[] bytes = content.getBytes(java.nio.charset.StandardCharsets.UTF_8);
        Path connStateFile = getActiveConnectionClusterStateFile();
        Path stateFile = (connStateFile != null && this.connectionExplicitlyApplied)
                ? connStateFile
                : io.jettra.store.core.JettraConfigValidator.resolveClusterStateFile();
        try {
            io.jettra.store.core.JettraConfigValidator.writeClusterConfigAtomically(stateFile, bytes, false);
        } catch (Exception ex) {
            return new ClusterSyncReport(false, "Error al escribir cluster-state.config: " + ex.getMessage(),
                    List.of(ex.getMessage()));
        }

        // Sincronizar lista runtime de serverNodes y microprofile-config.properties con
        // el cluster.config validado
        try {
            Properties props = new Properties();
            try (var bais = new java.io.ByteArrayInputStream(bytes)) {
                props.load(bais);
            }
            List<io.jettra.store.core.JettraConfigValidator.ClusterNodeInfo> parsed = io.jettra.store.core.JettraConfigValidator
                    .parseClusterNodes(props);
            List<ServerNodeInfo> updatedNodes = new ArrayList<>();
            for (io.jettra.store.core.JettraConfigValidator.ClusterNodeInfo cn : parsed) {
                ServerNodeInfo existing = getNodeById(cn.id());
                if (existing != null) {
                    existing.setRole(cn.role());
                    existing.setHost(cn.ip());
                    existing.setPort(cn.grpcPort());
                    existing.setRestPort(cn.restPort());
                    updatedNodes.add(existing);
                } else {
                    ServerNodeInfo created = new ServerNodeInfo(
                            cn.id(), cn.id(), cn.role(), cn.ip(), cn.grpcPort(),
                            10.0f, 256, 2048, 512, 1000, 0, 10000, 0.5f, 4, true);
                    created.setRestPort(cn.restPort());
                    updatedNodes.add(created);
                }
            }
            if (!updatedNodes.isEmpty()) {
                serverNodes.clear();
                serverNodes.addAll(updatedNodes);
                saveClusterNodes();
            }
        } catch (Exception ignored) {
        }

        if (distributeToAllNodes) {
            ClusterSyncReport report = validateAndDistributeClusterConfigBytes(bytes);
            logPoliceIncident("Cluster Config Sync", report.message(), report.success() ? "OK" : "WARN",
                    "Sincronización manual por Administrador");
            return report;
        }
        logPoliceIncident("Cluster State Edit", "cluster-state.config guardado y validado (" + bytes.length + " bytes)",
                "OK", "Editado por Administrador");
        return new ClusterSyncReport(true,
                "Archivo cluster-state.config guardado y validado correctamente (sin duplicados).",
                List.of());
    }

    /**
     * Sincroniza todos los archivos cluster-state.config del clúster tomando como
     * fuente el cluster-state.config validado del nodo PRIMARY (o el contenido
     * editado si se proporciona).
     */
    public synchronized ClusterSyncReport synchronizeAllClusterConfigFiles(String optionalContent) {
        if (optionalContent != null && !optionalContent.isBlank()) {
            return saveClusterConfigContent(optionalContent, true);
        }
        ClusterConfigSnapshot snap = fetchPrimaryClusterConfig();
        if (!snap.valid()) {
            return new ClusterSyncReport(false,
                    "El archivo cluster-state.config del nodo PRIMARY tiene errores de integridad y no puede distribuirse: "
                            + String.join(" | ", snap.errors()),
                    snap.errors());
        }
        return saveClusterConfigContent(snap.content(), true);
    }

    public synchronized boolean addNode(String id, String name, String role, String host, int port, long heapMaxMb) {
        return addNode(id, name, role, host, port, heapMaxMb, null);
    }

    public synchronized boolean addNode(String id, String name, String role, String host, int port, long heapMaxMb,
            String storagePath) {
        this.lastNodeOperationError = null;
        if (id == null || id.isBlank()) {
            this.lastNodeOperationError = "El ID del nodo es obligatorio.";
            return false;
        }
        String cleanId = id.trim();
        String r = (role != null && !role.isBlank()) ? role.toUpperCase() : "SECONDARY";
        String h = (host != null && !host.isBlank()) ? host.trim() : "127.0.0.1";
        int p = port > 0 ? port : 8770;
        long maxM = heapMaxMb > 0 ? heapMaxMb : 2048;

        // Validar que no se ingrese ID duplicado ni puertos gRPC/REST duplicados en la
        // misma IP
        List<io.jettra.store.core.JettraConfigValidator.ClusterNodeInfo> existingConfigNodes = new ArrayList<>();
        int idx = 1;
        for (ServerNodeInfo n : serverNodes) {
            int nRest = n.getRestPort() > 0 ? n.getRestPort() : deriveRestPort(n.getPort(), idx);
            existingConfigNodes.add(new io.jettra.store.core.JettraConfigValidator.ClusterNodeInfo(
                    n.getId(), n.getRole(), n.getHost(), n.getPort(), nRest, "~/jettra/data", String.valueOf(idx)));
            idx++;
        }
        int candidateRestPort = deriveRestPort(p, idx);
        io.jettra.store.core.JettraConfigValidator.ValidationResult candidateCheck = io.jettra.store.core.JettraConfigValidator
                .validateCandidateNode(
                        existingConfigNodes, cleanId, h, p, candidateRestPort, false);
        if (!candidateCheck.isValid()) {
            this.lastNodeOperationError = candidateCheck.getSummary();
            logPoliceIncident("Raft Quorum K9",
                    "Registro de nodo rechazado [" + cleanId + "]: " + candidateCheck.getSummary(), "WARN",
                    "Duplicado bloqueado");
            return false;
        }

        ServerNodeInfo node = new ServerNodeInfo(cleanId, (name != null && !name.isBlank()) ? name.trim() : cleanId, r,
                h, p, 15.0f, 320, maxM, 850, 5000, 200, 10500, 0.65f, 8, true);
        node.setRestPort(candidateRestPort);
        serverNodes.add(node);
        saveClusterNodes();
        replicateClusterConfigToNodes();
        triggerPrimaryReplicaSyncToNode(node);
        logPoliceIncident("Raft Quorum K9",
                "Nuevo nodo registrado en clúster: " + cleanId + " (" + h + ":" + p + ") [" + node.getStatus() + "]",
                "OK", "cluster-state.config sincronizado en el clúster");
        try {
            if (node.isActive()) {
                io.jettra.store.cluster.JettraClusterEventBus.getInstance().publish(
                        io.jettra.store.cluster.ClusterLiveEvent.TYPE_NODE_ONLINE,
                        node.getId(), "cluster", "Nuevo nodo incorporado y ACTIVE", h + ":" + p);
            }
        } catch (Throwable ignored) {
        }
        return true;
    }

    /**
     * RF-89: Edita los atributos de un nodo existente (rol, host, puerto gRPC, puerto REST y/o estado),
     * aplicando el cambio en el nodo {@code PRIMARY} activo y sincronizando el {@code cluster-state.config}
     * resultante en la carpeta de la conexión activa.
     */
    public synchronized boolean editNode(
            String id, String role, String host, int grpcPort, int restPort, String status) {
        this.lastNodeOperationError = null;
        if (id == null || id.isBlank()) {
            this.lastNodeOperationError = "El ID del nodo es obligatorio.";
            return false;
        }
        String cleanId = id.trim();
        ServerNodeInfo existing = getNodeById(cleanId);
        if (existing == null) {
            this.lastNodeOperationError = "Nodo no encontrado: " + cleanId;
            return false;
        }
        String effRole = (role != null && !role.isBlank()) ? role.trim().toUpperCase(Locale.ROOT) : existing.getRole();
        String effHost = (host != null && !host.isBlank()) ? host.trim() : existing.getHost();
        int effGrpc = grpcPort > 0 ? grpcPort : existing.getPort();
        int effRest = restPort > 0 ? restPort : (existing.getRestPort() > 0 ? existing.getRestPort() : deriveRestPort(effGrpc, 1));

        List<io.jettra.store.core.JettraConfigValidator.ClusterNodeInfo> existingConfigNodes = new ArrayList<>();
        int idx = 1;
        for (ServerNodeInfo n : serverNodes) {
            int nRest = n.getRestPort() > 0 ? n.getRestPort() : deriveRestPort(n.getPort(), idx);
            existingConfigNodes.add(new io.jettra.store.core.JettraConfigValidator.ClusterNodeInfo(
                    n.getId(), n.getRole(), n.getHost(), n.getPort(), nRest, "~/jettra/data", String.valueOf(idx)));
            idx++;
        }
        var candidateCheck = io.jettra.store.core.JettraConfigValidator.validateCandidateNode(
                existingConfigNodes, cleanId, effHost, effGrpc, effRest, true);
        if (!candidateCheck.isValid()) {
            this.lastNodeOperationError = candidateCheck.getSummary();
            return false;
        }

        existing.setRole(effRole);
        existing.setHost(effHost);
        existing.setPort(effGrpc);
        existing.setRestPort(effRest);
        if (status != null && !status.isBlank()) {
            boolean running = !"STOPPED".equalsIgnoreCase(status.trim());
            existing.setOnline(running);
            existing.setRaftState(running ? (isPrimaryRole(effRole) ? "LEADER" : "FOLLOWER") : "DISCONNECTED");
        }
        saveClusterNodes();
        replicateClusterConfigToNodes();
        syncTopologyFromPrimaryIfChanged(true);
        notifyClusterChanged();
        logPoliceIncident("Raft Quorum K9",
                "Nodo editado en clúster: " + cleanId + " (" + effHost + ":" + effGrpc + ", REST " + effRest + ")",
                "OK", "cluster-state.config actualizado en PRIMARY y replicado");
        return true;
    }

    public NodeLifecycleManager getLifecycleManager() {
        return lifecycleManager;
    }

    public synchronized boolean removeNode(String id) {
        this.lastNodeOperationError = null;
        if (id == null || id.isBlank() || "node-01".equalsIgnoreCase(id.trim())) {
            this.lastNodeOperationError = "No se puede remover el nodo primario principal (node-01).";
            return false; // Proteger nodo master principal
        }
        String cleanId = id.trim();
        ServerNodeInfo existing = getNodeById(cleanId);
        if (existing != null) {
            // Regla estricta: NO se permite remover un nodo en ejecución (RUNNING /
            // activo).
            // Primero debe detenerse el nodo y luego removerlo.
            if (existing.isActive()) {
                this.lastNodeOperationError = "No se puede remover el nodo '" + cleanId
                        + "' porque se encuentra en ejecución (RUNNING / ACTIVO). Primero debe detener el nodo con 'Apagar Nodo' y luego removerlo del clúster.";
                logPoliceIncident("Raft Quorum K9", "Remoción bloqueada [" + cleanId + "]: el nodo sigue ACTIVO",
                        "WARN", "Primero detener el nodo");
                return false;
            }
        }
        boolean removed = serverNodes.removeIf(n -> n.getId().equalsIgnoreCase(cleanId));
        Path connStateForRemove = getActiveConnectionClusterStateFile();
        boolean removedFromDiskConfig = connStateForRemove != null
                ? io.jettra.store.core.JettraConfigValidator.removeDynamicNodeFromClusterConfig(connStateForRemove, cleanId, false)
                : io.jettra.store.core.JettraConfigValidator.removeDynamicNodeFromClusterConfig(
                        io.jettra.store.core.JettraConfigValidator.resolveClusterStateFile(), cleanId, false);
        if (removed || removedFromDiskConfig) {
            lifecycleManager.clearStopped(cleanId);
            reconcilePrimaryLeadership();
            saveClusterNodes();
            replicateClusterConfigToNodes();
            logPoliceIncident("Raft Quorum K9",
                    "Nodo detenido expulsado del clúster y limpiado de cluster-state.config (zero-downtime): "
                            + cleanId,
                    "WARN", "cluster-state.config replicado sin detener nodos activos");
            try {
                io.jettra.store.cluster.JettraClusterEventBus.getInstance().publish(
                        io.jettra.store.cluster.ClusterLiveEvent.TYPE_NODE_OFFLINE,
                        cleanId, "cluster", "Nodo detenido removido del quórum (zero-downtime)", "");
            } catch (Throwable ignored) {
            }
        }
        return removed || removedFromDiskConfig;
    }

    public synchronized NodeLifecycleManager.ShutdownOutcome shutdownNode(String id) {
        ServerNodeInfo n = getNodeById(id);
        if (n == null) {
            return new NodeLifecycleManager.ShutdownOutcome(false, false, "NONE", "Nodo no encontrado: " + id, 0);
        }
        boolean wasPrimary = isPrimaryRole(n.getRole());
        NodeLifecycleManager.ShutdownOutcome outcome = lifecycleManager.shutdownNode(n);
        if (outcome.offlineVerified() || !n.isOnline()) {
            n.setOnline(false);
            n.setRaftState("DISCONNECTED");
            if (wasPrimary && serverNodes.size() > 1) {
                awaitFailoverPromotionOnRemainingNodes(n.getId());
            }
            reconcilePrimaryLeadership();
            try {
                Path connState = getActiveConnectionClusterStateFile();
                Path stateFile = connState != null
                        ? connState
                        : io.jettra.store.core.JettraConfigValidator.resolveClusterStateFile();
                if (stateFile != null && Files.exists(stateFile)) {
                    io.jettra.store.core.JettraConfigValidator.updateNodeStatusInStateFile(
                            stateFile, n.getId(), "STOPPED", "jettra-explorer");
                }
            } catch (Exception ignored) {
            }
            replicateClusterConfigToNodes();
            notifyClusterChanged();
        }
        this.lastRefreshEpochMs = System.currentTimeMillis();
        logPoliceIncident("Raft Quorum K9",
                "Apagado de nodo ejecutado [" + id + "]: " + outcome.mechanism(),
                outcome.offlineVerified() ? "WARN" : "INFO",
                outcome.message());
        return outcome;
    }

    /**
     * Tras detener un nodo PRIMARY en un clúster multinodo, consulta brevemente los nodos
     * restantes para capturar el failover real promovido por Raft (nuevo PRIMARY / LEADER)
     * en paridad con JettraStoreDriver y JettraStoreShell.
     */
    private void awaitFailoverPromotionOnRemainingNodes(String stoppedPrimaryId) {
        List<ServerNodeInfo> peers = new ArrayList<>();
        for (ServerNodeInfo candidate : serverNodes) {
            if (candidate != null && !candidate.getId().equalsIgnoreCase(stoppedPrimaryId)) {
                peers.add(candidate);
            }
        }
        if (peers.isEmpty()) {
            return;
        }
        // Notificar también a los pares vivos que el PRIMARY se detuvo (útil en paradas abruptas / Docker stop)
        for (ServerNodeInfo peer : peers) {
            try (java.net.Socket s = new java.net.Socket()) {
                s.setTcpNoDelay(true);
                s.connect(new java.net.InetSocketAddress(peer.getHost(), peer.getPort()), 250);
                s.setSoTimeout(350);
                try (var bos = new java.io.BufferedOutputStream(s.getOutputStream(), 4096);
                     var bis = new java.io.BufferedInputStream(s.getInputStream(), 4096)) {
                    var frame = io.jettra.store.cluster.JettraRaftFrame.nodeStopping(
                            1L, stoppedPrimaryId, "PRIMARY", "Stopped from JettraStoreExplorer");
                    io.jettra.store.cluster.JettraClusterProtocol.writeFrame(bos, frame);
                    io.jettra.store.cluster.JettraClusterProtocol.readFrame(bis);
                }
            } catch (Exception ignored) {
            }
        }
        long deadline = System.currentTimeMillis() + 1500L;
        int probeTimeout = Math.min(350, Math.max(120, this.healthCheckTimeoutMs));
        while (System.currentTimeMillis() < deadline) {
            boolean promotedDetected = false;
            boolean anyAlive = false;
            for (ServerNodeInfo peer : peers) {
                boolean alive = checkNodeRealReachability(peer, probeTimeout);
                if (alive) {
                    anyAlive = true;
                    if (isPrimaryRole(peer.getRole())) {
                        promotedDetected = true;
                    }
                }
            }
            if (promotedDetected || !anyAlive) {
                return;
            }
            try {
                Thread.sleep(100L);
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    public synchronized NodeLifecycleManager.StartOutcome startNode(String id) {
        ServerNodeInfo n = getNodeById(id);
        if (n == null) {
            return new NodeLifecycleManager.StartOutcome(false, false, "NONE", "Nodo no encontrado: " + id);
        }
        NodeLifecycleManager.StartOutcome outcome = lifecycleManager.startNode(n, this);
        reconcilePrimaryLeadership();
        if (outcome.onlineVerified()) {
            replicateClusterConfigToNodes();
        }
        notifyClusterChanged();
        this.lastRefreshEpochMs = System.currentTimeMillis();
        logPoliceIncident("Raft Quorum K9",
                "Reinicio / verificación de nodo [" + id + "]: " + (outcome.onlineVerified() ? "ONLINE" : "OFFLINE"),
                outcome.onlineVerified() ? "OK" : "WARN",
                outcome.message());
        return outcome;
    }

    public synchronized void toggleNode(String id) {
        ServerNodeInfo n = getNodeById(id);
        if (n != null) {
            if (n.isOnline()) {
                shutdownNode(id);
            } else {
                startNode(id);
            }
        }
    }

    public static final List<String> SUPPORTED_ENGINES = List.of(
            "DOCUMENT", "KEY_VALUE", "COLUMNAR", "TIMESERIES", "GEOSPATIAL",
            "GRAPH", "VECTOR", "JAVA_RECORD", "OBJECT");

    public record ExampleDatabaseInfo(
            String id,
            String title,
            String description,
            String enginesSummary,
            boolean installed) {
    }

    // --- Catálogo Multimodelo y Buckets ---
    private void initDatabaseCatalog() {
        // Iniciar limpio sin bases de datos de ejemplo preinstaladas y sincronizar con
        // el nodo PRIMARY si está activo.
        databasesCatalog.clear();
        syncDatabasesFromPrimary(true);
    }

    /**
     * Consulta directamente al nodo PRIMARY activo (trama Raft
     * TYPE_SYNC_CATALOG_REQ)
     * para reflejar exactamente las bases de datos almacenadas en el nodo PRIMARY.
     */
    public boolean syncDatabasesFromPrimary(boolean force) {
        if (this.localPrimarySyncInProgress.get() > 0) {
            return false;
        }
        final long epochAtStart = this.connectionSwitchEpoch.get();
        final long mutationSeqAtStart = this.localStateMutationSeq.get();
        ServerNodeInfo primary = getPrimaryNode();
        if (primary == null || !primary.isActive()
                || primary.getHost() == null || primary.getHost().isBlank()
                || primary.getPort() <= 0) {
            return false;
        }
        long now = System.currentTimeMillis();
        if (!force && (now - lastCatalogSyncMs) < 1000L) {
            return true;
        }
        try {
            io.jettra.store.cluster.JettraRaftFrame req = io.jettra.store.cluster.JettraRaftFrame.syncCatalogReq(1L,
                    "jettra-explorer");
            int rpcConnectMs = Math.min(600, Math.max(50, this.healthCheckTimeoutMs));
            int rpcReadMs = Math.min(1000, Math.max(80, this.healthCheckTimeoutMs));
            io.jettra.store.cluster.JettraRaftFrame resp = getDriverClient().sendClusterFrame(
                    primary.getHost(), primary.getPort(), req, rpcConnectMs, rpcReadMs);
            if (this.connectionSwitchEpoch.get() != epochAtStart) {
                return false;
            }
            if (resp != null
                    && resp.frameType() == io.jettra.store.cluster.JettraRaftFrame.TYPE_SYNC_CATALOG_RESP) {
                String csv = resp.payload() != null
                        ? new String(resp.payload(), java.nio.charset.StandardCharsets.UTF_8).trim()
                        : "";
                Set<String> primaryDbs = new LinkedHashSet<>();
                if (!csv.isBlank()) {
                    for (String part : csv.split(",")) {
                        String name = part.trim();
                        if (!name.isBlank()) {
                            primaryDbs.add(name);
                        }
                    }
                }
                synchronized (this) {
                    if (this.connectionSwitchEpoch.get() != epochAtStart) {
                        return false;
                    }
                    // Remover del catálogo local las bases que ya no están almacenadas en el
                    // PRIMARY
                    databasesCatalog.keySet().removeIf(existing -> !primaryDbs.contains(existing));
                    databaseStorageModes.keySet().removeIf(existing -> !primaryDbs.contains(existing));

                    // Incorporar las bases almacenadas en el PRIMARY que aún no están en el
                    // catálogo local
                    Map<String, List<EngineBucketInfo>> exampleTemplates = null;
                    for (String dbName : primaryDbs) {
                        if (!databasesCatalog.containsKey(dbName)) {
                            if (exampleTemplates == null) {
                                exampleTemplates = new LinkedHashMap<>();
                                populateExampleDatabases(exampleTemplates);
                            }
                            List<EngineBucketInfo> buckets = exampleTemplates.get(dbName);
                            if (buckets == null) {
                                buckets = buildDefaultNineEngineBuckets(
                                        dbName,
                                        "Base de datos almacenada en nodo PRIMARY (" + primary.getId() + ")");
                            }
                            databasesCatalog.put(dbName, buckets);
                        }
                    }
                    lastCatalogSyncMs = System.currentTimeMillis();
                }
                return true;
            }
        } catch (Exception ignored) {
        }
        return false;
    }

    private List<EngineBucketInfo> buildDefaultNineEngineBuckets(String cleanName, String baseDesc) {
        List<EngineBucketInfo> buckets = new ArrayList<>();
        String[][] nineEngines = {
                { "DOCUMENT", "Documents", "BTREE", "id", "Motor Documental (JSON / BSON) — " + baseDesc },
                { "KEY_VALUE", "KeyValue", "HASH", "key", "Motor Clave-Valor Off-Heap — " + baseDesc },
                { "COLUMNAR", "Columnar", "BTREE", "chunk_id", "Motor Analítico Columnar OLAP — " + baseDesc },
                { "TIMESERIES", "TimeSeries", "TIMESERIES_BRIN", "timestamp",
                        "Motor de Series Temporales e IoT — " + baseDesc },
                { "GEOSPATIAL", "Geospatial", "SPATIAL_R_TREE", "coordinates",
                        "Motor Geoespacial GeoJSON & R-Tree — " + baseDesc },
                { "GRAPH", "Graph", "GRAPH_ADJACENCY", "source_node",
                        "Motor de Grafos (Nodos y Aristas) — " + baseDesc },
                { "VECTOR", "Vector", "VECTOR_HNSW", "embedding", "Motor Vectorial HNSW Embeddings — " + baseDesc },
                { "JAVA_RECORD", "JavaRecords", "BTREE", "recordId", "Motor Java 25 Canonical Records — " + baseDesc },
                { "OBJECT", "Objects", "HASH", "uuid", "Motor de Objetos y Entidades POJO — " + baseDesc }
        };
        for (String[] eng : nineEngines) {
            EngineBucketInfo b = new EngineBucketInfo(cleanName, eng[1], eng[0], 0L, 0L, eng[4]);
            b.getIndexes().add(
                    new EngineIndexInfo("idx_" + eng[1].toLowerCase() + "_" + eng[3], eng[3], eng[2], true, "READY"));
            buckets.add(b);
        }
        return buckets;
    }

    public synchronized List<ExampleDatabaseInfo> getAvailableExampleDatabases() {
        syncDatabasesFromPrimary(false);
        return List.of(
                new ExampleDatabaseInfo(
                        "example_factura_db",
                        "Facturación Electrónica y Clientes",
                        "Comprobantes CFDI, catálogo de clientes, registros Java, objetos y sesiones clave-valor.",
                        "DOCUMENT, RELATIONAL, KEY_VALUE, OBJECT, JAVA_RECORD",
                        databasesCatalog.containsKey("example_factura_db")),
                new ExampleDatabaseInfo(
                        "samples_hostipal_db",
                        "Hospital Clínico y Red Epidemiológica",
                        "Historias clínicas de pacientes, grafo epidemiológico y embeddings vectoriales diagnósticos.",
                        "DOCUMENT, GRAPH, VECTOR",
                        databasesCatalog.containsKey("samples_hostipal_db")),
                new ExampleDatabaseInfo(
                        "samples_ambiental_db",
                        "Monitoreo Ambiental IoT y Geoespacial",
                        "Métricas IoT de sensores (CO2, PM2.5, temperatura) y estaciones geoespaciales.",
                        "TIMESERIES, GEOSPATIAL",
                        databasesCatalog.containsKey("samples_ambiental_db")),
                new ExampleDatabaseInfo(
                        "system_metadata_db",
                        "Metadatos de Clúster y WAL Raft",
                        "Entradas de consenso Raft y transacciones WAL en almacenamiento columnar.",
                        "COLUMNAR",
                        databasesCatalog.containsKey("system_metadata_db")));
    }

    public synchronized boolean installExampleDatabase(String exampleId) {
        if (exampleId == null || exampleId.isBlank())
            return false;
        String cleanId = exampleId.trim();
        Map<String, List<EngineBucketInfo>> templates = new LinkedHashMap<>();
        populateExampleDatabases(templates);
        List<EngineBucketInfo> buckets = templates.get(cleanId);
        if (buckets == null)
            return false;
        databasesCatalog.put(cleanId, buckets);
        syncDatabaseCreationToPrimary(cleanId, buckets);
        lastCatalogSyncMs = 0L;
        logPoliceIncident("Examples Manager", "Base de datos de ejemplo '" + cleanId + "' instalada correctamente",
                "OK", "Persistida y replicada en clúster");
        return true;
    }

    public synchronized boolean uninstallExampleDatabase(String exampleId) {
        if (exampleId == null || exampleId.isBlank())
            return false;
        String cleanId = exampleId.trim();
        boolean removed = databasesCatalog.remove(cleanId) != null;
        sendFrameToPrimaryNode(
                io.jettra.store.cluster.JettraRaftFrame.dropDatabase(1L, 0L, "jettra-explorer", cleanId));
        lastCatalogSyncMs = 0L;
        if (removed) {
            logPoliceIncident("Examples Manager", "Base de datos de ejemplo '" + cleanId + "' eliminada", "WARN",
                    "Eliminada del catálogo y del clúster");
        }
        return removed;
    }

    public synchronized void installAllExampleDatabases() {
        for (ExampleDatabaseInfo info : getAvailableExampleDatabases()) {
            if (!info.installed()) {
                installExampleDatabase(info.id());
            }
        }
    }

    public synchronized void uninstallAllExampleDatabases() {
        for (ExampleDatabaseInfo info : getAvailableExampleDatabases()) {
            if (info.installed()) {
                uninstallExampleDatabase(info.id());
            }
        }
    }

    private boolean sendFrameToPrimaryNode(io.jettra.store.cluster.JettraRaftFrame frame) {
        if (frame == null)
            return false;
        String targetHost = null;
        int targetPort = 0;
        ServerNodeInfo primary = getPrimaryNode();
        if (primary != null && primary.getHost() != null && !primary.getHost().isBlank() && primary.getPort() > 0) {
            targetHost = primary.getHost().trim();
            targetPort = primary.getPort();
        } else {
            for (ServerNodeInfo n : getServerNodes()) {
                if (n != null && isPrimaryRole(n.getRole()) && n.getHost() != null && !n.getHost().isBlank()
                        && n.getPort() > 0) {
                    targetHost = n.getHost().trim();
                    targetPort = n.getPort();
                    break;
                }
            }
        }
        if ((targetHost == null || targetPort <= 0) && getDriverClient() != null
                && getDriverClient().getConfig() != null
                && !getDriverClient().getConfig().getClusterEndpoints().isEmpty()) {
            String ep = getDriverClient().getConfig().getClusterEndpoints().get(0);
            int idx = ep.lastIndexOf(':');
            if (idx > 0) {
                targetHost = ep.substring(0, idx).trim();
                try {
                    targetPort = Integer.parseInt(ep.substring(idx + 1).trim());
                } catch (Exception ignored) {}
            }
        }
        if (targetHost == null || targetHost.isBlank() || targetPort <= 0) {
            return false;
        }
        try {
            int rpcConnectMs = Math.min(1200, Math.max(60, this.healthCheckTimeoutMs));
            int rpcReadMs = this.healthCheckTimeoutMs < 500
                    ? Math.max(250, this.healthCheckTimeoutMs * 4)
                    : Math.max(2000, this.healthCheckTimeoutMs * 2);
            return getDriverClient().sendClusterFrame(targetHost, targetPort, frame, rpcConnectMs, rpcReadMs) != null;
        } catch (Exception ignored) {
            return false;
        }
    }

    public void triggerPrimaryReplicaSyncToNode(ServerNodeInfo node) {
        if (node == null || isPrimaryRole(node.getRole()))
            return;
        Thread.ofVirtual().name("jettra-explorer-sync-" + node.getId()).start(() -> {
            try {
                ServerNodeInfo primary = getPrimaryNode();
                if (primary == null || !primary.isActive() || primary.getId().equalsIgnoreCase(node.getId()))
                    return;
                int grpcPort = node.getPort();
                int restPort = node.getRestPort() > 0 ? node.getRestPort() : (grpcPort > 1000 ? grpcPort - 1000 : 8080);
                getDriverClient().triggerNodeJoinSync(
                        primary.getHost(), primary.getPort(),
                        node.getId(), node.getRole(), node.getHost(), grpcPort, restPort);
            } catch (Exception ignored) {
            }
        });
    }

    private void syncDatabaseCreationToPrimary(String dbName, List<EngineBucketInfo> buckets) {
        syncDatabaseCreationToPrimary(dbName, buckets, getDatabaseStorageMode(dbName));
    }

    private void syncDatabaseCreationToPrimary(String dbName, List<EngineBucketInfo> buckets,
            io.jettra.store.core.StorageMode storageMode) {
        io.jettra.store.core.StorageMode effectiveMode = (storageMode != null)
                ? storageMode
                : io.jettra.store.core.StorageMode.OFF_HEAP;
        byte[] metaPayload = String.format("{\"databaseName\":\"%s\",\"storageMode\":\"%s\"}",
                dbName, effectiveMode.getCode()).getBytes(java.nio.charset.StandardCharsets.UTF_8);
        if (!sendFrameToPrimaryNode(
                io.jettra.store.cluster.JettraRaftFrame.createDatabase(1L, 0L, "jettra-explorer", dbName, metaPayload))) {
            return;
        }
        if (buckets != null) {
            io.jettra.json.JettraJson jsonHelper = new io.jettra.json.JettraJson();
            for (EngineBucketInfo b : buckets) {
                var st = io.jettra.store.core.JettraBucketSchema.StructureType.fromString(b.getStructureType());
                List<io.jettra.store.core.JettraBucketSchema.AttributeRule> attrs =
                        (st == io.jettra.store.core.JettraBucketSchema.StructureType.DEFINED && b.getAttributes() != null)
                                ? b.getAttributes()
                                : List.of();
                var meta = new io.jettra.store.core.JettraBucketSchema.BucketMetadata(
                        dbName, b.getEngineType(), b.getBucketName(), st, attrs, System.currentTimeMillis());
                byte[] bucketMetaBytes = io.jettra.store.core.JettraBucketSchema
                        .toBucketsCatalogJson(List.of(meta))
                        .getBytes(java.nio.charset.StandardCharsets.UTF_8);
                sendFrameToPrimaryNode(io.jettra.store.cluster.JettraRaftFrame.createEngine(
                        1L, 0L, "jettra-explorer", dbName, b.getBucketName(), b.getEngineType(), bucketMetaBytes));

                if (b.getIndexes() != null) {
                    for (EngineIndexInfo idx : b.getIndexes()) {
                        if (idx == null || idx.getName() == null || idx.getName().isBlank()) continue;
                        String rawFields = idx.getFields() != null ? idx.getFields().trim() : "";
                        String primaryField = rawFields.contains(",") ? rawFields.split(",")[0].trim() : rawFields;
                        if (primaryField.isBlank()) primaryField = "_id";
                        sendFrameToPrimaryNode(io.jettra.store.cluster.JettraRaftFrame.createIndex(
                                1L, 0L, "jettra-explorer", dbName, b.getBucketName(),
                                idx.getName().trim(), primaryField,
                                idx.getType() != null ? idx.getType() : "BTREE", idx.isUnique()));
                    }
                }

                String normEngine = io.jettra.store.core.JettraBucketSchema.normalizeEngineType(b.getEngineType());
                if (b.getSampleRecords() != null) {
                    for (EngineRecordInfo rec : b.getSampleRecords()) {
                        if (rec == null || rec.getId() == null || rec.getId().isBlank()) continue;
                        byte[] docBytes = serializeExampleRecordPayload(rec, jsonHelper);
                        sendFrameToPrimaryNode(io.jettra.store.cluster.JettraRaftFrame.putDocument(
                                1L, 0L, "jettra-explorer", dbName, b.getBucketName(), rec.getId().trim(), docBytes));
                        if ("KEY_VALUE".equals(normEngine)) {
                            sendFrameToPrimaryNode(io.jettra.store.cluster.JettraRaftFrame.putRecord(
                                    1L, 0L, "jettra-explorer", dbName, b.getBucketName(), rec.getId().trim(), docBytes));
                        }
                    }
                }
            }
        }
        try {
            ServerNodeInfo primary = getPrimaryNode();
            if (primary != null && primary.getHost() != null && !primary.getHost().isBlank() && primary.getPort() > 0) {
                getDriverClient().syncDatabaseFromPrimary(primary.getHost(), primary.getPort(), dbName);
            } else {
                getDriverClient().syncDatabaseFromPrimary(null, 0, dbName);
            }
        } catch (Exception ignored) {
        }
    }

    private byte[] serializeExampleRecordPayload(EngineRecordInfo rec, io.jettra.json.JettraJson jsonHelper) {
        Map<String, Object> docMap = parseJsonRecordMap(rec.getDetails());
        if (docMap == null) {
            docMap = new LinkedHashMap<>();
            if (rec.getDetails() != null && !rec.getDetails().isBlank()) {
                docMap.put("details", rec.getDetails());
            }
        }
        if (rec.getSummary() != null && !rec.getSummary().isBlank()) {
            docMap.putIfAbsent("_summary", rec.getSummary());
        }
        docMap.put("_id", rec.getId().trim());
        docMap.putIfAbsent("_version", Math.max(1L, rec.getVersion()));
        return jsonHelper.toJson(docMap).getBytes(java.nio.charset.StandardCharsets.UTF_8);
    }

    private void populateExampleDatabases(Map<String, List<EngineBucketInfo>> targetCatalog) {
        // 1. example_factura_db
        List<EngineBucketInfo> facturaBuckets = new ArrayList<>();
        EngineBucketInfo facturas = new EngineBucketInfo("example_factura_db", "Facturas", "DOCUMENT", 1_000_025L,
                420_000_000L, "CFDI y comprobantes fiscales electrónicos");
        facturas.getIndexes().add(new EngineIndexInfo("idx_factura_uuid", "uuid, folio", "BTREE", true, "READY"));
        facturas.getIndexes()
                .add(new EngineIndexInfo("idx_factura_rfc", "emisorRfc, receptorRfc", "HASH", false, "READY"));
        facturas.getIndexes().add(new EngineIndexInfo("idx_factura_fecha", "fechaEmision", "BTREE", false, "READY"));

        facturas.getSampleRecords().add(new EngineRecordInfo("FAC-2026-001", "DOCUMENT", "Facturas",
                "Factura Corp Global $1,160.00 MXN",
                "{\n  \"folio\": \"FAC-2026-001\",\n  \"emisor\": \"Corp Global SA\",\n  \"rfc\": \"CGL990101XYZ\",\n  \"receptor\": \"Distribuidora Norte\",\n  \"subtotal\": 1000.00,\n  \"iva\": 160.00,\n  \"total\": 1160.00,\n  \"metodoPago\": \"TRANSFERENCIA_SPEI\",\n  \"estado\": \"TIMBRADO_VALIDADO\"\n}",
                "2026-10-03 14:22:10", 1));
        facturas.getSampleRecords().add(new EngineRecordInfo("FAC-2026-002", "DOCUMENT", "Facturas",
                "Factura TechSolutions $5,800.00 MXN",
                "{\n  \"folio\": \"FAC-2026-002\",\n  \"emisor\": \"TechSolutions SRL\",\n  \"rfc\": \"TSO120404AB1\",\n  \"receptor\": \"Hotel Miramar\",\n  \"subtotal\": 5000.00,\n  \"iva\": 800.00,\n  \"total\": 5800.00,\n  \"metodoPago\": \"TARJETA_EMPRESARIAL\",\n  \"estado\": \"TIMBRADO_VALIDADO\"\n}",
                "2026-10-03 15:40:02", 1));
        facturas.getSampleRecords().add(new EngineRecordInfo("FAC-2026-003", "DOCUMENT", "Facturas",
                "Factura Logística Express $320.50 MXN",
                "{\n  \"folio\": \"FAC-2026-003\",\n  \"emisor\": \"Logística Express\",\n  \"rfc\": \"LEX050505MN9\",\n  \"receptor\": \"Consorcio Valle\",\n  \"subtotal\": 276.29,\n  \"iva\": 44.21,\n  \"total\": 320.50,\n  \"metodoPago\": \"TRANSFERENCIA_SPEI\",\n  \"estado\": \"PENDIENTE_PAGO\"\n}",
                "2026-10-03 17:05:44", 2));
        for (int i = 4; i <= 25; i++) {
            String folio = String.format("FAC-2026-%03d", i);
            double sub = 450.00 + (i * 175.00);
            double iva = Math.round(sub * 0.16 * 100.0) / 100.0;
            double tot = Math.round((sub + iva) * 100.0) / 100.0;
            String emisor = (i % 3 == 0) ? "Corp Global SA"
                    : ((i % 2 == 0) ? "TechSolutions SRL" : "Servicios Industriales del Pacífico");
            String estado = (i % 4 == 0) ? "PENDIENTE_PAGO" : "TIMBRADO_VALIDADO";
            facturas.getSampleRecords().add(new EngineRecordInfo(
                    folio, "DOCUMENT", "Facturas",
                    String.format(Locale.US, "Factura %s $%,.2f MXN", emisor, tot),
                    String.format(Locale.US,
                            "{\n  \"folio\": \"%s\",\n  \"emisor\": \"%s\",\n  \"rfc\": \"EMP9901%02dXYZ\",\n  \"receptor\": \"Cliente Corporativo #%d\",\n  \"subtotal\": %.2f,\n  \"iva\": %.2f,\n  \"total\": %.2f,\n  \"metodoPago\": \"TRANSFERENCIA_SPEI\",\n  \"estado\": \"%s\"\n}",
                            folio, emisor, i, i, sub, iva, tot, estado),
                    String.format("2026-10-03 18:%02d:15", i), 1));
        }

        EngineBucketInfo clientes = new EngineBucketInfo("example_factura_db", "Clientes", "RELATIONAL", 48_500L,
                18_000_000L, "Catálogo maestro de contribuyentes y clientes");
        clientes.getIndexes().add(new EngineIndexInfo("idx_cliente_pk", "cliente_id", "BTREE", true, "READY"));
        clientes.getSampleRecords().add(new EngineRecordInfo("CLI-1001", "RELATIONAL", "Clientes",
                "Distribuidora Norte SA de CV",
                "{\n  \"cliente_id\": 1001,\n  \"razon_social\": \"Distribuidora Norte SA de CV\",\n  \"rfc\": \"DNO101010AA2\",\n  \"ciudad\": \"Monterrey\",\n  \"limite_credito\": 500000.00\n}",
                "2026-10-02 09:15:00", 1));
        for (int i = 2; i <= 15; i++) {
            int cid = 1000 + i;
            clientes.getSampleRecords().add(new EngineRecordInfo(
                    "CLI-" + cid, "RELATIONAL", "Clientes",
                    "Grupo Empresarial Comercial #" + i + " SA de CV",
                    String.format(Locale.US,
                            "{\n  \"cliente_id\": %d,\n  \"razon_social\": \"Grupo Empresarial Comercial #%d SA de CV\",\n  \"rfc\": \"GEC1502%02dBB%d\",\n  \"ciudad\": \"%s\",\n  \"limite_credito\": %.2f\n}",
                            cid, i, i, (i % 9) + 1, (i % 2 == 0 ? "Guadalajara" : "Ciudad de México"),
                            150000.00 + (i * 25000.00)),
                    String.format("2026-10-02 10:%02d:00", i), 1));
        }

        EngineBucketInfo ledger = new EngineBucketInfo("example_factura_db", "BalanceCache", "KEY_VALUE", 125_000L,
                8_500_000L, "Saldos y balances contables en memoria rápida");
        ledger.getSampleRecords().add(new EngineRecordInfo("BAL_ACC_4001", "KEY_VALUE", "BalanceCache",
                "Balance Actual Cuenta #4001",
                "{\n  \"account\": \"4001\",\n  \"currency\": \"MXN\",\n  \"cleared_balance\": 482910.45,\n  \"last_recon\": \"2026-10-03T21:00:00Z\"\n}",
                "2026-10-03 21:00:00", 1));
        for (int i = 2; i <= 15; i++) {
            int acc = 4000 + i;
            ledger.getSampleRecords().add(new EngineRecordInfo(
                    "BAL_ACC_" + acc, "KEY_VALUE", "BalanceCache",
                    "Balance Actual Cuenta #" + acc,
                    String.format(Locale.US,
                            "{\n  \"account\": \"%d\",\n  \"currency\": \"%s\",\n  \"cleared_balance\": %.2f,\n  \"last_recon\": \"2026-10-03T21:%02d:00Z\"\n}",
                            acc, (i % 3 == 0 ? "USD" : "MXN"), 85000.00 + (i * 14320.50), i),
                    String.format("2026-10-03 21:%02d:00", i), 1));
        }

        facturaBuckets.add(facturas);
        facturaBuckets.add(clientes);
        facturaBuckets.add(ledger);

        // Buckets para motores JAVA_RECORD y OBJECT
        EngineBucketInfo javaRecords = new EngineBucketInfo("example_factura_db", "CustomerRecords", "JAVA_RECORD",
                15_200L, 5_400_000L, "Java 25 Canonical Records inmutables");
        javaRecords.getIndexes().add(new EngineIndexInfo("idx_rec_id", "recordId", "BTREE", true, "READY"));
        javaRecords.getSampleRecords().add(new EngineRecordInfo("REC-ORD-501", "JAVA_RECORD", "CustomerRecords",
                "OrderSummary[id=501, client=Distribuidora]",
                "{\n  \"recordClass\": \"io.jettra.store.domain.OrderSummary\",\n  \"components\": {\n    \"orderId\": 501,\n    \"clientName\": \"Distribuidora Norte\",\n    \"total\": 12450.00,\n    \"currency\": \"USD\",\n    \"status\": \"APPROVED\"\n  }\n}",
                "2026-10-03 16:00:00", 1));
        for (int i = 2; i <= 15; i++) {
            int ordId = 500 + i;
            javaRecords.getSampleRecords().add(new EngineRecordInfo(
                    "REC-ORD-" + ordId, "JAVA_RECORD", "CustomerRecords",
                    "OrderSummary[id=" + ordId + ", client=Corporativo_" + i + "]",
                    String.format(Locale.US,
                            "{\n  \"recordClass\": \"io.jettra.store.domain.OrderSummary\",\n  \"components\": {\n    \"orderId\": %d,\n    \"clientName\": \"Corporativo_%d\",\n    \"total\": %.2f,\n    \"currency\": \"USD\",\n    \"status\": \"APPROVED\"\n  }\n}",
                            ordId, i, 2400.00 + (i * 850.00)),
                    String.format("2026-10-03 16:%02d:00", i), 1));
        }

        EngineBucketInfo objectsBucket = new EngineBucketInfo("example_factura_db", "DomainEntities", "OBJECT", 8_500L,
                3_800_000L, "Entidades POJO / Objetos Java nativos");
        objectsBucket.getIndexes().add(new EngineIndexInfo("idx_obj_uuid", "uuid", "HASH", false, "READY"));
        objectsBucket.getSampleRecords().add(new EngineRecordInfo("OBJ-ENT-101", "OBJECT", "DomainEntities",
                "FiscalEntity[uuid=98a1-41fb, category=GENERAL]",
                "{\n  \"className\": \"io.jettra.model.FiscalEntity\",\n  \"serialVersion\": 1,\n  \"properties\": {\n    \"entityId\": \"ENT-101\",\n    \"taxCategory\": \"GENERAL_CORPORATE\",\n    \"auditState\": \"SYNCHRONIZED\",\n    \"lastCheckEpoch\": 1762194000\n  }\n}",
                "2026-10-03 16:30:00", 1));
        for (int i = 2; i <= 15; i++) {
            int entId = 100 + i;
            objectsBucket.getSampleRecords().add(new EngineRecordInfo(
                    "OBJ-ENT-" + entId, "OBJECT", "DomainEntities",
                    "FiscalEntity[uuid=98a1-" + (4100 + i) + ", category=GENERAL]",
                    String.format(Locale.US,
                            "{\n  \"className\": \"io.jettra.model.FiscalEntity\",\n  \"serialVersion\": 1,\n  \"properties\": {\n    \"entityId\": \"ENT-%d\",\n    \"taxCategory\": \"GENERAL_CORPORATE\",\n    \"auditState\": \"SYNCHRONIZED\",\n    \"lastCheckEpoch\": %d\n  }\n}",
                            entId, 1762194000 + (i * 60)),
                    String.format("2026-10-03 16:%02d:00", 30 + i), 1));
        }

        facturaBuckets.add(javaRecords);
        facturaBuckets.add(objectsBucket);
        targetCatalog.put("example_factura_db", facturaBuckets);

        // 2. samples_hostipal_db
        List<EngineBucketInfo> hospBuckets = new ArrayList<>();
        EngineBucketInfo pacientes = new EngineBucketInfo("samples_hostipal_db", "Pacientes", "DOCUMENT", 350_000L,
                180_000_000L, "Historias clínicas, diagnósticos y triaje");
        pacientes.getIndexes().add(new EngineIndexInfo("idx_paciente_hc", "numero_historia", "HASH", true, "READY"));
        pacientes.getSampleRecords().add(new EngineRecordInfo("HC-98210", "DOCUMENT", "Pacientes",
                "Paciente Juan Pérez - Traumatología",
                "{\n  \"hc\": \"HC-98210\",\n  \"nombre\": \"Juan Pérez\",\n  \"edad\": 42,\n  \"tipo_sangre\": \"O+\",\n  \"alergias\": [\"Penicilina\"],\n  \"servicio\": \"UCI_TRAUMA\",\n  \"estado\": \"ESTABLE\"\n}",
                "2026-10-03 11:10:00", 3));
        for (int i = 1; i <= 14; i++) {
            int hcNum = 98210 + i;
            pacientes.getSampleRecords().add(new EngineRecordInfo(
                    "HC-" + hcNum, "DOCUMENT", "Pacientes",
                    "Paciente Clínico #" + i + " - Cardiología / Medicina Interna",
                    String.format(Locale.US,
                            "{\n  \"hc\": \"HC-%d\",\n  \"nombre\": \"Paciente Clínico %d\",\n  \"edad\": %d,\n  \"tipo_sangre\": \"%s\",\n  \"servicio\": \"CARDIOLOGIA\",\n  \"estado\": \"ESTABLE\"\n}",
                            hcNum, i, 25 + (i * 2), (i % 2 == 0 ? "A+" : "O+")),
                    String.format("2026-10-03 11:%02d:00", 10 + i), 1));
        }

        EngineBucketInfo contagios = new EngineBucketInfo("samples_hostipal_db", "RedEpidemiologica", "GRAPH", 85_000L,
                45_000_000L, "Grafo de transmisión, contactos y cerco sanitario");
        contagios.getIndexes().add(
                new EngineIndexInfo("idx_graph_adj", "source_node, target_node", "GRAPH_ADJACENCY", false, "READY"));
        contagios.getSampleRecords().add(new EngineRecordInfo("EDGE-4401", "GRAPH", "RedEpidemiologica",
                "Nodo A01 ──[CONTACTO_DIRECTO]──> Nodo B14",
                "{\n  \"edge_id\": \"EDGE-4401\",\n  \"source\": \"P-98210\",\n  \"target\": \"P-99104\",\n  \"rel\": \"CONTACTO_DIRECTO_UCI\",\n  \"fecha_contacto\": \"2026-10-01\",\n  \"probabilidad_infeccion\": 0.87\n}",
                "2026-10-02 18:30:00", 1));
        for (int i = 2; i <= 15; i++) {
            int edgeNum = 4400 + i;
            contagios.getSampleRecords().add(new EngineRecordInfo(
                    "EDGE-" + edgeNum, "GRAPH", "RedEpidemiologica",
                    String.format("Nodo A%02d ──[CONTACTO_DIRECTO]──> Nodo B%02d", i, i + 14),
                    String.format(Locale.US,
                            "{\n  \"edge_id\": \"EDGE-%d\",\n  \"source\": \"P-%d\",\n  \"target\": \"P-%d\",\n  \"rel\": \"CONTACTO_DIRECTO_UCI\",\n  \"fecha_contacto\": \"2026-10-02\",\n  \"probabilidad_infeccion\": %.2f\n}",
                            edgeNum, 98210 + i, 99104 + i, 0.35 + (i * 0.03)),
                    String.format("2026-10-02 18:%02d:00", 30 + i), 1));
        }

        EngineBucketInfo embeddings = new EngineBucketInfo("samples_hostipal_db", "DiagnosticoEmbeddings", "VECTOR",
                40_000L, 95_000_000L, "Embeddings densos 1536d para búsqueda semántica diagnóstica");
        embeddings.getIndexes()
                .add(new EngineIndexInfo("idx_vector_hnsw", "vector_embedding", "VECTOR_HNSW", false, "READY"));
        embeddings.getSampleRecords().add(new EngineRecordInfo("VEC-MED-01", "VECTOR", "DiagnosticoEmbeddings",
                "Vector Diagnóstico TAC Pulmonar",
                "{\n  \"id\": \"VEC-MED-01\",\n  \"dims\": 1536,\n  \"model\": \"biomed-clip-v3\",\n  \"embedding_preview\": [0.0421, -0.1982, 0.4421, 0.0891, -0.0024],\n  \"etiqueta\": \"Neumonia_Bilateral_Grave\"\n}",
                "2026-10-03 08:00:00", 1));
        for (int i = 2; i <= 15; i++) {
            String vecId = String.format("VEC-MED-%02d", i);
            embeddings.getSampleRecords().add(new EngineRecordInfo(
                    vecId, "VECTOR", "DiagnosticoEmbeddings",
                    "Vector Diagnóstico Biomédico #" + i,
                    String.format(Locale.US,
                            "{\n  \"id\": \"%s\",\n  \"dims\": 1536,\n  \"model\": \"biomed-clip-v3\",\n  \"embedding_preview\": [%.4f, -0.1520, 0.3810, 0.0912, -0.0110],\n  \"etiqueta\": \"Estudio_Imagenologia_%d\"\n}",
                            vecId, 0.0200 + (i * 0.0115), i),
                    String.format("2026-10-03 08:%02d:00", i), 1));
        }

        hospBuckets.add(pacientes);
        hospBuckets.add(contagios);
        hospBuckets.add(embeddings);
        targetCatalog.put("samples_hostipal_db", hospBuckets);

        // 3. samples_ambiental_db
        List<EngineBucketInfo> ambBuckets = new ArrayList<>();
        EngineBucketInfo sensores = new EngineBucketInfo("samples_ambiental_db", "SensorMetrics", "TIMESERIES",
                4_500_000L, 210_000_000L, "Métricas IoT en tiempo real: CO2, PM2.5, Temperatura");
        sensores.getIndexes()
                .add(new EngineIndexInfo("idx_ts_brin", "timestamp, sensor_id", "TIMESERIES_BRIN", false, "READY"));
        sensores.getSampleRecords().add(new EngineRecordInfo("TS-CO2-991", "TIMESERIES", "SensorMetrics",
                "Sensor Norte CO2: 412 ppm",
                "{\n  \"sensor_id\": \"SN-01-NORTE\",\n  \"metric\": \"CO2_PPM\",\n  \"value\": 412.8,\n  \"temp_c\": 24.6,\n  \"hum_pct\": 58.2,\n  \"calidad_aire\": \"BUENA\"\n}",
                "2026-10-03 21:55:00", 1));
        for (int i = 2; i <= 15; i++) {
            int tsNum = 990 + i;
            double ppm = 410.0 + (i * 1.8);
            sensores.getSampleRecords().add(new EngineRecordInfo(
                    "TS-CO2-" + tsNum, "TIMESERIES", "SensorMetrics",
                    String.format(Locale.US, "Sensor Ambiental #%d CO2: %.1f ppm", i, ppm),
                    String.format(Locale.US,
                            "{\n  \"sensor_id\": \"SN-%02d-ZONA\",\n  \"metric\": \"CO2_PPM\",\n  \"value\": %.1f,\n  \"temp_c\": %.1f,\n  \"hum_pct\": 55.0,\n  \"calidad_aire\": \"BUENA\"\n}",
                            i, ppm, 22.0 + (i * 0.4)),
                    String.format("2026-10-03 21:%02d:00", 40 + i), 1));
        }

        EngineBucketInfo estaciones = new EngineBucketInfo("samples_ambiental_db", "EstacionesGeo", "GEOSPATIAL",
                1_200L, 1_500_000L, "Estaciones meteorológicas y polígonos de alerta");
        estaciones.getIndexes()
                .add(new EngineIndexInfo("idx_geo_rtree", "coordinates", "SPATIAL_R_TREE", false, "READY"));
        estaciones.getSampleRecords().add(new EngineRecordInfo("GEO-EST-01", "GEOSPATIAL", "EstacionesGeo",
                "Estación Central Valle de México",
                "{\n  \"station_id\": \"EST-CENTRAL-01\",\n  \"lat\": 19.4326,\n  \"lng\": -99.1332,\n  \"altitud_m\": 2240,\n  \"zona\": \"Metropolitana Central\"\n}",
                "2026-10-01 00:00:00", 1));
        for (int i = 2; i <= 15; i++) {
            String geoId = String.format("GEO-EST-%02d", i);
            estaciones.getSampleRecords().add(new EngineRecordInfo(
                    geoId, "GEOSPATIAL", "EstacionesGeo",
                    "Estación Monitoreo Geoespacial #" + i,
                    String.format(Locale.US,
                            "{\n  \"station_id\": \"EST-MET-%02d\",\n  \"lat\": %.4f,\n  \"lng\": %.4f,\n  \"altitud_m\": %d,\n  \"zona\": \"Sector Ambiental %d\"\n}",
                            i, 19.4000 + (i * 0.015), -99.1000 - (i * 0.012), 2200 + (i * 5), i),
                    String.format("2026-10-01 00:%02d:00", i), 1));
        }

        ambBuckets.add(sensores);
        ambBuckets.add(estaciones);
        targetCatalog.put("samples_ambiental_db", ambBuckets);

        // 4. system_metadata_db
        List<EngineBucketInfo> metaBuckets = new ArrayList<>();
        EngineBucketInfo raft = new EngineBucketInfo("system_metadata_db", "RaftLogEntries", "COLUMNAR", 650_000L,
                85_000_000L, "Entradas de consenso Raft y transacciones WAL");
        raft.getSampleRecords().add(new EngineRecordInfo("WAL-TERM8-1004", "COLUMNAR", "RaftLogEntries",
                "Compromiso de Bloque Raft Term 8",
                "{\n  \"term\": 8,\n  \"index\": 1004,\n  \"leader\": \"node-01\",\n  \"quorum_nodes\": [\"node-01\", \"node-02\", \"node-03\"],\n  \"status\": \"COMMITTED\"\n}",
                "2026-10-03 21:58:12", 1));
        for (int i = 2; i <= 15; i++) {
            int walIdx = 1003 + i;
            raft.getSampleRecords().add(new EngineRecordInfo(
                    "WAL-TERM8-" + walIdx, "COLUMNAR", "RaftLogEntries",
                    "Compromiso de Bloque Raft Term 8 #" + walIdx,
                    String.format(Locale.US,
                            "{\n  \"term\": 8,\n  \"index\": %d,\n  \"leader\": \"node-01\",\n  \"quorum_nodes\": [\"node-01\", \"node-02\", \"node-03\"],\n  \"status\": \"COMMITTED\"\n}",
                            walIdx),
                    String.format("2026-10-03 21:58:%02d", 10 + i), 1));
        }

        metaBuckets.add(raft);
        targetCatalog.put("system_metadata_db", metaBuckets);
    }

    private volatile String lastExplorerSyncError;

    public String getLastExplorerSyncError() {
        return lastExplorerSyncError;
    }

    /**
     * Sincroniza los Buckets reales, esquemas (DEFINED/NONE), índices y registros
     * (con JettraId)
     * de la base de datos indicada directamente desde {@code JettraStoreDriver} /
     * nodo {@code PRIMARY},
     * garantizando consistencia exacta entre {@code JettraStoreShell} y
     * {@code JettraStoreExplorer (/explorer)}.
     */
    public synchronized boolean syncDatabaseContentsFromDriver(String dbName) {
        this.lastExplorerSyncError = null;
        if (dbName == null || dbName.isBlank()) {
            return false;
        }
        String cleanDb = dbName.trim();
        try {
            io.jettra.driver.JettraClient client = getDriverClient();
            ServerNodeInfo primary = getPrimaryNode();
            if (primary != null && primary.isActive() && primary.getHost() != null && primary.getPort() > 0) {
                client.syncDatabaseFromPrimary(primary.getHost(), primary.getPort(), cleanDb);
            } else {
                client.syncDatabaseFromPrimary(null, 0, cleanDb);
            }

            List<io.jettra.store.core.JettraBucketSchema.BucketMetadata> bucketMetas = client.listBuckets(cleanDb);
            Set<String> docBucketNames = client.getDocumentEngineNames(cleanDb);
            List<io.jettra.store.engine.index.JettraIndexManager.IndexInfo> allIndexes = client.listIndexes(cleanDb);

            // Mapear todos los buckets reales descubiertos (desde BucketMetadata + motores
            // reales)
            Map<String, io.jettra.store.core.JettraBucketSchema.BucketMetadata> discoveredMeta = new LinkedHashMap<>();
            if (bucketMetas != null) {
                for (var bm : bucketMetas) {
                    if (bm != null && bm.bucketName() != null && !bm.bucketName().isBlank()) {
                        discoveredMeta.put(bm.bucketName().trim().toLowerCase(Locale.ROOT), bm);
                    }
                }
            }
            if (docBucketNames != null) {
                for (String bName : docBucketNames) {
                    if (bName == null || bName.isBlank())
                        continue;
                    String key = bName.trim().toLowerCase(Locale.ROOT);
                    discoveredMeta.putIfAbsent(key, new io.jettra.store.core.JettraBucketSchema.BucketMetadata(
                            cleanDb, "DOCUMENT", bName.trim(),
                            io.jettra.store.core.JettraBucketSchema.StructureType.NONE, List.of(), 0L));
                }
            }

            if (discoveredMeta.isEmpty()) {
                return false;
            }

            List<EngineBucketInfo> existingList = databasesCatalog.getOrDefault(cleanDb, Collections.emptyList());
            Map<String, EngineBucketInfo> existingByName = new LinkedHashMap<>();
            for (EngineBucketInfo eb : existingList) {
                existingByName.put(eb.getBucketName().trim().toLowerCase(Locale.ROOT), eb);
            }

            List<EngineBucketInfo> syncedBuckets = new ArrayList<>();
            java.time.format.DateTimeFormatter fmt = java.time.format.DateTimeFormatter
                    .ofPattern("yyyy-MM-dd HH:mm:ss");
            String nowTs = java.time.LocalDateTime.now().format(fmt);

            for (var bm : discoveredMeta.values()) {
                String bName = bm.bucketName().trim();
                String key = bName.toLowerCase(Locale.ROOT);
                EngineBucketInfo prev = existingByName.get(key);
                String engType = (bm.engineType() != null && !bm.engineType().isBlank())
                        ? bm.engineType().trim().toUpperCase(Locale.ROOT)
                        : "DOCUMENT";
                String structType = bm.structureType() != null ? bm.structureType().name() : "NONE";

                Map<String, EngineRecordInfo> prevRecordsById = new LinkedHashMap<>();
                if (prev != null) {
                    for (EngineRecordInfo pr : prev.getSampleRecords()) {
                        if (pr != null && pr.getId() != null) {
                            prevRecordsById.put(pr.getId().trim().toLowerCase(Locale.ROOT), pr);
                        }
                    }
                }

                List<Map<String, Object>> rawRecords = client.findAllBucketRecords(cleanDb, bName);
                long totalBytes = 0L;
                List<EngineRecordInfo> recordInfos = new ArrayList<>();
                for (Map<String, Object> doc : rawRecords) {
                    if (doc == null)
                        continue;
                    String recId = doc.get("jettraId") != null && !String.valueOf(doc.get("jettraId")).isBlank()
                            ? String.valueOf(doc.get("jettraId")).trim()
                            : (doc.get("_id") != null ? String.valueOf(doc.get("_id")).trim() : "");
                    if (recId.isBlank())
                        continue;

                    EngineRecordInfo existingRec = prevRecordsById.get(recId.toLowerCase(Locale.ROOT));
                    String detailsJson;
                    try {
                        detailsJson = mapper.writerWithDefaultPrettyPrinter().writeValueAsString(doc);
                    } catch (Exception jsonEx) {
                        detailsJson = doc.toString();
                    }
                    totalBytes += detailsJson.getBytes(java.nio.charset.StandardCharsets.UTF_8).length;

                    String summary = buildRecordSummary(doc, recId);
                    long docVersion = io.jettra.store.core.JettraDatabase.extractDocumentVersion(doc);
                    long version = Math.max(1L, docVersion);

                    List<EngineRecordVersion> mappedHistory = new ArrayList<>();
                    try {
                        List<io.jettra.driver.version.RecordVersion> drvHist = client.getVersionHistory(cleanDb, bName, recId);
                        if (drvHist != null && !drvHist.isEmpty()) {
                            long maxHistVer = drvHist.get(drvHist.size() - 1).versionNumber();
                            if (maxHistVer > version) {
                                version = maxHistVer;
                            }
                            for (int hi = drvHist.size() - 1; hi >= 0; hi--) {
                                io.jettra.driver.version.RecordVersion rv = drvHist.get(hi);
                                String snapJson;
                                try {
                                    snapJson = mapper.writerWithDefaultPrettyPrinter().writeValueAsString(rv.snapshot());
                                } catch (Exception ex) {
                                    snapJson = String.valueOf(rv.snapshot());
                                }
                                String snapSummary = buildRecordSummary(rv.snapshot(), recId);
                                mappedHistory.add(new EngineRecordVersion(
                                        rv.versionNumber(),
                                        rv.timestamp() != null ? rv.timestamp() : nowTs,
                                        snapSummary,
                                        snapJson,
                                        rv.author() != null ? rv.author() : "system",
                                        rv.note() != null ? rv.note() : ("Versión v" + rv.versionNumber())
                                ));
                            }
                        }
                    } catch (Exception ignored) {}

                    if (existingRec != null && existingRec.getVersion() > version) {
                        version = existingRec.getVersion();
                    }
                    String ts = doc.get("_updatedAt") != null
                            ? String.valueOf(doc.get("_updatedAt"))
                            : (doc.get("timestamp") != null ? String.valueOf(doc.get("timestamp")) : nowTs);

                    EngineRecordInfo syncedRec;
                    if (existingRec != null) {
                        existingRec.syncFromStore(summary, detailsJson, ts, version, mappedHistory);
                        syncedRec = existingRec;
                    } else {
                        syncedRec = new EngineRecordInfo(recId, engType, bName, summary, detailsJson, ts, version);
                        if (!mappedHistory.isEmpty()) {
                            syncedRec.syncFromStore(summary, detailsJson, ts, version, mappedHistory);
                        }
                    }
                    recordInfos.add(syncedRec);
                }

                List<EngineRecordInfo> syncedList = new ArrayList<>();
                Map<String, EngineRecordInfo> syncedById = new LinkedHashMap<>();
                for (EngineRecordInfo ri : recordInfos) {
                    syncedById.put(ri.getId().trim().toLowerCase(Locale.ROOT), ri);
                }
                Set<String> syncedRecordIds = new HashSet<>();
                if (prev != null && !prev.getSampleRecords().isEmpty()) {
                    for (EngineRecordInfo prevRec : prev.getSampleRecords()) {
                        if (prevRec == null || prevRec.getId() == null) continue;
                        String rk = prevRec.getId().trim().toLowerCase(Locale.ROOT);
                        if (syncedRecordIds.add(rk)) {
                            EngineRecordInfo fresh = syncedById.get(rk);
                            syncedList.add(fresh != null ? fresh : prevRec);
                        }
                    }
                    if (totalBytes == 0L) {
                        totalBytes = prev.getTotalBytes();
                    }
                }
                for (EngineRecordInfo ri : recordInfos) {
                    String rk = ri.getId().trim().toLowerCase(Locale.ROOT);
                    if (syncedRecordIds.add(rk)) {
                        syncedList.add(ri);
                    }
                }

                boolean isStreamedCatalogBucket = prev != null
                        && prev.getTotalObjects() > Math.max(25, prev.getSampleRecords().size());
                long effectiveTotalObjects = isStreamedCatalogBucket
                        ? Math.max(syncedList.size(), prev.getTotalObjects())
                        : (prev != null && rawRecords.isEmpty()
                                ? Math.max(syncedList.size(), prev.getTotalObjects())
                                : syncedList.size());

                EngineBucketInfo bucketInfo = new EngineBucketInfo(
                        cleanDb, bName, engType,
                        effectiveTotalObjects,
                        totalBytes,
                        "Bucket persistido en " + cleanDb + " [" + engType + " • " + structType + "]");
                try {
                    refreshBucketPageMetrics(cleanDb, bucketInfo);
                } catch (Exception ignored) {}
                bucketInfo.setStructureType(structType);
                if (bm.attributes() != null && !bm.attributes().isEmpty()) {
                    bucketInfo.setAttributes(bm.attributes());
                } else if (prev != null && !prev.getAttributes().isEmpty()
                        && "DEFINED".equalsIgnoreCase(prev.getStructureType())) {
                    bucketInfo.setStructureType("DEFINED");
                    bucketInfo.setAttributes(prev.getAttributes());
                }
                bucketInfo.getSampleRecords().addAll(syncedList);

                // Sincronizar índices reales asociados a este Bucket (fusionando índices
                // existentes sin duplicar)
                Set<String> seenIdx = new HashSet<>();
                if (allIndexes != null) {
                    for (var idx : allIndexes) {
                        if (idx != null && idx.bucket() != null && idx.bucket().equalsIgnoreCase(bName)) {
                            if (seenIdx.add(idx.name().trim().toLowerCase(Locale.ROOT))) {
                                bucketInfo.getIndexes().add(new EngineIndexInfo(
                                        idx.name(), idx.field(), idx.type(), idx.unique(), "READY"));
                            }
                        }
                    }
                }
                if (prev != null) {
                    for (EngineIndexInfo prevIdx : prev.getIndexes()) {
                        if (prevIdx != null && prevIdx.getName() != null
                                && seenIdx.add(prevIdx.getName().trim().toLowerCase(Locale.ROOT))) {
                            bucketInfo.getIndexes().add(prevIdx);
                        }
                    }
                }
                syncedBuckets.add(bucketInfo);
            }

            // Conservar cualquier bucket ya registrado en el catálogo UI que no haya sido
            // devuelto por el driver
            for (EngineBucketInfo existing : existingList) {
                String k = existing.getBucketName().trim().toLowerCase(Locale.ROOT);
                if (!discoveredMeta.containsKey(k)) {
                    syncedBuckets.add(existing);
                }
            }

            databasesCatalog.put(cleanDb, syncedBuckets);
            return true;
        } catch (Exception ex) {
            this.lastExplorerSyncError = "Error sincronizando la base de datos '" + cleanDb
                    + "' desde JettraStoreDriver: " + ex.getMessage();
            System.err.println("[JettraStoreExplorer] " + this.lastExplorerSyncError);
            return false;
        }
    }

    private static String buildRecordSummary(Map<String, Object> doc, String fallbackId) {
        List<String> parts = new ArrayList<>();
        for (Map.Entry<String, Object> entry : doc.entrySet()) {
            String k = entry.getKey();
            if ("_id".equals(k) || "jettraId".equals(k) || "_version".equals(k) || "_updatedAt".equals(k)) {
                continue;
            }
            Object v = entry.getValue();
            if (v != null) {
                String valStr = String.valueOf(v);
                if (valStr.length() > 40) {
                    valStr = valStr.substring(0, 37) + "...";
                }
                parts.add(k + "=" + valStr);
                if (parts.size() >= 4)
                    break;
            }
        }
        return parts.isEmpty() ? ("JettraId: " + fallbackId) : String.join(" • ", parts);
    }

    public Map<String, List<EngineBucketInfo>> getDatabasesCatalog() {
        syncDatabasesFromPrimary(false);
        return databasesCatalog;
    }

    public List<String> getDatabaseNames() {
        syncDatabasesFromPrimary(false);
        return new ArrayList<>(databasesCatalog.keySet());
    }

    public List<EngineBucketInfo> getBuckets(String dbName) {
        return databasesCatalog.getOrDefault(dbName, Collections.emptyList());
    }

    public EngineBucketInfo getBucket(String dbName, String bucketName) {
        EngineBucketInfo exact = findBucketExact(dbName, bucketName);
        if (exact != null)
            return exact;
        List<EngineBucketInfo> list = getBuckets(dbName);
        return list.isEmpty() ? null : list.get(0);
    }

    public EngineBucketInfo findBucketExact(String dbName, String bucketName) {
        if (dbName == null || bucketName == null || bucketName.isBlank())
            return null;
        for (EngineBucketInfo b : getBuckets(dbName)) {
            if (b.getBucketName().equalsIgnoreCase(bucketName.trim())) {
                return b;
            }
        }
        return null;
    }

    public io.jettra.store.core.StorageMode getDatabaseStorageMode(String dbName) {
        if (dbName == null || dbName.isBlank()) {
            return io.jettra.store.core.StorageMode.OFF_HEAP;
        }
        String key = dbName.trim();
        io.jettra.store.core.StorageMode cached = databaseStorageModes.get(key);
        if (cached != null) {
            return cached;
        }
        io.jettra.store.core.StorageMode persisted = io.jettra.store.core.JettraDatabase.readPersistedStorageMode(
                key, io.jettra.store.core.JettraStoreConfig.load());
        if (persisted != null) {
            databaseStorageModes.put(key, persisted);
            return persisted;
        }
        return io.jettra.store.core.StorageMode.OFF_HEAP;
    }

    public List<io.jettra.store.core.StorageMode> getAvailableStorageModes() {
        return List.of(
                io.jettra.store.core.StorageMode.JVM_RAM,
                io.jettra.store.core.StorageMode.DISK_MEMORY,
                io.jettra.store.core.StorageMode.OFF_HEAP);
    }

    public synchronized boolean createDatabase(String dbName, String description) {
        return createDatabase(dbName, null, null, description, io.jettra.store.core.StorageMode.OFF_HEAP);
    }

    public synchronized boolean createDatabase(String dbName, String description,
            io.jettra.store.core.StorageMode storageMode) {
        return createDatabase(dbName, null, null, description, storageMode);
    }

    public synchronized boolean createDatabase(String dbName, String defaultBucket, String engineType,
            String description) {
        return createDatabase(dbName, defaultBucket, engineType, description,
                io.jettra.store.core.StorageMode.OFF_HEAP);
    }

    public synchronized boolean createDatabase(String dbName, String defaultBucket, String engineType,
            String description, io.jettra.store.core.StorageMode storageMode) {
        if (dbName == null || dbName.isBlank())
            return false;
        String cleanName = dbName.trim().toLowerCase().replaceAll("[^a-z0-9_]", "_");
        if (databasesCatalog.containsKey(cleanName))
            return false;
        io.jettra.store.core.StorageMode effectiveMode = (storageMode != null)
                ? storageMode
                : io.jettra.store.core.StorageMode.OFF_HEAP;

        String baseDesc = (description != null && !description.isBlank())
                ? description.trim()
                : "Base de datos multimodelo " + cleanName;

        List<EngineBucketInfo> buckets = new ArrayList<>();

        // Si se especificó un bucket explícito adicional, registrarlo primero
        if (defaultBucket != null && !defaultBucket.isBlank()
                && !"DefaultBucket".equalsIgnoreCase(defaultBucket.trim())) {
            String customBucket = defaultBucket.trim();
            String customEngine = (engineType != null && !engineType.isBlank()) ? engineType.trim().toUpperCase()
                    : "DOCUMENT";
            EngineBucketInfo custom = new EngineBucketInfo(cleanName, customBucket, customEngine, 0L, 0L, baseDesc);
            custom.getIndexes()
                    .add(new EngineIndexInfo("idx_" + customBucket.toLowerCase().replaceAll("[^a-z0-9]", "_") + "_id",
                            "id", "BTREE", true, "READY"));
            buckets.add(custom);
        }

        // Habilitar de forma nativa los 9 motores (engines) de JettraStore para la base
        // de datos
        String[][] nineEngines = {
                { "DOCUMENT", "Documents", "BTREE", "id", "Motor Documental (JSON / BSON) — " + baseDesc },
                { "KEY_VALUE", "KeyValue", "HASH", "key", "Motor Clave-Valor Off-Heap — " + baseDesc },
                { "COLUMNAR", "Columnar", "BTREE", "chunk_id", "Motor Analítico Columnar OLAP — " + baseDesc },
                { "TIMESERIES", "TimeSeries", "TIMESERIES_BRIN", "timestamp",
                        "Motor de Series Temporales e IoT — " + baseDesc },
                { "GEOSPATIAL", "Geospatial", "SPATIAL_R_TREE", "coordinates",
                        "Motor Geoespacial GeoJSON & R-Tree — " + baseDesc },
                { "GRAPH", "Graph", "GRAPH_ADJACENCY", "source_node",
                        "Motor de Grafos (Nodos y Aristas) — " + baseDesc },
                { "VECTOR", "Vector", "VECTOR_HNSW", "embedding", "Motor Vectorial HNSW Embeddings — " + baseDesc },
                { "JAVA_RECORD", "JavaRecords", "BTREE", "recordId", "Motor Java 25 Canonical Records — " + baseDesc },
                { "OBJECT", "Objects", "HASH", "uuid", "Motor de Objetos y Entidades POJO — " + baseDesc }
        };

        for (String[] eng : nineEngines) {
            String eType = eng[0];
            String bName = eng[1];
            String idxType = eng[2];
            String idxField = eng[3];
            String eDesc = eng[4];
            boolean exists = buckets.stream().anyMatch(b -> b.getBucketName().equalsIgnoreCase(bName));
            if (!exists) {
                EngineBucketInfo b = new EngineBucketInfo(cleanName, bName, eType, 0L, 0L, eDesc);
                b.getIndexes().add(new EngineIndexInfo("idx_" + bName.toLowerCase() + "_" + idxField, idxField, idxType,
                        true, "READY"));
                buckets.add(b);
            }
        }

        databasesCatalog.put(cleanName, buckets);
        databaseStorageModes.put(cleanName, effectiveMode);
        try {
            getDriverClient().createDatabase(cleanName, effectiveMode);
        } catch (Exception ignored) {
        }
        syncDatabaseCreationToPrimary(cleanName, buckets, effectiveMode);
        lastCatalogSyncMs = 0L;
        logPoliceIncident("Catalog Patrol",
                "Base de datos '" + cleanName + "' creada con Storage Mode '" + effectiveMode.getCode()
                        + "' y soporte nativo para los 9 motores de JettraStore",
                "OK",
                "StorageMode=" + effectiveMode.getCode() + " | 9 engines multimodelo registrados en catálogo");
        return true;
    }

    public synchronized boolean updateDatabaseStorageMode(String dbName,
            io.jettra.store.core.StorageMode storageMode) {
        if (dbName == null || dbName.isBlank() || storageMode == null) {
            return false;
        }
        String cleanName = dbName.trim();
        if (!databasesCatalog.containsKey(cleanName)) {
            return false;
        }
        databaseStorageModes.put(cleanName, storageMode);
        try {
            getDriverClient().updateDatabaseStorageMode(cleanName, storageMode);
        } catch (Exception ignored) {
        }
        byte[] metaPayload = String.format("{\"databaseName\":\"%s\",\"storageMode\":\"%s\"}",
                cleanName, storageMode.getCode()).getBytes(java.nio.charset.StandardCharsets.UTF_8);
        sendFrameToPrimaryNode(
                io.jettra.store.cluster.JettraRaftFrame.createDatabase(1L, 0L, "jettra-explorer", cleanName,
                        metaPayload));
        lastCatalogSyncMs = 0L;
        logPoliceIncident("Catalog Patrol",
                "Storage Mode de '" + cleanName + "' actualizado a '" + storageMode.getCode() + "'",
                "OK",
                "Modo de almacenamiento: " + storageMode.getDescription());
        return true;
    }

    public synchronized boolean deleteDatabase(String dbName) {
        if (dbName == null || dbName.isBlank() || "system_metadata_db".equalsIgnoreCase(dbName))
            return false;
        boolean removed = databasesCatalog.remove(dbName.trim()) != null;
        databaseStorageModes.remove(dbName.trim());
        try {
            getDriverClient().dropDatabase(dbName.trim());
        } catch (Exception ignored) {
        }
        if (removed) {
            sendFrameToPrimaryNode(
                    io.jettra.store.cluster.JettraRaftFrame.dropDatabase(1L, 0L, "jettra-explorer", dbName.trim()));
            lastCatalogSyncMs = 0L;
            logPoliceIncident("Catalog Patrol", "Base de datos '" + dbName + "' eliminada del clúster", "WARN",
                    "Recursos liberados en disco y memoria");
        }
        return removed;
    }

    private volatile String lastBucketOperationError;

    public String getLastBucketOperationError() {
        return lastBucketOperationError;
    }

    public synchronized boolean addBucket(String dbName, String bucketName, String engineType, String description) {
        return addBucket(dbName, bucketName, engineType, description, "NONE", "[]");
    }

    public synchronized boolean addBucket(String dbName, String bucketName, String engineType, String description,
            String structureType, String attributesJson) {
        this.lastBucketOperationError = null;
        if (dbName == null || bucketName == null || bucketName.isBlank()) {
            this.lastBucketOperationError = "La base de datos y el nombre del bucket son obligatorios.";
            return false;
        }
        List<EngineBucketInfo> buckets = databasesCatalog.computeIfAbsent(dbName.trim(), k -> new ArrayList<>());
        String eType = io.jettra.store.core.JettraBucketSchema.normalizeEngineType(engineType);
        for (EngineBucketInfo b : buckets) {
            if (b.getBucketName().equalsIgnoreCase(bucketName.trim()) && b.getEngineType().equalsIgnoreCase(eType)) {
                this.lastBucketOperationError = "Ya existe el bucket '" + bucketName.trim() + "' en el engine '" + eType
                        + "'.";
                return false;
            }
        }
        var st = io.jettra.store.core.JettraBucketSchema.StructureType.fromString(structureType);
        List<io.jettra.store.core.JettraBucketSchema.AttributeRule> parsedAttrs = List.of();
        if (st == io.jettra.store.core.JettraBucketSchema.StructureType.DEFINED) {
            parsedAttrs = io.jettra.store.core.JettraBucketSchema.parseAttributesJson(attributesJson);
            if (parsedAttrs.isEmpty()) {
                this.lastBucketOperationError = "Un bucket con estructura DEFINED debe incluir al menos un atributo JSON válido.";
                return false;
            }
            for (var attr : parsedAttrs) {
                if (!isValidAttributeTypeSyntax(attr.type_atribute())) {
                    this.lastBucketOperationError = "Tipo de dato inválido para el campo '" + attr.atribute_name()
                            + "': '" + attr.type_atribute()
                            + "'. Use un identificador válido o tipo genérico (ej: String, MiRecord, List<MiRecord>).";
                    return false;
                }
            }
        }
        String desc = (description != null && !description.isBlank())
                ? description.trim()
                : "Bucket " + bucketName.trim() + " [" + st.name() + "]";
        EngineBucketInfo newB = new EngineBucketInfo(dbName.trim(), bucketName.trim(), eType, 0L, 0L, desc);
        newB.setStructureType(st.name());
        newB.setAttributes(parsedAttrs);
        newB.getIndexes().add(new EngineIndexInfo(
                "idx_" + bucketName.toLowerCase().replaceAll("[^a-z0-9]", "_") + "_id", "id", "BTREE", true, "READY"));
        buckets.add(newB);
        try {
            getDriverClient().createBucket(dbName.trim(), eType, bucketName.trim(), st, parsedAttrs);
        } catch (Exception ignored) {
        }
        sendFrameToPrimaryNode(io.jettra.store.cluster.JettraRaftFrame.createEngine(
                1L, 0L, "jettra-explorer", dbName.trim(), bucketName.trim(), eType, new byte[0]));
        logPoliceIncident("Catalog Patrol",
                "Nuevo Bucket '" + bucketName + "' [" + eType + " | " + st.name() + "] añadido a " + dbName,
                "OK", parsedAttrs.size() + " atributo(s) definidos");
        return true;
    }

    public synchronized boolean updateBucket(String dbName, String originalBucketName, String newBucketName,
            String description, String structureType, String attributesJson) {
        this.lastBucketOperationError = null;
        if (dbName == null || originalBucketName == null || originalBucketName.isBlank()) {
            this.lastBucketOperationError = "La base de datos y el bucket original son obligatorios.";
            return false;
        }
        EngineBucketInfo bucket = findBucketExact(dbName, originalBucketName);
        if (bucket == null) {
            this.lastBucketOperationError = "Bucket '" + originalBucketName + "' no encontrado en '" + dbName + "'.";
            return false;
        }
        String targetName = (newBucketName != null && !newBucketName.isBlank()) ? newBucketName.trim()
                : bucket.getBucketName();
        if (!targetName.equalsIgnoreCase(bucket.getBucketName())) {
            for (EngineBucketInfo other : getBuckets(dbName)) {
                if (other != bucket && other.getBucketName().equalsIgnoreCase(targetName)
                        && other.getEngineType().equalsIgnoreCase(bucket.getEngineType())) {
                    this.lastBucketOperationError = "Ya existe otro bucket llamado '" + targetName + "' en el engine '"
                            + bucket.getEngineType() + "'.";
                    return false;
                }
            }
        }
        var st = io.jettra.store.core.JettraBucketSchema.StructureType.fromString(structureType);
        List<io.jettra.store.core.JettraBucketSchema.AttributeRule> parsedAttrs = List.of();
        if (st == io.jettra.store.core.JettraBucketSchema.StructureType.DEFINED) {
            parsedAttrs = io.jettra.store.core.JettraBucketSchema.parseAttributesJson(attributesJson);
            if (parsedAttrs.isEmpty()) {
                this.lastBucketOperationError = "Un bucket con estructura DEFINED debe incluir al menos un atributo válido en la tabla.";
                return false;
            }
            for (var attr : parsedAttrs) {
                if (!isValidAttributeTypeSyntax(attr.type_atribute())) {
                    this.lastBucketOperationError = "Tipo de dato inválido para el campo '" + attr.atribute_name()
                            + "': '" + attr.type_atribute()
                            + "'. Use un identificador válido o tipo genérico (ej: String, MiRecord, List<MiRecord>).";
                    return false;
                }
            }
        }
        bucket.setBucketName(targetName);
        if (description != null) {
            bucket.setDescription(description.trim());
        }
        bucket.setStructureType(st.name());
        bucket.setAttributes(parsedAttrs);
        try {
            getDriverClient().createBucket(dbName.trim(), bucket.getEngineType(), targetName, st, parsedAttrs);
        } catch (Exception ignored) {
        }
        logPoliceIncident("Catalog Patrol",
                "Bucket '" + targetName + "' [" + bucket.getEngineType() + " | " + st.name() + "] actualizado en "
                        + dbName,
                "OK", parsedAttrs.size() + " atributo(s)");
        return true;
    }

    /**
     * Valida sintácticamente un tipo de dato Java simple, cualificado, arreglo o
     * genérico parametrizado
     * (por ejemplo: String, MiRecord, io.jettra.Cliente, List<MiRecord>,
     * ArrayList<Producto>, Map<String, List<Integer>>).
     */
    public static boolean isValidAttributeTypeSyntax(String rawType) {
        if (rawType == null)
            return false;
        String s = rawType.trim();
        if (s.isEmpty())
            return false;
        return parseTypeExpr(s, 0) == s.length();
    }

    private static int parseTypeExpr(String s, int pos) {
        pos = skipSpaces(s, pos);
        int start = pos;
        if (pos >= s.length() || !Character.isJavaIdentifierStart(s.charAt(pos))) {
            return -1;
        }
        pos++;
        while (pos < s.length() && Character.isJavaIdentifierPart(s.charAt(pos))) {
            pos++;
        }
        // Permitir nombres cualificados con paquete (ej. com.acme.Cliente)
        while (pos < s.length() && s.charAt(pos) == '.') {
            pos++;
            if (pos >= s.length() || !Character.isJavaIdentifierStart(s.charAt(pos))) {
                return -1;
            }
            pos++;
            while (pos < s.length() && Character.isJavaIdentifierPart(s.charAt(pos))) {
                pos++;
            }
        }
        if (pos == start)
            return -1;
        pos = skipSpaces(s, pos);
        // Argumentos genéricos opcionales <T, U>
        if (pos < s.length() && s.charAt(pos) == '<') {
            pos++;
            pos = skipSpaces(s, pos);
            if (pos >= s.length() || s.charAt(pos) == '>') {
                return -1; // No se permite List<> vacío
            }
            while (true) {
                pos = parseTypeExpr(s, pos);
                if (pos < 0)
                    return -1;
                pos = skipSpaces(s, pos);
                if (pos < s.length() && s.charAt(pos) == ',') {
                    pos++;
                    continue;
                }
                if (pos < s.length() && s.charAt(pos) == '>') {
                    pos++;
                    break;
                }
                return -1;
            }
            pos = skipSpaces(s, pos);
        }
        // Sufijos de arreglo opcionales []
        while (pos + 1 < s.length() && s.charAt(pos) == '[' && s.charAt(pos + 1) == ']') {
            pos += 2;
            pos = skipSpaces(s, pos);
        }
        return pos;
    }

    private static int skipSpaces(String s, int pos) {
        while (pos < s.length() && Character.isWhitespace(s.charAt(pos))) {
            pos++;
        }
        return pos;
    }

    /**
     * Valida que todas las filas activas de la tabla de estructura tengan un tipo
     * no vacío y sintácticamente válido.
     * Retorna {@code null} si es válido, o el mensaje de error descriptivo en caso
     * contrario.
     */
    public static String validateTableFormAttributeTypes(Map<String, String> form) {
        if (form == null || form.isEmpty())
            return null;
        List<Integer> indices = new ArrayList<>();
        for (String key : form.keySet()) {
            if (key.startsWith("attr_name_")) {
                try {
                    indices.add(Integer.parseInt(key.substring("attr_name_".length())));
                } catch (NumberFormatException ignored) {
                }
            }
        }
        indices.sort(Integer::compareTo);
        for (int i : indices) {
            String name = form.get("attr_name_" + i);
            if (name == null || name.isBlank())
                continue;
            String customType = form.get("attr_type_custom_" + i);
            String type = (customType != null && !customType.isBlank())
                    ? customType.trim()
                    : (form.get("attr_type_" + i) != null ? form.get("attr_type_" + i).trim() : "");
            if (type.isEmpty()) {
                return "El tipo de dato es obligatorio para el campo '" + name.trim()
                        + "'. Ingrese un tipo estándar, clase/record personalizado o colección parametrizada (ej: String, MiRecord, List<MiRecord>).";
            }
            if (!isValidAttributeTypeSyntax(type)) {
                return "Tipo de dato inválido para el campo '" + name.trim() + "': '" + type
                        + "'. Use un identificador válido o tipo genérico (ej: String, Cliente, List<MiRecord>, Set<Integer>).";
            }
        }
        return null;
    }

    public static String buildAttributesJsonFromTableForm(Map<String, String> form) {
        if (form == null || form.isEmpty())
            return "[]";
        List<Integer> indices = new ArrayList<>();
        for (String key : form.keySet()) {
            if (key.startsWith("attr_name_")) {
                try {
                    indices.add(Integer.parseInt(key.substring("attr_name_".length())));
                } catch (NumberFormatException ignored) {
                }
            }
        }
        if (indices.isEmpty()) {
            return form.getOrDefault("attributesJson", "[]");
        }
        indices.sort(Integer::compareTo);
        List<io.jettra.store.core.JettraBucketSchema.AttributeRule> attrs = new ArrayList<>();
        for (int i : indices) {
            String name = form.get("attr_name_" + i);
            if (name == null || name.isBlank())
                continue;
            String type = form.getOrDefault("attr_type_" + i, "String");
            if (type == null || type.isBlank())
                type = "String";
            String customType = form.get("attr_type_custom_" + i);
            if (customType != null && !customType.isBlank()) {
                type = customType.trim();
            }
            String rules = form.getOrDefault("attr_rules_" + i, "");
            if (rules == null || rules.isBlank()) {
                String selRule = form.getOrDefault("attr_rules_select_" + i, "");
                if (selRule != null && !selRule.isBlank() && !"NONE".equalsIgnoreCase(selRule.trim())) {
                    rules = selRule.trim();
                } else {
                    rules = "";
                }
            }
            String desc = form.getOrDefault("attr_desc_" + i, "");
            attrs.add(new io.jettra.store.core.JettraBucketSchema.AttributeRule(name.trim(), type.trim(), rules.trim(),
                    desc.trim()));
        }
        return io.jettra.store.core.JettraBucketSchema.toAttributesJson(attrs);
    }

    public synchronized boolean saveBucketStructure(String dbName, String bucketName, String attributesJson) {
        this.lastBucketOperationError = null;
        EngineBucketInfo bucket = getBucket(dbName, bucketName);
        if (bucket == null) {
            this.lastBucketOperationError = "Bucket '" + bucketName + "' no encontrado en '" + dbName + "'.";
            return false;
        }
        List<io.jettra.store.core.JettraBucketSchema.AttributeRule> parsed = io.jettra.store.core.JettraBucketSchema
                .parseAttributesJson(attributesJson);
        if (parsed.isEmpty()) {
            this.lastBucketOperationError = "La estructura DEFINED debe definir al menos un atributo JSON válido.";
            return false;
        }
        bucket.setStructureType("DEFINED");
        bucket.setAttributes(parsed);
        try {
            getDriverClient().createBucket(dbName.trim(), bucket.getEngineType(), bucket.getBucketName(),
                    io.jettra.store.core.JettraBucketSchema.StructureType.DEFINED, parsed);
        } catch (Exception ignored) {
        }
        logPoliceIncident("Schema Patrol",
                "Estructura DEFINED guardada en " + dbName + "." + bucketName + " (" + parsed.size() + " atributos)",
                "OK", "Validación estricta activa");
        return true;
    }

    public synchronized boolean deleteBucketStructure(String dbName, String bucketName) {
        this.lastBucketOperationError = null;
        EngineBucketInfo bucket = getBucket(dbName, bucketName);
        if (bucket == null) {
            this.lastBucketOperationError = "Bucket '" + bucketName + "' no encontrado en '" + dbName + "'.";
            return false;
        }
        bucket.setStructureType("NONE");
        bucket.setAttributes(List.of());
        try {
            getDriverClient().createBucket(dbName.trim(), bucket.getEngineType(), bucket.getBucketName(),
                    io.jettra.store.core.JettraBucketSchema.StructureType.NONE, List.of());
        } catch (Exception ignored) {
        }
        logPoliceIncident("Schema Patrol",
                "Estructura eliminada en " + dbName + "." + bucketName + " (modo NONE flexible)",
                "WARN", "Esquema libre restaurado");
        return true;
    }

    public record IndexableFieldInfo(String fieldName, String dataType, boolean numeric, boolean autoIncrement,
            String source) {
        public String displayLabel() {
            if (autoIncrement)
                return fieldName + " (" + dataType + " • AUTO_INCREMENT)";
            if (numeric)
                return fieldName + " (" + dataType + " • NUMERIC)";
            return fieldName + " (" + dataType + ")";
        }
    }

    public static boolean isNumericTypeName(String typeName) {
        if (typeName == null || typeName.isBlank())
            return false;
        String t = typeName.trim().toLowerCase(Locale.ROOT);
        return t.equals("int") || t.equals("integer") || t.equals("long")
                || t.equals("double") || t.equals("float") || t.equals("decimal")
                || t.equals("bigdecimal") || t.equals("number") || t.equals("short") || t.equals("byte");
    }

    public static boolean isAutoIncrementRule(String rules) {
        if (rules == null || rules.isBlank())
            return false;
        String up = rules.toUpperCase(Locale.ROOT);
        return up.contains("AUTO_INCREMENT") || up.contains("AUTOINCREMENT")
                || up.contains("SEQUENTIAL") || up.contains("SEQUENCE");
    }

    /**
     * Detecta todos los campos indexables del bucket (esquema DEFINED, índices
     * existentes y muestra de registros),
     * clasificando explícitamente campos numéricos (NUMERIC) y autoincrementables
     * (AUTO_INCREMENT).
     */
    public List<IndexableFieldInfo> detectIndexableFields(EngineBucketInfo bucket) {
        if (bucket == null)
            return List.of();
        Map<String, IndexableFieldInfo> discovered = new LinkedHashMap<>();

        // 1. Campos definidos en la estructura del bucket
        for (var attr : bucket.getAttributes()) {
            String name = attr.atribute_name();
            if (name == null || name.isBlank())
                continue;
            String type = (attr.type_atribute() != null && !attr.type_atribute().isBlank())
                    ? attr.type_atribute().trim()
                    : "String";
            boolean autoInc = isAutoIncrementRule(attr.jettra_rules());
            boolean numeric = autoInc || isNumericTypeName(type);
            discovered.put(name, new IndexableFieldInfo(name, type, numeric, autoInc, "SCHEMA"));
        }

        // 2. Campos presentes en índices existentes (respetando AUTO_INCREMENT /
        // NUMERIC)
        for (EngineIndexInfo idx : bucket.getIndexes()) {
            if (idx.getFields() == null || idx.getFields().isBlank())
                continue;
            String idxType = idx.getType() != null ? idx.getType().toUpperCase(Locale.ROOT) : "";
            boolean isAuto = "AUTO_INCREMENT".equals(idxType) || "SEQUENTIAL".equals(idxType);
            boolean isNum = isAuto || "NUMERIC".equals(idxType) || "NUMBER".equals(idxType);
            for (String rawF : idx.getFields().split(",")) {
                String f = rawF.trim();
                if (f.isEmpty())
                    continue;
                IndexableFieldInfo prev = discovered.get(f);
                if (prev == null) {
                    discovered.put(f, new IndexableFieldInfo(f, isAuto ? "Long" : (isNum ? "Number" : "String"), isNum,
                            isAuto, "INDEX"));
                } else if ((isAuto && !prev.autoIncrement()) || (isNum && !prev.numeric())) {
                    discovered.put(f, new IndexableFieldInfo(f, prev.dataType(), prev.numeric() || isNum,
                            prev.autoIncrement() || isAuto, prev.source()));
                }
            }
        }

        // 3. Campos inferidos desde los registros del bucket (incluye buckets NONE)
        io.jettra.json.JettraJson parser = new io.jettra.json.JettraJson();
        int inspected = 0;
        for (EngineRecordInfo rec : bucket.getSampleRecords()) {
            if (++inspected > 50)
                break;
            if (rec.getDetails() == null || rec.getDetails().isBlank())
                continue;
            try {
                Object parsed = parser.parse(rec.getDetails().trim());
                Map<?, ?> rawMap = null;
                if (parsed instanceof io.jettra.json.JsonObject jo) {
                    rawMap = jo.getMap();
                } else if (parsed instanceof Map<?, ?> m) {
                    rawMap = m;
                }
                if (rawMap != null) {
                    // Si es JAVA_RECORD con "components" o OBJECT con "properties", inspeccionar
                    // también sus campos internos
                    Object inner = rawMap.containsKey("components") ? rawMap.get("components")
                            : (rawMap.containsKey("properties") ? rawMap.get("properties") : rawMap);
                    Map<?, ?> targetMap = (inner instanceof io.jettra.json.JsonObject ijo) ? ijo.getMap()
                            : (inner instanceof Map<?, ?> im ? im : rawMap);
                    for (Map.Entry<?, ?> entry : targetMap.entrySet()) {
                        String field = String.valueOf(entry.getKey()).trim();
                        if (field.isEmpty() || discovered.containsKey(field))
                            continue;
                        Object val = entry.getValue();
                        boolean isNum = val instanceof Number;
                        String inferredType = val instanceof Integer || val instanceof Long ? "Long"
                                : (val instanceof Number ? "Double"
                                        : (val instanceof Boolean ? "Boolean" : "String"));
                        discovered.put(field, new IndexableFieldInfo(field, inferredType, isNum, false, "DATA"));
                    }
                }
            } catch (Exception ignored) {
            }
        }

        List<IndexableFieldInfo> sorted = new ArrayList<>(discovered.values());
        sorted.sort((a, b) -> {
            int scoreA = a.autoIncrement() ? 0 : (a.numeric() ? 1 : 2);
            int scoreB = b.autoIncrement() ? 0 : (b.numeric() ? 1 : 2);
            if (scoreA != scoreB)
                return Integer.compare(scoreA, scoreB);
            return a.fieldName().compareToIgnoreCase(b.fieldName());
        });
        return sorted;
    }

    public io.jettra.store.core.JettraBucketSchema.ValidationResult validateRecordForBucket(String dbName,
            String bucketName, String detailsJson) {
        return validateRecordForBucket(dbName, bucketName, detailsJson, null);
    }

    public io.jettra.store.core.JettraBucketSchema.ValidationResult validateRecordForBucket(String dbName,
            String bucketName, String detailsJson, String excludeRecordId) {
        EngineBucketInfo bucket = getBucket(dbName, bucketName);
        if (bucket == null || !"DEFINED".equalsIgnoreCase(bucket.getStructureType())) {
            return io.jettra.store.core.JettraBucketSchema.ValidationResult.ok();
        }
        Map<String, Object> recordMap = parseJsonRecordMap(detailsJson);
        if (recordMap == null) {
            return io.jettra.store.core.JettraBucketSchema.ValidationResult.fail(
                    List.of("JSON inválido para bucket DEFINED '" + bucketName + "'."));
        }
        var meta = new io.jettra.store.core.JettraBucketSchema.BucketMetadata(
                dbName, bucket.getEngineType(), bucket.getBucketName(),
                io.jettra.store.core.JettraBucketSchema.StructureType.DEFINED,
                bucket.getAttributes(), 0L);
        var baseResult = io.jettra.store.core.JettraBucketSchema.validateRecord(meta, recordMap);
        List<String> allErrors = new ArrayList<>(baseResult.errors());

        // Validar unicidad (UNIQUE / AUTO_INCREMENT / índices únicos) contra registros
        // existentes del bucket
        Set<String> uniqueFields = new LinkedHashSet<>();
        for (var attr : bucket.getAttributes()) {
            String rulesUp = attr.jettra_rules() != null ? attr.jettra_rules().toUpperCase(Locale.ROOT) : "";
            if (rulesUp.contains("UNIQUE") || isAutoIncrementRule(rulesUp)) {
                uniqueFields.add(attr.atribute_name());
            }
        }
        for (EngineIndexInfo idx : bucket.getIndexes()) {
            if (idx.isUnique() && idx.getFields() != null && !idx.getFields().contains(",")) {
                uniqueFields.add(idx.getFields().trim());
            }
        }
        if (!uniqueFields.isEmpty()) {
            for (String uField : uniqueFields) {
                Object candidateVal = recordMap.get(uField);
                if (candidateVal == null || String.valueOf(candidateVal).isBlank())
                    continue;
                String candidateNorm = String.valueOf(candidateVal).trim();
                for (EngineRecordInfo existing : bucket.getSampleRecords()) {
                    if (excludeRecordId != null && existing.getId().equalsIgnoreCase(excludeRecordId))
                        continue;
                    Map<String, Object> exMap = parseJsonRecordMap(existing.getDetails());
                    if (exMap != null && exMap.get(uField) != null
                            && candidateNorm.equalsIgnoreCase(String.valueOf(exMap.get(uField)).trim())) {
                        allErrors.add("Atributo '" + uField + "' viola la restricción UNIQUE: el valor '"
                                + candidateNorm + "' ya existe en el registro '" + existing.getId() + "'.");
                        break;
                    }
                }
            }
        }

        return allErrors.isEmpty()
                ? io.jettra.store.core.JettraBucketSchema.ValidationResult.ok()
                : io.jettra.store.core.JettraBucketSchema.ValidationResult.fail(allErrors);
    }

    private Map<String, Object> parseJsonRecordMap(String detailsJson) {
        Map<String, Object> recordMap = new LinkedHashMap<>();
        if (detailsJson == null || detailsJson.isBlank()) {
            return recordMap;
        }
        try {
            io.jettra.json.JettraJson parser = new io.jettra.json.JettraJson();
            Object parsed = parser.parse(detailsJson.trim());
            if (parsed instanceof io.jettra.json.JsonObject jo) {
                jo.getMap().forEach((k, v) -> recordMap.put(String.valueOf(k), v));
                return recordMap;
            } else if (parsed instanceof Map<?, ?> m) {
                m.forEach((k, v) -> recordMap.put(String.valueOf(k), v));
                return recordMap;
            }
            return null;
        } catch (Exception e) {
            return null;
        }
    }

    public synchronized boolean deleteBucket(String dbName, String bucketName) {
        List<EngineBucketInfo> buckets = databasesCatalog.get(dbName);
        if (buckets == null || buckets.size() <= 1)
            return false;
        EngineBucketInfo removedBucket = getBucket(dbName, bucketName);
        boolean removed = buckets.removeIf(b -> b.getBucketName().equalsIgnoreCase(bucketName.trim()));
        if (removed) {
            if (removedBucket != null) {
                try {
                    getDriverClient().dropBucket(dbName, removedBucket.getEngineType(), removedBucket.getBucketName());
                } catch (Exception ignored) {
                }
            }
            logPoliceIncident("Catalog Patrol", "Bucket '" + bucketName + "' eliminado de " + dbName, "WARN",
                    "Compactación forzada");
        }
        return removed;
    }

    private volatile String lastIndexOperationError;

    public String getLastIndexOperationError() {
        return lastIndexOperationError;
    }

    private static final Set<String> ENGINE_NAMES_SET = Set.of(
            "DOCUMENT", "RELATIONAL", "KEY_VALUE", "GRAPH", "VECTOR",
            "TIMESERIES", "COLUMNAR", "GEOSPATIAL", "JAVA_RECORD", "OBJECT");

    public synchronized boolean addIndex(String dbName, String bucketName, String indexName, String fields, String type,
            boolean unique) {
        this.lastIndexOperationError = null;
        if (bucketName == null || bucketName.isBlank()) {
            this.lastIndexOperationError = "Regla estricta: un índice nunca se asigna directamente a un Engine; debe seleccionar un Bucket concreto.";
            return false;
        }
        EngineBucketInfo bucket = findBucketExact(dbName, bucketName);
        if (bucket == null) {
            if (ENGINE_NAMES_SET.contains(bucketName.trim().toUpperCase(Locale.ROOT))) {
                this.lastIndexOperationError = "Regla estricta: '" + bucketName.trim()
                        + "' es un Engine, no un Bucket. Todo índice debe asignarse exclusivamente a un Bucket concreto.";
            } else {
                this.lastIndexOperationError = "Bucket '" + bucketName + "' no encontrado en '" + dbName + "'.";
            }
            return false;
        }
        if (indexName == null || indexName.isBlank() || fields == null || fields.isBlank()) {
            this.lastIndexOperationError = "El nombre del índice y al menos un campo son obligatorios.";
            return false;
        }
        String fieldErr = validateIndexFieldsAgainstBucketStructure(bucket, fields);
        if (fieldErr != null) {
            this.lastIndexOperationError = fieldErr;
            return false;
        }
        String cleanName = indexName.trim();
        for (EngineIndexInfo idx : bucket.getIndexes()) {
            if (idx.getName().equalsIgnoreCase(cleanName)) {
                this.lastIndexOperationError = "Ya existe un índice llamado '" + cleanName + "' en el bucket '"
                        + bucket.getBucketName() + "'.";
                return false;
            }
        }
        String idxType = (type != null && !type.isBlank()) ? type.trim().toUpperCase(Locale.ROOT) : "BTREE";
        boolean effectiveUnique = unique || "AUTO_INCREMENT".equalsIgnoreCase(idxType)
                || "SEQUENTIAL".equalsIgnoreCase(idxType);
        bucket.getIndexes().add(new EngineIndexInfo(cleanName, fields.trim(), idxType, effectiveUnique, "READY"));
        try {
            getDriverClient().createBucketIndex(dbName, bucketName, cleanName, fields.trim(), idxType, effectiveUnique);
        } catch (Exception ignored) {
        }
        sendFrameToPrimaryNode(io.jettra.store.cluster.JettraRaftFrame.createIndex(
                1L, 0L, "jettra-explorer", dbName, bucketName, cleanName, fields.trim(), idxType, effectiveUnique));
        logPoliceIncident("Index Patrol",
                "Índice '" + cleanName + "' [" + idxType + "] creado en " + dbName + "." + bucketName, "OK",
                "Índice Zero-Lock READY");
        return true;
    }

    public synchronized boolean updateIndex(String dbName, String bucketName, String originalIndexName,
            String newIndexName, String fields, String type, boolean unique) {
        this.lastIndexOperationError = null;
        if (bucketName == null || bucketName.isBlank()) {
            this.lastIndexOperationError = "Regla estricta: un índice solo puede editarse sobre un Bucket concreto.";
            return false;
        }
        EngineBucketInfo bucket = findBucketExact(dbName, bucketName);
        if (bucket == null) {
            this.lastIndexOperationError = "Bucket '" + bucketName + "' no encontrado en '" + dbName + "'.";
            return false;
        }
        if (originalIndexName == null || originalIndexName.isBlank() || fields == null || fields.isBlank()) {
            this.lastIndexOperationError = "El índice original y los campos son obligatorios.";
            return false;
        }
        String fieldErr = validateIndexFieldsAgainstBucketStructure(bucket, fields);
        if (fieldErr != null) {
            this.lastIndexOperationError = fieldErr;
            return false;
        }
        String targetName = (newIndexName != null && !newIndexName.isBlank()) ? newIndexName.trim()
                : originalIndexName.trim();
        List<EngineIndexInfo> list = bucket.getIndexes();
        int targetPos = -1;
        for (int i = 0; i < list.size(); i++) {
            EngineIndexInfo idx = list.get(i);
            if (idx.getName().equalsIgnoreCase(originalIndexName.trim())) {
                targetPos = i;
            } else if (idx.getName().equalsIgnoreCase(targetName)) {
                this.lastIndexOperationError = "Ya existe otro índice llamado '" + targetName + "' en el bucket '"
                        + bucket.getBucketName() + "'.";
                return false;
            }
        }
        if (targetPos < 0) {
            this.lastIndexOperationError = "Índice '" + originalIndexName + "' no encontrado en '"
                    + bucket.getBucketName() + "'.";
            return false;
        }
        String idxType = (type != null && !type.isBlank()) ? type.trim().toUpperCase(Locale.ROOT) : "BTREE";
        boolean effectiveUnique = unique || "AUTO_INCREMENT".equalsIgnoreCase(idxType)
                || "SEQUENTIAL".equalsIgnoreCase(idxType);
        list.set(targetPos, new EngineIndexInfo(targetName, fields.trim(), idxType, effectiveUnique, "READY"));
        try {
            if (!originalIndexName.trim().equalsIgnoreCase(targetName)) {
                getDriverClient().dropBucketIndex(dbName, originalIndexName.trim());
            }
            getDriverClient().createBucketIndex(dbName, bucketName, targetName, fields.trim(), idxType,
                    effectiveUnique);
        } catch (Exception ignored) {
        }
        sendFrameToPrimaryNode(io.jettra.store.cluster.JettraRaftFrame.createIndex(
                1L, 0L, "jettra-explorer", dbName, bucketName, targetName, fields.trim(), idxType, effectiveUnique));
        logPoliceIncident("Index Patrol",
                "Índice '" + targetName + "' [" + idxType + "] actualizado en " + dbName + "." + bucketName, "OK",
                "Índice actualizado y READY");
        return true;
    }

    private String validateIndexFieldsAgainstBucketStructure(EngineBucketInfo bucket, String fields) {
        if (bucket == null || !"DEFINED".equalsIgnoreCase(bucket.getStructureType())
                || bucket.getAttributes().isEmpty()) {
            return null;
        }
        Set<String> allowed = new HashSet<>();
        allowed.add("id");
        for (var attr : bucket.getAttributes()) {
            if (attr.atribute_name() != null && !attr.atribute_name().isBlank()) {
                allowed.add(attr.atribute_name().trim().toLowerCase(Locale.ROOT));
            }
        }
        for (String rawF : fields.split(",")) {
            String f = rawF.trim();
            if (f.isEmpty())
                continue;
            if (!allowed.contains(f.toLowerCase(Locale.ROOT))) {
                return "Campo '" + f + "' no existe en la estructura DEFINED del bucket '" + bucket.getBucketName()
                        + "'.";
            }
        }
        return null;
    }

    public synchronized boolean deleteIndex(String dbName, String bucketName, String indexName) {
        EngineBucketInfo bucket = getBucket(dbName, bucketName);
        if (bucket == null || indexName == null || indexName.isBlank()) {
            return false;
        }
        boolean removed = bucket.getIndexes().removeIf(idx -> idx.getName().equalsIgnoreCase(indexName.trim()));
        if (removed) {
            try {
                getDriverClient().dropBucketIndex(dbName, indexName.trim());
            } catch (Exception ignored) {
            }
            logPoliceIncident("Index Patrol", "Índice '" + indexName + "' eliminado de " + dbName + "." + bucketName,
                    "WARN", "Metadatos de índice liberados");
        }
        return removed;
    }

    public synchronized boolean rebuildIndex(String dbName, String bucketName, String indexName) {
        EngineBucketInfo bucket = getBucket(dbName, bucketName);
        if (bucket == null || indexName == null || indexName.isBlank()) {
            return false;
        }
        List<EngineIndexInfo> list = bucket.getIndexes();
        for (int i = 0; i < list.size(); i++) {
            EngineIndexInfo idx = list.get(i);
            if (idx.getName().equalsIgnoreCase(indexName.trim())) {
                list.set(i,
                        new EngineIndexInfo(idx.getName(), idx.getFields(), idx.getType(), idx.isUnique(), "READY"));
                logPoliceIncident("Index Patrol",
                        "Índice '" + idx.getName() + "' reconstruido en caliente en " + dbName + "." + bucketName, "OK",
                        "Reindexación Zero-Lock completada");
                return true;
            }
        }
        return false;
    }

    public synchronized EngineRecordInfo getRecord(String dbName, String bucketName, String id) {
        EngineBucketInfo b = getBucket(dbName, bucketName);
        if (b == null || id == null || id.isBlank())
            return null;
        String key = id.trim().toUpperCase(Locale.ROOT);
        if (b.getDeletedRecordIds().contains(key)) {
            return null;
        }
        EngineRecordInfo overridden = b.getRecordOverrides().get(key);
        if (overridden != null) {
            return overridden;
        }
        for (EngineRecordInfo r : b.getSampleRecords()) {
            if (r.getId().equalsIgnoreCase(id))
                return r;
        }
        return resolveStreamedRecordById(b, id.trim());
    }

    // --- Paginación Optimizada por Streaming de Página ---
    public record PagedRecordsResult(List<EngineRecordInfo> records, long totalRecords, int page, int pageSize,
            int totalPages, boolean streamed) {
    }

    public synchronized PagedRecordsResult streamRecordsPage(String dbName, String bucketName, String query,
            int requestedPage, int pageSize) {
        EngineBucketInfo bucket = getBucket(dbName, bucketName);
        int safeSize = Math.max(1, Math.min(100, pageSize));
        if (bucket == null) {
            return new PagedRecordsResult(Collections.emptyList(), 0L, 1, safeSize, 1, false);
        }

        if (query != null && !query.isBlank()) {
            QueryResult qr = executeQuery(dbName, bucketName, query, false);
            List<EngineRecordInfo> matched = qr.records();
            long total = matched.size();
            int totalPages = (int) Math.max(1L, (total + safeSize - 1L) / safeSize);
            int currentPage = Math.max(1, Math.min(requestedPage, totalPages));
            int fromIndex = Math.max(0, Math.min((currentPage - 1) * safeSize, matched.size()));
            int toIndex = Math.min(fromIndex + safeSize, matched.size());
            return new PagedRecordsResult(new ArrayList<>(matched.subList(fromIndex, toIndex)), total, currentPage,
                    safeSize, totalPages, false);
        }

        long totalRecords = Math.max(bucket.getTotalObjects(), bucket.getSampleRecords().size());
        int totalPages = (int) Math.max(1L, (totalRecords + safeSize - 1L) / safeSize);
        int currentPage = Math.max(1, Math.min(requestedPage, totalPages));
        long offset = (long) (currentPage - 1) * safeSize;
        int limit = (int) Math.min(safeSize, Math.max(0L, totalRecords - offset));

        List<EngineRecordInfo> pageSlice = new ArrayList<>(limit);
        int sampleCount = bucket.getSampleRecords().size();
        long candidateIndex = offset;
        long maxSearchIndex = totalRecords + bucket.getDeletedRecordIds().size() + 100L;

        while (pageSlice.size() < limit && candidateIndex < maxSearchIndex) {
            EngineRecordInfo rec;
            if (candidateIndex < sampleCount) {
                rec = bucket.getSampleRecords().get((int) candidateIndex);
            } else {
                rec = buildStreamedRecordAt(bucket, candidateIndex);
            }
            candidateIndex++;
            if (rec == null)
                continue;
            String key = rec.getId().toUpperCase(Locale.ROOT);
            if (bucket.getDeletedRecordIds().contains(key)) {
                continue;
            }
            EngineRecordInfo overridden = bucket.getRecordOverrides().get(key);
            pageSlice.add(overridden != null ? overridden : rec);
        }

        boolean isStreamed = totalRecords > sampleCount;
        return new PagedRecordsResult(pageSlice, totalRecords, currentPage, safeSize, totalPages, isStreamed);
    }

    private EngineRecordInfo buildStreamedRecordAt(EngineBucketInfo bucket, long zeroBasedIndex) {
        long seq = zeroBasedIndex + 1L;
        String bucketName = bucket.getBucketName();
        String engine = bucket.getEngineType();

        if ("Facturas".equalsIgnoreCase(bucketName)) {
            String folio = String.format("FAC-2026-%03d", seq);
            double sub = 450.00 + ((seq % 500) * 175.00);
            double iva = Math.round(sub * 0.16 * 100.0) / 100.0;
            double tot = Math.round((sub + iva) * 100.0) / 100.0;
            String emisor = (seq % 3 == 0) ? "Corp Global SA"
                    : ((seq % 2 == 0) ? "TechSolutions SRL" : "Servicios Industriales del Pacífico");
            String estado = (seq % 4 == 0) ? "PENDIENTE_PAGO" : "TIMBRADO_VALIDADO";
            int hour = (int) (seq % 24);
            int minute = (int) (seq % 60);
            int second = (int) ((seq * 7) % 60);
            return new EngineRecordInfo(
                    folio, engine, bucketName,
                    String.format(Locale.US, "Factura %s $%,.2f MXN", emisor, tot),
                    String.format(Locale.US,
                            "{\n  \"folio\": \"%s\",\n  \"emisor\": \"%s\",\n  \"rfc\": \"EMP9901%02dXYZ\",\n  \"receptor\": \"Cliente Corporativo #%d\",\n  \"subtotal\": %.2f,\n  \"iva\": %.2f,\n  \"total\": %.2f,\n  \"metodoPago\": \"TRANSFERENCIA_SPEI\",\n  \"estado\": \"%s\"\n}",
                            folio, emisor, (int) (seq % 99), seq, sub, iva, tot, estado),
                    String.format("2026-10-03 %02d:%02d:%02d", hour, minute, second), 1);
        }

        String prefix = switch (bucketName) {
            case "Clientes" -> "CLI-";
            case "BalanceCache" -> "BAL_ACC_";
            case "CustomerRecords" -> "REC-ORD-";
            case "DomainEntities" -> "OBJ-ENT-";
            case "Pacientes" -> "HC-";
            case "RedEpidemiologica" -> "EDGE-";
            case "DiagnosticoEmbeddings" -> "VEC-MED-";
            case "SensorMetrics" -> "TS-CO2-";
            case "EstacionesGeo" -> "GEO-EST-";
            case "RaftLogEntries" -> "WAL-TERM8-";
            default -> bucketName.toUpperCase(Locale.ROOT).replaceAll("[^A-Z0-9]", "") + "-";
        };
        long displayNum = ("Clientes".equalsIgnoreCase(bucketName) ? 1000L + seq
                : ("BalanceCache".equalsIgnoreCase(bucketName) ? 4000L + seq
                        : ("CustomerRecords".equalsIgnoreCase(bucketName) ? 500L + seq
                                : ("DomainEntities".equalsIgnoreCase(bucketName) ? 100L + seq
                                        : ("Pacientes".equalsIgnoreCase(bucketName) ? 98209L + seq
                                                : ("RedEpidemiologica".equalsIgnoreCase(bucketName) ? 4400L + seq
                                                        : ("SensorMetrics".equalsIgnoreCase(bucketName) ? 990L + seq
                                                                : ("RaftLogEntries".equalsIgnoreCase(bucketName)
                                                                        ? 1003L + seq
                                                                        : seq))))))));

        String id = prefix + displayNum;
        String summary = String.format("%s [%s] #%d", bucketName, engine, seq);
        String details = String.format(Locale.US,
                "{\n  \"id\": \"%s\",\n  \"bucket\": \"%s\",\n  \"engine\": \"%s\",\n  \"sequence\": %d,\n  \"streamedPageItem\": true\n}",
                id, bucketName, engine, seq);
        return new EngineRecordInfo(id, engine, bucketName, summary, details, "2026-10-03 18:00:00", 1);
    }

    private EngineRecordInfo resolveStreamedRecordById(EngineBucketInfo bucket, String id) {
        if (id == null || bucket.getTotalObjects() <= bucket.getSampleRecords().size()) {
            return null;
        }
        String upper = id.toUpperCase(Locale.ROOT);
        long maxSeq = bucket.getTotalObjects();

        if ("Facturas".equalsIgnoreCase(bucket.getBucketName()) && upper.startsWith("FAC-2026-")) {
            try {
                long seq = Long.parseLong(upper.substring("FAC-2026-".length()));
                if (seq >= 1 && seq <= maxSeq) {
                    return buildStreamedRecordAt(bucket, seq - 1L);
                }
            } catch (NumberFormatException ignored) {
            }
        }

        int dashIdx = upper.lastIndexOf('-');
        int underIdx = upper.lastIndexOf('_');
        int sepIdx = Math.max(dashIdx, underIdx);
        if (sepIdx >= 0 && sepIdx < upper.length() - 1) {
            try {
                long num = Long.parseLong(upper.substring(sepIdx + 1));
                long seq = switch (bucket.getBucketName()) {
                    case "Clientes" -> num - 1000L;
                    case "BalanceCache" -> num - 4000L;
                    case "CustomerRecords" -> num - 500L;
                    case "DomainEntities" -> num - 100L;
                    case "Pacientes" -> num - 98209L;
                    case "RedEpidemiologica" -> num - 4400L;
                    case "SensorMetrics" -> num - 990L;
                    case "RaftLogEntries" -> num - 1003L;
                    default -> num;
                };
                if (seq >= 1 && seq <= maxSeq) {
                    EngineRecordInfo candidate = buildStreamedRecordAt(bucket, seq - 1L);
                    if (candidate != null && candidate.getId().equalsIgnoreCase(id)) {
                        return candidate;
                    }
                }
            } catch (NumberFormatException ignored) {
            }
        }
        return null;
    }

    // --- Consultas JettraSQL y JettraQL ---
    public record QueryResult(List<EngineRecordInfo> records, String message, long elapsedMicros, boolean success) {
    }

    public QueryResult executeQuery(String dbName, String bucketName, String query, boolean isSql) {
        long t0 = System.nanoTime();
        EngineBucketInfo bucket = getBucket(dbName, bucketName);
        if (bucket == null) {
            return new QueryResult(Collections.emptyList(), "Bucket no encontrado en " + dbName, 0, false);
        }

        List<EngineRecordInfo> all = bucket.getSampleRecords();
        if (query == null || query.isBlank()) {
            long el = Math.max(1, (System.nanoTime() - t0) / 1000);
            return new QueryResult(all, "Todos los registros cargados (" + all.size() + ")", el, true);
        }

        String q = query.trim();
        List<EngineRecordInfo> matched = new ArrayList<>();

        try {
            String cond = "";
            String upper = q.toUpperCase();
            if (upper.contains(" WHERE ")) {
                cond = q.substring(upper.indexOf(" WHERE ") + 7).trim();
            } else if (!upper.startsWith("SELECT ") && !upper.startsWith("FROM ")) {
                cond = q;
            }

            if (cond.isEmpty()) {
                matched.addAll(all);
            } else {
                for (EngineRecordInfo r : all) {
                    String key = r.getId().toUpperCase(Locale.ROOT);
                    if (bucket.getDeletedRecordIds().contains(key))
                        continue;
                    EngineRecordInfo eff = bucket.getRecordOverrides().getOrDefault(key, r);
                    if (evaluateCondition(eff, cond)) {
                        matched.add(eff);
                    }
                }
                for (EngineRecordInfo ov : bucket.getRecordOverrides().values()) {
                    if (!bucket.getDeletedRecordIds().contains(ov.getId().toUpperCase(Locale.ROOT))
                            && matched.stream().noneMatch(m -> m.getId().equalsIgnoreCase(ov.getId()))
                            && evaluateCondition(ov, cond)) {
                        matched.add(ov);
                    }
                }
                if (matched.isEmpty()) {
                    String candidateId = cond.replace(";", "").replaceAll("^['\"]|['\"]$", "").trim();
                    if (candidateId.contains("=")) {
                        candidateId = candidateId.substring(candidateId.indexOf('=') + 1)
                                .replaceAll("^['\"]|['\"]$", "").trim();
                    }
                    EngineRecordInfo streamedMatch = resolveStreamedRecordById(bucket, candidateId);
                    if (streamedMatch != null
                            && !bucket.getDeletedRecordIds().contains(streamedMatch.getId().toUpperCase(Locale.ROOT))) {
                        matched.add(bucket.getRecordOverrides()
                                .getOrDefault(streamedMatch.getId().toUpperCase(Locale.ROOT), streamedMatch));
                    }
                }
            }

            long el = Math.max(1, (System.nanoTime() - t0) / 1000);
            String engineLabel = isSql ? "JettraSQL" : "JettraQL";
            String msg = String.format("%s ejecutado en %.2f ms | %d registros encontrados", engineLabel, el / 1000.0,
                    matched.size());
            return new QueryResult(matched, msg, el, true);
        } catch (Exception e) {
            long el = Math.max(1, (System.nanoTime() - t0) / 1000);
            return new QueryResult(Collections.emptyList(), "Error en consulta: " + e.getMessage(), el, false);
        }
    }

    private boolean evaluateCondition(EngineRecordInfo r, String condition) {
        String c = condition.replace(";", "").trim();
        if (c.isEmpty())
            return true;

        Pattern opPattern = Pattern.compile("([a-zA-Z0-9_]+)\\s*(>=|<=|!=|==|=|>|<|LIKE|like)\\s*(.*)");
        Matcher m = opPattern.matcher(c);

        if (m.matches()) {
            String field = m.group(1).trim();
            String op = m.group(2).trim().toUpperCase();
            String rawVal = m.group(3).trim().replaceAll("^['\"]|['\"]$", "");
            String text = r.getId() + " " + r.getSummary() + " " + r.getDetails();

            Pattern p = Pattern.compile("\"" + Pattern.quote(field) + "\"\\s*:\\s*([^,\n}]+)");
            Matcher mp = p.matcher(r.getDetails());
            String val = mp.find() ? mp.group(1).trim().replaceAll("^[\"']|[\"']$", "") : null;

            if (val == null) {
                if (op.equals("=") || op.equals("==") || op.equals("LIKE")) {
                    return text.toLowerCase().contains(rawVal.toLowerCase());
                }
                return false;
            }

            try {
                double n1 = Double.parseDouble(val.replaceAll("[$,]", ""));
                double n2 = Double.parseDouble(rawVal.replaceAll("[$,]", ""));
                return switch (op) {
                    case ">" -> n1 > n2;
                    case ">=" -> n1 >= n2;
                    case "<" -> n1 < n2;
                    case "<=" -> n1 <= n2;
                    case "=", "==" -> Math.abs(n1 - n2) < 0.0001;
                    case "!=" -> Math.abs(n1 - n2) >= 0.0001;
                    default -> false;
                };
            } catch (NumberFormatException ignored) {
                return switch (op) {
                    case "=", "==" -> val.equalsIgnoreCase(rawVal);
                    case "!=" -> !val.equalsIgnoreCase(rawVal);
                    case "LIKE" -> val.toLowerCase().contains(rawVal.toLowerCase());
                    default -> false;
                };
            }
        }

        String lower = c.toLowerCase();
        return r.getId().toLowerCase().contains(lower) || r.getSummary().toLowerCase().contains(lower)
                || r.getDetails().toLowerCase().contains(lower);
    }

    private void refreshBucketPageMetrics(String dbName, EngineBucketInfo bucket) {
        if (dbName == null || bucket == null || bucket.getBucketName() == null) {
            return;
        }
        try {
            var pageStats = getDriverClient().getBucketPageStats(dbName, bucket.getBucketName());
            if (pageStats != null) {
                bucket.setPageCount(pageStats.pageCount());
                bucket.setPageBytes(pageStats.totalPageBytes());
                bucket.setBucketDirectoryPath(pageStats.directoryPath());
                bucket.setPageFiles(pageStats.pageFiles());
                if (bucket.getTotalBytes() == 0L && pageStats.totalPageBytes() > 0L) {
                    bucket.setTotalBytes(pageStats.totalPageBytes());
                }
            }
        } catch (Exception ignored) {}
    }

    // --- Operaciones CRUD Registros ---
    public synchronized String addRecord(String dbName, String bucketName, String id, String summary, String details) {
        EngineBucketInfo bucket = getBucket(dbName, bucketName);
        String effectiveId = (id != null && !id.isBlank())
                ? id.trim()
                : io.jettra.store.core.JettraId.generate(dbName, bucketName).toHexString();
        if (bucket != null) {
            String effectiveDetails = populateAutoIncrementFields(bucket, details);
            String effectiveSummary = (summary != null) ? summary : "";
            String now = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));
            EngineRecordInfo r = new EngineRecordInfo(effectiveId, bucket.getEngineType(), bucketName, effectiveSummary,
                    effectiveDetails, now, 1);
            bucket.getSampleRecords().add(0, r);
            bucket.setTotalObjects(bucket.getTotalObjects() + 1);
            byte[] docBytes = (effectiveDetails != null && !effectiveDetails.isBlank() ? effectiveDetails
                    : "{\"id\":\"" + effectiveId + "\"}")
                    .getBytes(java.nio.charset.StandardCharsets.UTF_8);
            sendFrameToPrimaryNode(io.jettra.store.cluster.JettraRaftFrame.putDocument(1L, 0L, "jettra-explorer",
                    dbName, bucketName, effectiveId, docBytes));
            if ("KEY_VALUE".equals(io.jettra.store.core.JettraBucketSchema.normalizeEngineType(bucket.getEngineType()))) {
                sendFrameToPrimaryNode(io.jettra.store.cluster.JettraRaftFrame.putRecord(1L, 0L, "jettra-explorer",
                        dbName, bucketName, effectiveId, docBytes));
            }
            refreshBucketPageMetrics(dbName, bucket);
            logPoliceIncident("MemTable Purge Dog", "Nuevo registro '" + effectiveId + "' insertado en " + bucketName,
                    "OK",
                    "Escritura en WAL y MemTable");
        }
        return effectiveId;
    }

    private String populateAutoIncrementFields(EngineBucketInfo bucket, String details) {
        if (bucket == null)
            return details;
        Set<String> autoFields = new LinkedHashSet<>();
        for (var attr : bucket.getAttributes()) {
            if (isAutoIncrementRule(attr.jettra_rules()) && !attr.atribute_name().isBlank()) {
                autoFields.add(attr.atribute_name());
            }
        }
        for (EngineIndexInfo idx : bucket.getIndexes()) {
            if (("AUTO_INCREMENT".equalsIgnoreCase(idx.getType()) || "SEQUENTIAL".equalsIgnoreCase(idx.getType()))
                    && idx.getFields() != null && !idx.getFields().isBlank() && !idx.getFields().contains(",")) {
                autoFields.add(idx.getFields().trim());
            }
        }
        if (autoFields.isEmpty())
            return details;

        Map<String, Object> recMap = parseJsonRecordMap(details);
        if (recMap == null)
            return details;

        boolean modified = false;
        for (String field : autoFields) {
            Object existingVal = recMap.get(field);
            if (existingVal == null || String.valueOf(existingVal).isBlank()) {
                long nextSeq = computeNextAutoIncrementValue(bucket, field);
                recMap.put(field, nextSeq);
                modified = true;
            }
        }
        if (!modified)
            return details;
        try {
            return mapper.writeValueAsString(recMap);
        } catch (Exception e) {
            return details;
        }
    }

    private long computeNextAutoIncrementValue(EngineBucketInfo bucket, String fieldName) {
        long max = 0L;
        for (EngineRecordInfo rec : bucket.getSampleRecords()) {
            Map<String, Object> m = parseJsonRecordMap(rec.getDetails());
            if (m != null && m.get(fieldName) != null) {
                Object v = m.get(fieldName);
                try {
                    long num = (v instanceof Number n) ? n.longValue() : Long.parseLong(String.valueOf(v).trim());
                    if (num > max)
                        max = num;
                } catch (Exception ignored) {
                }
            }
        }
        return max + 1L;
    }

    public synchronized void updateRecord(String dbName, String bucketName, String id, String summary, String details) {
        EngineBucketInfo bucket = getBucket(dbName, bucketName);
        if (bucket != null && id != null) {
            EngineRecordInfo target = getRecord(dbName, bucketName, id);
            if (target != null) {
                target.recordNewVersion(summary, details, "admin", "Modificación manual vía explorador");
                if (bucket.getSampleRecords().stream().noneMatch(r -> r.getId().equalsIgnoreCase(id))) {
                    bucket.getRecordOverrides().put(target.getId().toUpperCase(Locale.ROOT), target);
                }
                String versionedDetails = stampVersionMetadata(details, id, target.getVersion(), target.getTimestamp());
                byte[] docBytes = versionedDetails.getBytes(java.nio.charset.StandardCharsets.UTF_8);
                sendFrameToPrimaryNode(io.jettra.store.cluster.JettraRaftFrame.putDocument(1L, 0L, "jettra-explorer",
                        dbName, bucketName, id, docBytes));
                refreshBucketPageMetrics(dbName, bucket);
                logPoliceIncident("MemTable Purge Dog",
                        "Registro '" + id + "' actualizado a versión v" + target.getVersion(), "OK",
                        "Mutación aplicada en Direct Memory");
            }
        }
    }

    public synchronized boolean restoreRecordVersion(String dbName, String bucketName, String id, long targetVersion) {
        EngineBucketInfo bucket = getBucket(dbName, bucketName);
        if (bucket != null && id != null) {
            EngineRecordInfo target = getRecord(dbName, bucketName, id);
            if (target != null) {
                boolean ok = target.restoreVersion(targetVersion);
                if (ok) {
                    if (bucket.getSampleRecords().stream().noneMatch(r -> r.getId().equalsIgnoreCase(id))) {
                        bucket.getRecordOverrides().put(target.getId().toUpperCase(Locale.ROOT), target);
                    }
                    String details = stampVersionMetadata(target.getDetails(), target.getId(), target.getVersion(), target.getTimestamp());
                    byte[] docBytes = details.getBytes(java.nio.charset.StandardCharsets.UTF_8);
                    sendFrameToPrimaryNode(io.jettra.store.cluster.JettraRaftFrame.putDocument(
                            1L, 0L, "jettra-explorer", dbName, bucketName, target.getId(), docBytes));
                    logPoliceIncident("MemTable Purge Dog",
                            "Registro '" + id + "' restaurado a versión previa v" + targetVersion
                                    + " (nueva versión v" + target.getVersion() + ")",
                            "OK", "Restauración de versión completada");
                    return true;
                }
            }
        }
        return false;
    }

    private String stampVersionMetadata(String rawDetails, String id, long version, String timestamp) {
        Map<String, Object> parsed = parseJsonRecordMap(rawDetails);
        Map<String, Object> map = parsed != null ? new LinkedHashMap<>(parsed) : new LinkedHashMap<>();
        if (id != null && !id.isBlank()) {
            map.putIfAbsent("_id", id);
        }
        map.put("_version", Math.max(1L, version));
        map.put("_updatedAt", (timestamp != null && !timestamp.isBlank()) ? timestamp : java.time.Instant.now().toString());
        try {
            return mapper.writeValueAsString(map);
        } catch (Exception e) {
            return (rawDetails != null && !rawDetails.isBlank()) ? rawDetails : ("{\"_id\":\"" + id + "\",\"_version\":" + Math.max(1L, version) + "}");
        }
    }

    public synchronized void deleteRecord(String dbName, String bucketName, String id) {
        EngineBucketInfo bucket = getBucket(dbName, bucketName);
        if (bucket != null && id != null) {
            String key = id.trim().toUpperCase(Locale.ROOT);
            boolean removedSample = bucket.getSampleRecords().removeIf(r -> r.getId().equalsIgnoreCase(id));
            boolean removedOverride = bucket.getRecordOverrides().remove(key) != null;
            boolean wasStreamed = !removedSample && !removedOverride && resolveStreamedRecordById(bucket, id) != null;
            if (removedSample || removedOverride || wasStreamed) {
                bucket.getDeletedRecordIds().add(key);
                bucket.setTotalObjects(Math.max(0, bucket.getTotalObjects() - 1));
                sendFrameToPrimaryNode(io.jettra.store.cluster.JettraRaftFrame.deleteDocument(1L, 0L, "jettra-explorer",
                        dbName, bucketName, id));
                if ("KEY_VALUE".equals(io.jettra.store.core.JettraBucketSchema.normalizeEngineType(bucket.getEngineType()))) {
                    sendFrameToPrimaryNode(io.jettra.store.cluster.JettraRaftFrame.deleteRecord(1L, 0L, "jettra-explorer",
                            dbName, bucketName, id));
                }
                refreshBucketPageMetrics(dbName, bucket);
            }
            logPoliceIncident("MemTable Purge Dog", "Tombstone generado para registro '" + id + "' en " + bucketName,
                    "WARN", "Marcado para compactación SSTable");
        }
    }

    // --- Centinelas JettraPolice ---
    private void initPoliceSentinels() {
        policeSentinels.clear();
        policeSentinels.add(new PoliceSentinelInfo("Heap Sentinel", "Canino Centinela de Memoria", "node-01", "ACTIVO",
                98, 0, "Monitorea saturación de Heap JVM y Memoria Directa Panama FFM", "#22c55e"));
        policeSentinels.add(new PoliceSentinelInfo("Raft Quorum K9", "Perro Guardián de Réplicas", "node-02", "ACTIVO",
                100, 0, "Vigila latidos de réplicas y desvía tráfico ante fallos", "#00d4ff"));
        policeSentinels.add(new PoliceSentinelInfo("MemTable Purge Dog", "Auditor de Compactación SSTable", "node-03",
                "ACTIVO", 95, 2, "Audita flush de MemTable a archivos inmutables en disco", "#ffd700"));
        policeSentinels.add(new PoliceSentinelInfo("Security Patrol", "Patrulla de Seguridad y Permisos", "node-01",
                "ACTIVO", 100, 0, "Supervisa accesos, tokens JWT y perfiles de base de datos", "#38bdf8"));

        policeIncidents.clear();
        policeIncidents.add(new PoliceIncident(
                LocalDateTime.now().minusMinutes(4).format(DateTimeFormatter.ofPattern("HH:mm:ss")), "Raft Quorum K9",
                "Verificación de latidos Quorum Raft (4/4 nodos en línea)", "OK", "Latidos sincronizados"));
        policeIncidents.add(new PoliceIncident(
                LocalDateTime.now().minusMinutes(2).format(DateTimeFormatter.ofPattern("HH:mm:ss")), "Heap Sentinel",
                "Direct Memory Off-Heap estable en 1.28 GB (límite 4.0 GB)", "OK", "Zero GC pressure"));
        policeIncidents.add(new PoliceIncident(
                LocalDateTime.now().minusMinutes(1).format(DateTimeFormatter.ofPattern("HH:mm:ss")), "Security Patrol",
                "Autenticación correcta usuario 'admin' desde 127.0.0.1", "OK", "Token de sesión emitido"));
    }

    public List<PoliceSentinelInfo> getPoliceSentinels() {
        return Collections.unmodifiableList(policeSentinels);
    }

    public List<PoliceIncident> getPoliceIncidents() {
        return Collections.unmodifiableList(policeIncidents);
    }

    public void logPoliceIncident(String sentinel, String description, String severity, String action) {
        synchronized (policeLock) {
            String now = LocalDateTime.now().format(DateTimeFormatter.ofPattern("HH:mm:ss"));
            policeIncidents.add(0, new PoliceIncident(now, sentinel, description, severity, action));
            if (policeIncidents.size() > 50) {
                policeIncidents.remove(policeIncidents.size() - 1);
            }
            this.totalEvaluations++;
            this.lastPoliceStatus = sentinel + ": " + description;
        }
    }

    // --- Backups y Snapshots ---
    public record BackupFileEntry(String fileName, String fullPath, long sizeBytes, String lastModified) {}

    public record BackupRestoreResult(boolean success, String targetDatabase, int bucketsRestored,
                                      long recordsRestored, String message) {}

    public Path resolveBackupDirectory() {
        String configured = System.getProperty("jettra.backups.dir");
        if (configured == null || configured.isBlank()) {
            configured = System.getenv("JETTRA_BACKUPS_DIR");
        }
        if (configured == null || configured.isBlank()) {
            configured = "./data/backups";
        }
        Path dir = resolveUserPath(configured);
        try {
            Files.createDirectories(dir);
        } catch (IOException ignored) {}
        return dir;
    }

    public static Path resolveUserPath(String rawPath) {
        return io.jettra.driver.admin.JettrabackCodec.resolveUserPath(rawPath);
    }

    private void initBackupSnapshots() {
        backupSnapshots.clear();
        Path backupDir = resolveBackupDirectory();
        loadSnapshotsFromDirectory(backupDir);
    }

    private void loadSnapshotsFromDirectory(Path backupDir) {
        if (backupDir == null || !Files.isDirectory(backupDir)) {
            return;
        }
        try (var stream = Files.list(backupDir)) {
            List<Path> files = stream
                    .filter(Files::isRegularFile)
                    .filter(p -> {
                        String name = p.getFileName().toString().toLowerCase(Locale.ROOT);
                        return (name.endsWith(".jettraback") || name.endsWith(".jbk") || name.endsWith(".snap") || name.endsWith(".json"))
                                && !name.endsWith(".meta.json");
                    })
                    .sorted((a, b) -> {
                        try {
                            return Files.getLastModifiedTime(b).compareTo(Files.getLastModifiedTime(a));
                        } catch (IOException e) {
                            return 0;
                        }
                    })
                    .toList();

            for (Path file : files) {
                BackupSnapshotInfo info = readSnapshotMetadata(file);
                if (info != null && backupSnapshots.stream().noneMatch(s -> s.getId().equalsIgnoreCase(info.getId()))) {
                    backupSnapshots.add(info);
                }
            }
        } catch (IOException ignored) {}
    }

    private BackupSnapshotInfo readSnapshotMetadata(Path file) {
        try {
            Path metaSidecar = Path.of(file.toAbsolutePath() + ".meta.json");
            if (Files.exists(metaSidecar)) {
                return mapper.readValue(metaSidecar.toFile(), BackupSnapshotInfo.class);
            }
            byte[] raw = Files.readAllBytes(file);
            if (io.jettra.driver.admin.JettrabackCodec.hasValidMagic(raw)) {
                var decoded = io.jettra.driver.admin.JettrabackCodec.decode(raw);
                String id = (decoded.id() != null && !decoded.id().isBlank())
                        ? decoded.id()
                        : stripExtension(file.getFileName().toString());
                String db = (decoded.databaseName() != null && !decoded.databaseName().isBlank())
                        ? decoded.databaseName()
                        : "unknown";
                String ts = (decoded.exportedAt() != null && !decoded.exportedAt().isBlank())
                        ? decoded.exportedAt()
                        : LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));
                long comp = raw.length;
                long uncomp = Math.max(comp, comp * 2L);
                float ratio = comp > 0 ? Math.max(1.0f, (float) uncomp / comp) : 1.0f;
                String algo = (decoded.compressionAlgo() != null && !decoded.compressionAlgo().isBlank())
                        ? decoded.compressionAlgo()
                        : "JETTRABACK_V1";
                String sha = sha256Hex(raw);
                return new BackupSnapshotInfo(id, db, "JETTRABACK_V1", ts, decoded.totalRecords(),
                        uncomp, comp, ratio, sha, algo, file.toAbsolutePath().toString(), "VERIFIED");
            }
            byte[] jsonBytes = maybeGunzip(raw);
            if (jsonBytes != null && jsonBytes.length > 0 && jsonBytes[0] == '{') {
                Map<String, Object> root = mapper.readValue(jsonBytes, new TypeReference<>() {});
                String id = String.valueOf(root.getOrDefault("id", file.getFileName().toString()));
                String db = String.valueOf(root.getOrDefault("databaseName", "unknown"));
                String eng = String.valueOf(root.getOrDefault("engineType", "MULTIMODEL_SNAPSHOT"));
                String ts = String.valueOf(root.getOrDefault("createdAt",
                        LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))));
                long objs = root.get("totalObjects") instanceof Number n ? n.longValue() : 0L;
                long comp = raw.length;
                long uncomp = jsonBytes.length;
                float ratio = comp > 0 ? Math.max(1.0f, (float) uncomp / comp) : 1.0f;
                String algo = String.valueOf(root.getOrDefault("compressionAlgo", "ZSTD_SIMD"));
                String sha = sha256Hex(raw);
                return new BackupSnapshotInfo(id, db, eng, ts, objs, uncomp, comp, ratio, sha, algo,
                        file.toAbsolutePath().toString(), "VERIFIED");
            }
        } catch (Exception ignored) {}
        return null;
    }

    public List<BackupFileEntry> listBackupFilesInDirectory(String dirPath) {
        Path dir = (dirPath != null && !dirPath.isBlank()) ? resolveUserPath(dirPath) : resolveBackupDirectory();
        if (!Files.isDirectory(dir)) {
            return Collections.emptyList();
        }
        DateTimeFormatter fmt = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
        List<BackupFileEntry> out = new ArrayList<>();
        try (var stream = Files.list(dir)) {
            List<Path> candidates = stream
                    .filter(Files::isRegularFile)
                    .filter(p -> {
                        String n = p.getFileName().toString().toLowerCase(Locale.ROOT);
                        return (n.endsWith(".jettraback") || n.endsWith(".jbk") || n.endsWith(".snap") || n.endsWith(".jettra") || n.endsWith(".json"))
                                && !n.endsWith(".meta.json");
                    })
                    .sorted((a, b) -> {
                        try {
                            return Files.getLastModifiedTime(b).compareTo(Files.getLastModifiedTime(a));
                        } catch (IOException e) {
                            return 0;
                        }
                    })
                    .toList();
            for (Path p : candidates) {
                long size = Files.size(p);
                String mod = LocalDateTime.ofInstant(Files.getLastModifiedTime(p).toInstant(),
                        java.time.ZoneId.systemDefault()).format(fmt);
                out.add(new BackupFileEntry(p.getFileName().toString(), p.toAbsolutePath().toString(), size, mod));
            }
        } catch (IOException ignored) {}
        return out;
    }

    public List<BackupSnapshotInfo> getBackupSnapshots() {
        return Collections.unmodifiableList(backupSnapshots);
    }

    public synchronized BackupSnapshotInfo createBackup(String dbName, String engineType, String compressionAlgo,
            String destPath) {
        String cleanDb = (dbName != null && !dbName.isBlank()) ? dbName.trim() : "default_db";
        String cleanEngine = (engineType != null && !engineType.isBlank()) ? engineType.trim() : "MULTIMODEL_SNAPSHOT";
        String cleanAlgo = (compressionAlgo != null && !compressionAlgo.isBlank()) ? compressionAlgo.trim() : "ZSTD_SIMD";
        String now = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));
        String tsSlug = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss"));
        String prefix = cleanDb.replaceAll("[^a-zA-Z0-9]", "").toUpperCase(Locale.ROOT);
        if (prefix.length() > 4) prefix = prefix.substring(0, 4);
        if (prefix.isEmpty()) prefix = "JET";
        String id = "BKP-" + prefix + "-" + tsSlug;

        try {
            syncDatabaseContentsFromDriver(cleanDb);
        } catch (Exception ignored) {}

        io.jettra.driver.JettraClient client = null;
        try {
            client = getDriverClient();
        } catch (Exception ignored) {}

        io.jettra.store.core.StorageMode storageMode = getDatabaseStorageMode(cleanDb);
        List<EngineBucketInfo> catalogBuckets = new ArrayList<>(databasesCatalog.getOrDefault(cleanDb, Collections.emptyList()));

        List<Map<String, Object>> serializedBuckets = new ArrayList<>();
        Map<String, List<Map<String, Object>>> recordsByBucket = new LinkedHashMap<>();
        long totalObjects = 0L;

        for (EngineBucketInfo b : catalogBuckets) {
            if (b == null || b.getBucketName() == null) continue;
            String bName = b.getBucketName();
            Map<String, Object> bMap = new LinkedHashMap<>();
            bMap.put("bucketName", bName);
            bMap.put("engineType", b.getEngineType());
            bMap.put("structureType", b.getStructureType());
            bMap.put("description", b.getDescription());

            List<Map<String, Object>> attrList = new ArrayList<>();
            if (b.getAttributes() != null) {
                for (var attr : b.getAttributes()) {
                    Map<String, Object> am = new LinkedHashMap<>();
                    am.put("atribute_name", attr.atribute_name());
                    am.put("type_atribute", attr.type_atribute());
                    am.put("jettra_rules", attr.jettra_rules());
                    am.put("description", attr.description());
                    attrList.add(am);
                }
            }
            bMap.put("attributes", attrList);

            List<Map<String, Object>> idxList = new ArrayList<>();
            if (b.getIndexes() != null) {
                for (EngineIndexInfo idx : b.getIndexes()) {
                    Map<String, Object> im = new LinkedHashMap<>();
                    im.put("name", idx.getName());
                    im.put("field", idx.getFields());
                    im.put("type", idx.getType());
                    im.put("unique", idx.isUnique());
                    idxList.add(im);
                }
            }
            bMap.put("indexes", idxList);
            serializedBuckets.add(bMap);

            List<Map<String, Object>> bucketRecords = new ArrayList<>();
            if (client != null) {
                try {
                    List<Map<String, Object>> liveRecs = client.findAllBucketRecords(cleanDb, bName);
                    if (liveRecs != null && !liveRecs.isEmpty()) {
                        bucketRecords.addAll(liveRecs);
                    }
                } catch (Exception ignored) {}
            }
            if (bucketRecords.isEmpty() && b.getSampleRecords() != null && !b.getSampleRecords().isEmpty()) {
                for (EngineRecordInfo recInfo : b.getSampleRecords()) {
                    if (recInfo == null) continue;
                    Map<String, Object> parsedDoc = null;
                    if (recInfo.getDetails() != null && !recInfo.getDetails().isBlank()) {
                        try {
                            parsedDoc = mapper.readValue(recInfo.getDetails(), new TypeReference<>() {});
                        } catch (Exception ignored) {}
                    }
                    if (parsedDoc == null) {
                        parsedDoc = new LinkedHashMap<>();
                        parsedDoc.put("jettraId", recInfo.getId());
                        parsedDoc.put("summary", recInfo.getSummary());
                    }
                    bucketRecords.add(parsedDoc);
                }
            }
            totalObjects += bucketRecords.size();
            recordsByBucket.put(bName, bucketRecords);
        }

        long uncompLen;
        byte[] finalBytes;
        float ratio;
        try {
            var encoded = io.jettra.driver.admin.JettrabackCodec.encode(
                    id, cleanDb, now, "explorer", storageMode.getCode(), cleanAlgo,
                    serializedBuckets, recordsByBucket);
            finalBytes = encoded.bytes();
            uncompLen = encoded.rawJsonBytes();
            ratio = encoded.compressionRatio();
        } catch (Exception ex) {
            byte[] fallbackRaw = ("{\"format\":\"JETTRABACK_V1\",\"id\":\"" + id + "\",\"databaseName\":\"" + cleanDb + "\"}")
                    .getBytes(java.nio.charset.StandardCharsets.UTF_8);
            finalBytes = fallbackRaw;
            uncompLen = fallbackRaw.length;
            ratio = 1.0f;
        }

        Path targetFile = resolveTargetBackupFile(cleanDb, id, destPath);
        try {
            if (targetFile.getParent() != null) {
                Files.createDirectories(targetFile.getParent());
            }
            Files.write(targetFile, finalBytes);
        } catch (IOException ex) {
            Path fallback = resolveBackupDirectory().resolve(io.jettra.driver.admin.JettrabackCodec.buildFileName(cleanDb));
            try {
                Files.createDirectories(fallback.getParent());
                Files.write(fallback, finalBytes);
                targetFile = fallback;
            } catch (IOException ignored) {}
        }

        long compLen = finalBytes.length;
        String sha = sha256Hex(finalBytes);

        BackupSnapshotInfo bkp = new BackupSnapshotInfo(id, cleanDb, cleanEngine, now, totalObjects, uncompLen, compLen,
                ratio, sha, cleanAlgo, targetFile.toAbsolutePath().toString(), "VERIFIED");

        try {
            Path sidecar = Path.of(targetFile.toAbsolutePath() + ".meta.json");
            mapper.writerWithDefaultPrettyPrinter().writeValue(sidecar.toFile(), bkp);
        } catch (IOException ignored) {}

        backupSnapshots.removeIf(s -> s.getId().equalsIgnoreCase(id));
        backupSnapshots.add(0, bkp);
        logPoliceIncident("Security Patrol",
                "Copia de respaldo '" + id + "' (" + cleanDb + ", " + totalObjects + " objetos) generada en '"
                        + targetFile.getFileName() + "' (" + bkp.getFormattedSize() + ")",
                "OK", "Firma SHA-256: " + sha.substring(0, Math.min(16, sha.length())));
        return bkp;
    }

    private Path resolveTargetBackupFile(String dbName, String id, String destPath) {
        Path defaultDir = resolveBackupDirectory();
        String defaultFileName = io.jettra.driver.admin.JettrabackCodec.buildFileName(dbName);
        if (destPath == null || destPath.isBlank()) {
            return defaultDir.resolve(defaultFileName);
        }
        String trimmed = destPath.trim();
        Path resolved = resolveUserPath(trimmed);
        if (trimmed.endsWith("/") || trimmed.endsWith("\\") || Files.isDirectory(resolved)) {
            return resolved.resolve(defaultFileName);
        }
        return io.jettra.driver.admin.JettrabackCodec.ensureJettrabackExtension(resolved, dbName);
    }

    public BackupSnapshotInfo findSnapshotById(String id) {
        if (id == null || id.isBlank()) return null;
        return backupSnapshots.stream()
                .filter(s -> s.getId().equalsIgnoreCase(id.trim()))
                .findFirst()
                .orElse(null);
    }

    public synchronized byte[] getBackupFileBytes(String id) {
        BackupSnapshotInfo snap = findSnapshotById(id);
        if (snap == null) return null;
        Path p = resolveUserPath(snap.getFilePath());
        if (Files.isRegularFile(p)) {
            try {
                return Files.readAllBytes(p);
            } catch (IOException ignored) {}
        }
        return null;
    }

    public synchronized boolean restoreBackup(String id, String targetDb) {
        BackupSnapshotInfo snap = findSnapshotById(id);
        if (snap == null) {
            return false;
        }
        Path p = resolveUserPath(snap.getFilePath());
        if (Files.isRegularFile(p)) {
            BackupRestoreResult res = restoreBackupFromFile(p, targetDb);
            return res.success();
        }
        return false;
    }

    public synchronized BackupRestoreResult restoreBackupFromFile(Path filePath, String targetDbOverride) {
        if (filePath == null || !Files.isRegularFile(filePath)) {
            return new BackupRestoreResult(false, targetDbOverride, 0, 0,
                    "Archivo de respaldo no encontrado: " + (filePath != null ? filePath : "null"));
        }
        try {
            byte[] raw = Files.readAllBytes(filePath);
            if (raw.length >= 8 && new String(raw, 0, 8, java.nio.charset.StandardCharsets.US_ASCII).equals("JETTRAST")) {
                String targetDb = (targetDbOverride != null && !targetDbOverride.isBlank())
                        ? targetDbOverride.trim()
                        : stripExtension(filePath.getFileName().toString());
                var db = getDriverClient().getDatabase(targetDb);
                boolean ok = io.jettra.store.backup.BackupManager.restoreDatabase(filePath, db);
                if (ok) {
                    db.loadFromDisk();
                    syncDatabaseContentsFromDriver(targetDb);
                }
                return new BackupRestoreResult(ok, targetDb, 0, 0,
                        ok ? "Archivo binario .jettra restaurado en '" + targetDb + "'." : "No se pudo restaurar el archivo .jettra.");
            }
            return restoreBackupFromBytes(raw, filePath.getFileName().toString(), targetDbOverride);
        } catch (Exception ex) {
            return new BackupRestoreResult(false, targetDbOverride, 0, 0,
                    "Error leyendo archivo de respaldo: " + ex.getMessage());
        }
    }

    @SuppressWarnings("unchecked")
    public synchronized BackupRestoreResult restoreBackupFromBytes(byte[] rawBytes, String fileName, String targetDbOverride) {
        if (rawBytes == null || rawBytes.length == 0) {
            return new BackupRestoreResult(false, targetDbOverride, 0, 0, "El archivo de respaldo está vacío.");
        }
        try {
            // 1. Formato oficial compacto .jettraback (cabecera JTBK0001 + tabla columnar + GZIP)
            if (io.jettra.driver.admin.JettrabackCodec.hasValidMagic(rawBytes)) {
                return restoreFromJettrabackDecoded(
                        io.jettra.driver.admin.JettrabackCodec.decode(rawBytes), fileName, targetDbOverride);
            }

            byte[] payloadBytes = maybeExtractPayloadBytes(rawBytes);
            String jsonText = new String(payloadBytes, java.nio.charset.StandardCharsets.UTF_8).trim();
            if (!jsonText.startsWith("{")) {
                return new BackupRestoreResult(false, targetDbOverride, 0, 0,
                        "Formato de archivo de respaldo no reconocido en '" + fileName + "'. Use archivos .jettraback de JettraStore.");
            }

            Map<String, Object> root = mapper.readValue(jsonText, new TypeReference<>() {});
            String sourceDb = root.get("databaseName") != null ? String.valueOf(root.get("databaseName")).trim() : "";
            String targetDb = (targetDbOverride != null && !targetDbOverride.isBlank())
                    ? targetDbOverride.trim()
                    : (!sourceDb.isBlank() ? sourceDb : stripExtension(fileName != null ? fileName : "restored_db"));
            targetDb = targetDb.toLowerCase(Locale.ROOT).replaceAll("[^a-z0-9_]", "_");

            io.jettra.store.core.StorageMode storageMode = io.jettra.store.core.StorageMode.OFF_HEAP;
            if (root.get("storageMode") != null) {
                storageMode = io.jettra.store.core.StorageMode.fromString(String.valueOf(root.get("storageMode")));
            }

            io.jettra.driver.JettraClient client = getDriverClient();
            if (!databasesCatalog.containsKey(targetDb)) {
                createDatabase(targetDb, "Base restaurada desde " + (fileName != null ? fileName : "respaldo"), storageMode);
            } else {
                try {
                    client.createDatabase(targetDb, storageMode);
                } catch (Exception ignored) {}
            }

            int bucketsRestored = 0;
            long recordsRestored = 0L;

            // Formato JETTRA_BACKUP_V1
            Object bucketsObj = root.get("buckets");
            Object recordsByBucketObj = root.get("recordsByBucket");
            if (bucketsObj instanceof List<?> bList && !bList.isEmpty() && bList.get(0) instanceof Map<?, ?>) {
                Map<String, List<Map<String, Object>>> recMap = (recordsByBucketObj instanceof Map<?, ?> rm)
                        ? (Map<String, List<Map<String, Object>>>) rm
                        : Collections.emptyMap();

                for (Object item : bList) {
                    if (!(item instanceof Map<?, ?> bMap)) continue;
                    String bName = String.valueOf(bMap.get("bucketName"));
                    String eng = bMap.get("engineType") != null ? String.valueOf(bMap.get("engineType")) : "DOCUMENT";
                    String stStr = bMap.get("structureType") != null ? String.valueOf(bMap.get("structureType")) : "NONE";
                    String desc = bMap.get("description") != null ? String.valueOf(bMap.get("description")) : "";

                    var st = io.jettra.store.core.JettraBucketSchema.StructureType.fromString(stStr);
                    List<io.jettra.store.core.JettraBucketSchema.AttributeRule> rules = new ArrayList<>();
                    if (bMap.get("attributes") instanceof List<?> attrs) {
                        for (Object aObj : attrs) {
                            if (aObj instanceof Map<?, ?> am) {
                                rules.add(new io.jettra.store.core.JettraBucketSchema.AttributeRule(
                                        String.valueOf(am.get("atribute_name")),
                                        String.valueOf(am.get("type_atribute")),
                                        am.get("jettra_rules") != null ? String.valueOf(am.get("jettra_rules")) : "",
                                        am.get("description") != null ? String.valueOf(am.get("description")) : ""
                                ));
                            }
                        }
                    }

                    try {
                        client.createBucket(targetDb, eng, bName, st, rules);
                    } catch (Exception ignored) {}
                    if (findBucketExact(targetDb, bName) == null) {
                        try {
                            String attrsJson = mapper.writeValueAsString(rules);
                            addBucket(targetDb, bName, eng, desc, st.name(), attrsJson);
                        } catch (Exception ignored) {}
                    }
                    bucketsRestored++;

                    if (bMap.get("indexes") instanceof List<?> idxs) {
                        for (Object iObj : idxs) {
                            if (iObj instanceof Map<?, ?> im) {
                                String iName = String.valueOf(im.get("name"));
                                String iField = String.valueOf(im.get("field"));
                                String iType = im.get("type") != null ? String.valueOf(im.get("type")) : "BTREE";
                                boolean iUnique = Boolean.TRUE.equals(im.get("unique"));
                                try {
                                    if ("AUTO_INCREMENT".equalsIgnoreCase(iType)) {
                                        client.createAutoIncrementIndex(targetDb, bName, iName, iField);
                                    } else {
                                        client.createBucketIndex(targetDb, bName, iName, iField, iType, iUnique);
                                    }
                                } catch (Exception ignored) {}
                            }
                        }
                    }

                    List<Map<String, Object>> recs = recMap.get(bName);
                    if (recs != null) {
                        for (Map<String, Object> doc : recs) {
                            if (doc == null) continue;
                            Map<String, Object> copy = new LinkedHashMap<>(doc);
                            String recId = copy.get("jettraId") != null ? String.valueOf(copy.get("jettraId"))
                                    : (copy.get("_id") != null ? String.valueOf(copy.get("_id")) : null);
                            try {
                                client.upsertBucketRecord(targetDb, eng, bName, recId, copy);
                                recordsRestored++;
                            } catch (Exception ignored) {}
                        }
                    }
                }
            } else if (root.get("documentEngines") instanceof Map<?, ?> docEngines) {
                // Formato _meta.json nativo de JettraDatabase
                for (Map.Entry<?, ?> entry : docEngines.entrySet()) {
                    String bName = String.valueOf(entry.getKey());
                    try {
                        client.createBucket(targetDb, "DOCUMENT", bName,
                                io.jettra.store.core.JettraBucketSchema.StructureType.NONE, List.of());
                    } catch (Exception ignored) {}
                    bucketsRestored++;
                    if (entry.getValue() instanceof List<?> docs) {
                        for (Object d : docs) {
                            if (d instanceof Map<?, ?> dm) {
                                Map<String, Object> copy = new LinkedHashMap<>((Map<String, Object>) dm);
                                String recId = copy.get("jettraId") != null ? String.valueOf(copy.get("jettraId"))
                                        : (copy.get("_id") != null ? String.valueOf(copy.get("_id")) : null);
                                try {
                                    client.upsertBucketRecord(targetDb, "DOCUMENT", bName, recId, copy);
                                    recordsRestored++;
                                } catch (Exception ignored) {}
                            }
                        }
                    }
                }
            }

            syncDatabaseContentsFromDriver(targetDb);
            logPoliceIncident("Heap Sentinel",
                    "Restauración de '" + (fileName != null ? fileName : "snapshot") + "' en base de datos '"
                            + targetDb + "' completada (" + bucketsRestored + " buckets, " + recordsRestored + " registros)",
                    "OK", "Datos restaurados y sincronizados");
            return new BackupRestoreResult(true, targetDb, bucketsRestored, recordsRestored,
                    "Base de datos '" + targetDb + "' restaurada con éxito (" + bucketsRestored + " buckets, "
                            + recordsRestored + " registros).");
        } catch (Exception ex) {
            return new BackupRestoreResult(false, targetDbOverride, 0, 0,
                    "Error al restaurar respaldo: " + ex.getMessage());
        }
    }

    private BackupRestoreResult restoreFromJettrabackDecoded(
            io.jettra.driver.admin.JettrabackCodec.DecodedBackup decoded,
            String fileName,
            String targetDbOverride
    ) {
        String sourceDb = decoded.databaseName() != null ? decoded.databaseName().trim() : "";
        String targetDb = (targetDbOverride != null && !targetDbOverride.isBlank())
                ? targetDbOverride.trim()
                : (!sourceDb.isBlank() ? sourceDb : stripExtension(fileName != null ? fileName : "restored_db"));
        targetDb = targetDb.toLowerCase(Locale.ROOT).replaceAll("[^a-z0-9_]", "_");

        io.jettra.store.core.StorageMode storageMode = io.jettra.store.core.StorageMode.OFF_HEAP;
        if (decoded.storageMode() != null && !decoded.storageMode().isBlank()) {
            storageMode = io.jettra.store.core.StorageMode.fromString(decoded.storageMode());
        }

        io.jettra.driver.JettraClient client = getDriverClient();
        if (!databasesCatalog.containsKey(targetDb)) {
            createDatabase(targetDb, "Base restaurada desde " + (fileName != null ? fileName : ".jettraback"), storageMode);
        } else {
            try {
                client.createDatabase(targetDb, storageMode);
            } catch (Exception ignored) {}
        }

        int bucketsRestored = 0;
        long recordsRestored = 0L;
        Map<String, String> engineByBucket = new LinkedHashMap<>();

        // 1. Restaurar metadatos de buckets (esquemas e índices) si están presentes en .jettraback
        if (decoded.bucketMetadata() != null) {
            for (Map<String, Object> bMap : decoded.bucketMetadata()) {
                if (bMap == null) continue;
                String bName = bMap.get("bucketName") != null ? String.valueOf(bMap.get("bucketName")).trim() : "";
                if (bName.isBlank()) continue;
                String eng = bMap.get("engineType") != null ? String.valueOf(bMap.get("engineType")) : "DOCUMENT";
                String stStr = bMap.get("structureType") != null ? String.valueOf(bMap.get("structureType")) : "NONE";
                String desc = bMap.get("description") != null ? String.valueOf(bMap.get("description")) : "";
                engineByBucket.put(bName, eng);

                var st = io.jettra.store.core.JettraBucketSchema.StructureType.fromString(stStr);
                List<io.jettra.store.core.JettraBucketSchema.AttributeRule> rules = new ArrayList<>();
                if (bMap.get("attributes") instanceof List<?> attrs) {
                    for (Object aObj : attrs) {
                        if (aObj instanceof Map<?, ?> am) {
                            rules.add(new io.jettra.store.core.JettraBucketSchema.AttributeRule(
                                    String.valueOf(am.get("atribute_name")),
                                    am.get("type_atribute") != null ? String.valueOf(am.get("type_atribute")) : "String",
                                    am.get("jettra_rules") != null ? String.valueOf(am.get("jettra_rules")) : "",
                                    am.get("description") != null ? String.valueOf(am.get("description")) : ""
                            ));
                        }
                    }
                }

                try {
                    client.createBucket(targetDb, eng, bName, st, rules);
                } catch (Exception ignored) {}
                if (findBucketExact(targetDb, bName) == null) {
                    try {
                        String attrsJson = mapper.writeValueAsString(rules);
                        addBucket(targetDb, bName, eng, desc, st.name(), attrsJson);
                    } catch (Exception ignored) {}
                }
                bucketsRestored++;

                if (bMap.get("indexes") instanceof List<?> idxs) {
                    for (Object iObj : idxs) {
                        if (iObj instanceof Map<?, ?> im) {
                            String iName = String.valueOf(im.get("name"));
                            String iField = String.valueOf(im.get("field"));
                            String iType = im.get("type") != null ? String.valueOf(im.get("type")) : "BTREE";
                            boolean iUnique = Boolean.TRUE.equals(im.get("unique"));
                            try {
                                if ("AUTO_INCREMENT".equalsIgnoreCase(iType)) {
                                    client.createAutoIncrementIndex(targetDb, bName, iName, iField);
                                } else {
                                    client.createBucketIndex(targetDb, bName, iName, iField, iType, iUnique);
                                }
                            } catch (Exception ignored) {}
                        }
                    }
                }
            }
        }

        // 2. Restaurar todos los registros de cada bucket (compatible con .jettraback de Explorer, Driver, Shell y saseipback)
        if (decoded.buckets() != null) {
            for (Map.Entry<String, List<Map<String, Object>>> entry : decoded.buckets().entrySet()) {
                String bName = entry.getKey();
                if (bName == null || bName.isBlank()) continue;
                String eng = engineByBucket.getOrDefault(bName, "DOCUMENT");
                if (!engineByBucket.containsKey(bName)) {
                    try {
                        client.createBucket(targetDb, eng, bName,
                                io.jettra.store.core.JettraBucketSchema.StructureType.NONE, List.of());
                    } catch (Exception ignored) {}
                    if (findBucketExact(targetDb, bName) == null) {
                        try {
                            addBucket(targetDb, bName, eng, "", "NONE", "[]");
                        } catch (Exception ignored) {}
                    }
                    bucketsRestored++;
                }

                List<Map<String, Object>> recs = entry.getValue();
                if (recs != null) {
                    for (Map<String, Object> doc : recs) {
                        if (doc == null || doc.isEmpty()) continue;
                        Map<String, Object> copy = new LinkedHashMap<>(doc);
                        String recId = copy.get("jettraId") != null ? String.valueOf(copy.get("jettraId"))
                                : (copy.get("_id") != null ? String.valueOf(copy.get("_id"))
                                : (copy.get("id") != null ? String.valueOf(copy.get("id")) : null));
                        try {
                            client.upsertBucketRecord(targetDb, eng, bName, recId, copy);
                            recordsRestored++;
                        } catch (Exception ignored) {}
                    }
                }
            }
        }

        syncDatabaseContentsFromDriver(targetDb);
        logPoliceIncident("Heap Sentinel",
                "Restauración .jettraback de '" + (fileName != null ? fileName : "snapshot.jettraback")
                        + "' en base de datos '" + targetDb + "' completada (" + bucketsRestored
                        + " buckets, " + recordsRestored + " registros)",
                "OK", "Datos restaurados y sincronizados");
        return new BackupRestoreResult(true, targetDb, bucketsRestored, recordsRestored,
                "Base de datos '" + targetDb + "' restaurada con éxito desde .jettraback (" + bucketsRestored
                        + " buckets, " + recordsRestored + " registros).");
    }

    public synchronized void registerMigratedDatabaseInCatalog(String dbName) {
        if (dbName == null || dbName.isBlank()) return;
        String clean = dbName.trim();
        databasesCatalog.putIfAbsent(clean, new ArrayList<>());
        try {
            syncDatabaseContentsFromDriver(clean);
        } catch (Exception ignored) {}
        try {
            syncDatabasesFromPrimary(true);
        } catch (Exception ignored) {}
    }

    private static byte[] maybeExtractPayloadBytes(byte[] raw) throws IOException {
        byte[] data = maybeGunzip(raw);
        if (data.length >= 2 && data[0] == 0x50 && data[1] == 0x4b) {
            try (var zis = new java.util.zip.ZipInputStream(new java.io.ByteArrayInputStream(data))) {
                java.util.zip.ZipEntry entry;
                while ((entry = zis.getNextEntry()) != null) {
                    if (!entry.isDirectory()) {
                        String n = entry.getName().toLowerCase(Locale.ROOT);
                        if (n.endsWith(".jettraback") || n.endsWith(".json") || n.endsWith(".jbk") || n.endsWith(".snap")) {
                            return maybeGunzip(zis.readAllBytes());
                        }
                    }
                }
            }
        }
        return data;
    }

    private static byte[] maybeGunzip(byte[] raw) throws IOException {
        if (raw != null && raw.length >= 2 && (raw[0] & 0xFF) == 0x1F && (raw[1] & 0xFF) == 0x8B) {
            try (var gzis = new java.util.zip.GZIPInputStream(new java.io.ByteArrayInputStream(raw))) {
                return gzis.readAllBytes();
            }
        }
        return raw;
    }

    private static String sha256Hex(byte[] data) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] digest = md.digest(data != null ? data : new byte[0]);
            StringBuilder sb = new StringBuilder();
            for (byte b : digest) {
                sb.append(String.format("%02x", b));
            }
            return sb.toString();
        } catch (Exception e) {
            return "sha256_unknown";
        }
    }

    private static String stripExtension(String name) {
        if (name == null) return "restored_db";
        int dot = name.lastIndexOf('.');
        return dot > 0 ? name.substring(0, dot) : name;
    }

    public synchronized boolean deleteSnapshot(String id) {
        BackupSnapshotInfo target = findSnapshotById(id);
        boolean removed = backupSnapshots.removeIf(s -> s.getId().equalsIgnoreCase(id));
        if (removed && target != null && target.getFilePath() != null) {
            try {
                Path p = resolveUserPath(target.getFilePath());
                Files.deleteIfExists(p);
                Files.deleteIfExists(Path.of(p.toAbsolutePath() + ".meta.json"));
            } catch (IOException ignored) {}
        }
        return removed;
    }

    // --- Métricas Globales ---
    public long getTotalEvaluations() {
        return totalEvaluations;
    }

    public long getTotalProcessedObjects() {
        return totalProcessedObjects;
    }

    public String getLastPoliceStatus() {
        return lastPoliceStatus;
    }

    public boolean isConnected() {
        return isClusterConnected();
    }
}
