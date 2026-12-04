package io.jettra.store.core;

import io.jettra.store.cluster.ClusterNode;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import java.io.InputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;

public final class JettraStoreConfig {
    private static volatile String lastLoggedStorageMode = null;

    private final String nodeId;
    private final String nodeIp;
    private volatile ClusterNode.Role nodeRole;
    private final String clusterPeers;
    private volatile List<ClusterNode> parsedPeers;
    private volatile List<JettraConfigValidator.ClusterNodeInfo> allClusterNodes;
    private final String clusterStateConfigDir;
    private final Path clusterStateFile;
    private final boolean clusterStateDirExplicit;
    private volatile boolean standbyMode;
    private volatile long clusterStateVersion;
    private final java.util.Map<String, String> clusterNodeStatuses = new java.util.concurrent.ConcurrentHashMap<>();
    private final String rawConfiguredPath;
    private final String storagePath;
    private final int memTableSizeMb;
    private final int ramGlobalLimitMb;
    private final boolean offHeapDirect;
    private final String fileExtension;
    private final StorageMode storageMode;
    private final int ringSaturationThresholdPercent;
    private final int ringReleaseTargetPercent;
    private final boolean jettraPoliceActive;
    private final long jettraPoliceIntervalMs;
    private final boolean jmhMetricsActive;
    private final String jwtAlgorithm;
    private final long jwtExpirationSeconds;
    private final String defaultAdminUsername;
    private final String defaultAdminPassword;
    private final boolean samplesAutoload;
    private final int grpcPort;
    private final int restPort;
    private final boolean clusterMultinodeActive;

    // Configuración avanzada de almacenamiento de índices y prevención de OOM
    private final int indexInitialCapacity;
    private final int indexMaxInMemoryKeys;
    private final boolean indexCompactStorage;
    private final String indexStoragePath;
    private final int autoFlushBatchSize;
    private final int queryDefaultLimit;
    private final int queryMaxLimit;
    private final int queryPageSize;

    // Configuración RF-66: Optimización de Replicación PRIMARY -> SECONDARY
    private final int replicationBatchMaxSize;
    private final int replicationBatchMaxBytes;
    private final long replicationBatchFlushMs;
    private final int replicationMaxInflightBatches;
    private final int replicationQueueCapacity;
    private final boolean replicationCompressionEnabled;
    private final int replicationCompressionThresholdBytes;
    private final io.jettra.store.cluster.ReplicationDurabilityMode replicationDurabilityMode;
    private final int replicationLogWindowSize;
    private final int replicationCheckpointInterval;
    private final String replicationAuthSecret;
    private final boolean replicationTlsEnabled;
    private final String replicationTlsKeystorePath;
    private final String replicationTlsKeystorePassword;
    private final String replicationTlsTruststorePath;
    private final String replicationTlsTruststorePassword;
    private final boolean replicationTlsClientAuth;
    private final long replicationBackoffInitialMs;
    private final long replicationBackoffMaxMs;
    private final int replicationCircuitFailureThreshold;
    private final long replicationCircuitOpenMs;

    public static String getPropOrEnv(Properties props, String sysProp, String envVar, String defaultVal) {
        return getPropOrEnv(props, new String[]{sysProp}, new String[]{envVar}, defaultVal);
    }

    public static String getPropOrEnv(Properties props, String[] sysProps, String[] envVars, String defaultVal) {
        if (sysProps != null) {
            for (String sp : sysProps) {
                String sys = System.getProperty(sp);
                if (sys != null && !sys.isBlank()) return sys.trim();
            }
        }
        if (envVars != null) {
            for (String ev : envVars) {
                String env = System.getenv(ev);
                if (env != null && !env.isBlank()) return env.trim();
            }
        }
        if (props != null && sysProps != null) {
            for (String sp : sysProps) {
                String val = props.getProperty(sp);
                if (val != null && !val.isBlank()) return val.trim();
            }
        }
        return defaultVal;
    }

    public JettraStoreConfig(Properties props) {
        this(props, new Properties(), new Properties());
    }

    public JettraStoreConfig(Properties props, Properties clusterProps) {
        this(props, clusterProps, new Properties());
    }

    public JettraStoreConfig(Properties props, Properties clusterProps, Properties serverProps) {
        Properties effectiveClusterProps = clusterProps != null ? clusterProps : new Properties();
        Properties effectiveServerProps = serverProps != null ? serverProps : new Properties();

        String defaultStorage = effectiveServerProps.getProperty("data.dir",
            JettraConfigValidator.isDockerEnvironment() ? "/jettra/data" : "~/jettra/data");

        // 1. Prioridad: System property explícito (-Djettra.storage.path, -Dstorage.path, -Ddata.dir)
        String configuredPath = null;
        for (String sp : new String[]{"jettra.storage.path", "storage.path", "data.dir"}) {
            String val = System.getProperty(sp);
            if (val != null && !val.isBlank()) {
                configuredPath = val.trim();
                break;
            }
        }
        // 2. Variables de entorno (ej. Docker / Docker Compose JETTRA_STORAGE_PATH)
        if (configuredPath == null) {
            for (String ev : new String[]{"JETTRA_STORAGE_PATH", "STORAGE_PATH", "JETTRA_DATA_DIR", "DATA_DIR"}) {
                String val = System.getenv(ev);
                if (val != null && !val.isBlank()) {
                    configuredPath = val.trim();
                    break;
                }
            }
        }
        // 3. Archivo microprofile-config.properties (jettra.storage.path / storage.path / data.dir)
        // Nota: cluster.node.<N>.storage.path en cluster.config ya no se utiliza para evitar conflictos entre nodos.
        if (configuredPath == null && props != null) {
            String jspVal = props.getProperty("jettra.storage.path");
            String spVal = props.getProperty("storage.path");
            String ddVal = props.getProperty("data.dir");

            boolean jspCustom = jspVal != null && !jspVal.isBlank() && !jspVal.equals("~/jettra/data") && !jspVal.equals("/jettra/data");
            boolean spCustom = spVal != null && !spVal.isBlank() && !spVal.equals("~/jettra/data") && !spVal.equals("/jettra/data");

            if (jspCustom && !spCustom) {
                configuredPath = jspVal.trim();
            } else if (spCustom && !jspCustom) {
                configuredPath = spVal.trim();
            } else if (jspVal != null && !jspVal.isBlank()) {
                configuredPath = jspVal.trim();
            } else if (spVal != null && !spVal.isBlank()) {
                configuredPath = spVal.trim();
            } else if (ddVal != null && !ddVal.isBlank()) {
                configuredPath = ddVal.trim();
            }
        }
        if (configuredPath == null) {
            Path externalConf = JettraConfigValidator.locateExternalConfMicroProfileConfig();
            if (externalConf != null && Files.exists(externalConf)) {
                Properties externalProps = JettraConfigValidator.loadProperties(externalConf);
                String extStorage = externalProps.getProperty("jettra.storage.path");
                if (extStorage == null || extStorage.isBlank()) extStorage = externalProps.getProperty("storage.path");
                if (extStorage == null || extStorage.isBlank()) extStorage = externalProps.getProperty("data.dir");
                if (extStorage != null && !extStorage.isBlank()) {
                    configuredPath = extStorage.trim();
                }
            }
        }
        boolean storagePathExplicitlyConfigured = (configuredPath != null);
        if (configuredPath == null) {
            configuredPath = defaultStorage;
        }
        this.rawConfiguredPath = configuredPath;

        String resolvedPath = JettraConfigValidator.expandPathPlaceholders(configuredPath);
        if (resolvedPath.isBlank()) {
            resolvedPath = JettraConfigValidator.expandPathPlaceholders(defaultStorage);
        }

        Path path;
        try {
            path = Path.of(resolvedPath);
        } catch (java.nio.file.InvalidPathException ex) {
            String msg = "Ruta inválida configurada en 'jettra.storage.path' ('" + configuredPath + "'): " + ex.getMessage();
            System.err.println("[JettraStoreConfig] " + msg);
            throw new JettraConfigurationException(msg, ex);
        }
        Path effectiveDir = JettraConfigValidator.resolveEffectiveStorageDirectory(path, resolvedPath);
        JettraConfigValidator.ensureDirectoryReady(effectiveDir, "jettra.storage.path");
        String effectivePath = effectiveDir.equals(path) ? resolvedPath : effectiveDir.toString();
        this.storagePath = effectivePath;

        // RF-90: Derivar automáticamente <jettra.storage.path>/jettra-cluster/state si jettra.cluster_state_config_dir
        // no fue definido explícitamente (manteniendo compatibilidad retroactiva cuando sí se configura).
        this.clusterStateDirExplicit = JettraConfigValidator.hasExplicitClusterStateConfigDir(props);
        Path resolvedStateDir;
        if (this.clusterStateDirExplicit) {
            resolvedStateDir = JettraConfigValidator.ensureClusterStateConfigDirExists(props);
        } else if (!storagePathExplicitlyConfigured
                && System.getProperty("cluster.config.path") != null
                && !System.getProperty("cluster.config.path").isBlank()) {
            resolvedStateDir = JettraConfigValidator.ensureClusterStateConfigDirExists(props);
        } else {
            Path derivedFromStorage = JettraConfigValidator.resolveClusterStateDirFromStoragePath(effectiveDir);
            resolvedStateDir = JettraConfigValidator.ensureDirectoryReady(
                derivedFromStorage, "jettra.storage.path/" + JettraConfigValidator.CLUSTER_STATE_RELATIVE_SUBDIR);
        }
        this.clusterStateConfigDir = resolvedStateDir.toString();
        this.clusterStateFile = resolvedStateDir.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME);

        List<JettraConfigValidator.ClusterNodeInfo> clusterNodes = JettraConfigValidator.parseExplicitClusterNodes(effectiveClusterProps);
        this.allClusterNodes = Collections.unmodifiableList(clusterNodes);
        this.clusterStateVersion = JettraConfigValidator.parseClusterStateVersion(effectiveClusterProps);
        this.clusterNodeStatuses.putAll(JettraConfigValidator.parseClusterNodeStatuses(effectiveClusterProps));

        String rawNodeId = getPropOrEnv(props, 
            new String[]{"cluster.node.id", "jettra.node.id", "jettra.cluster.node.id", "node.id"}, 
            new String[]{"CLUSTER_NODE_ID", "JETTRA_NODE_ID", "JETTRA_CLUSTER_NODE_ID"}, 
            "node-01");

        // Sincronizar con el nodo correspondiente en cluster-state.config / cluster.config buscando por id o número de nodo
        JettraConfigValidator.ClusterNodeInfo currentNode = JettraConfigValidator.findNodeInCluster(clusterNodes, rawNodeId);
        this.nodeId = (currentNode != null && currentNode.id() != null && !currentNode.id().isBlank())
            ? currentNode.id()
            : rawNodeId;
        String nodeNum = (currentNode != null && currentNode.nodeNumber() != null)
            ? currentNode.nodeNumber()
            : JettraConfigValidator.extractNodeNumberOrNull(this.nodeId);

        String defaultRole = (currentNode != null && currentNode.role() != null && !currentNode.role().isBlank())
            ? currentNode.role()
            : "PRIMARY";
        String sysOrEnvRole = getPropOrEnv(null,
            new String[]{"cluster.node.role", "jettra.node.role", "jettra.cluster.node.role", "node.role"},
            new String[]{"CLUSTER_NODE_ROLE", "JETTRA_NODE_ROLE", "JETTRA_CLUSTER_NODE_ROLE"},
            null);
        String roleStr;
        if (sysOrEnvRole != null && !sysOrEnvRole.isBlank()) {
            roleStr = sysOrEnvRole;
        } else if (currentNode != null && !effectiveClusterProps.isEmpty()) {
            roleStr = defaultRole;
        } else {
            roleStr = getPropOrEnv(props,
                new String[]{"cluster.node.role", "jettra.node.role", "jettra.cluster.node.role", "node.role"},
                new String[]{"CLUSTER_NODE_ROLE", "JETTRA_NODE_ROLE", "JETTRA_CLUSTER_NODE_ROLE"},
                defaultRole);
        }
        this.nodeRole = "PRIMARY".equalsIgnoreCase(roleStr) ? ClusterNode.Role.PRIMARY : ClusterNode.Role.SECONDARY;

        String defaultIp = (currentNode != null && currentNode.ip() != null && !currentNode.ip().isBlank())
            ? currentNode.ip()
            : effectiveServerProps.getProperty("server.host", "127.0.0.1");
        this.nodeIp = getPropOrEnv(props, 
            new String[]{"cluster.node.ip", "jettra.node.ip", "jettra.network.ip", "jettra.cluster.node.ip", "node.ip", "server.host"}, 
            new String[]{"CLUSTER_NODE_IP", "JETTRA_NODE_IP", "JETTRA_IP", "JETTRA_NETWORK_IP", "JETTRA_SERVER_HOST"}, 
            defaultIp);

        int defaultGrpc = (currentNode != null && currentNode.grpcPort() > 0) ? currentNode.grpcPort() : 50001;
        this.grpcPort = Integer.parseInt(getPropOrEnv(props, 
            new String[]{"cluster.node.grpc.port", "jettra.network.grpc.port", "jettra.grpc.port", "server.grpc.port", "grpc.port"}, 
            new String[]{"CLUSTER_NODE_GRPC_PORT", "JETTRA_GRPC_PORT", "JETTRA_NETWORK_GRPC_PORT"}, 
            String.valueOf(defaultGrpc)));

        int defaultRest = (currentNode != null && currentNode.restPort() > 0) ? currentNode.restPort() : 60001;
        if (effectiveServerProps.containsKey("server.port")) {
            try {
                defaultRest = Integer.parseInt(effectiveServerProps.getProperty("server.port").trim());
            } catch (Exception ignored) {}
        } else if (effectiveServerProps.containsKey("jettra.network.rest.port")) {
            try {
                defaultRest = Integer.parseInt(effectiveServerProps.getProperty("jettra.network.rest.port").trim());
            } catch (Exception ignored) {}
        }
        String configuredRest = getPropOrEnv(props,
            new String[]{"cluster.node.rest.port", "jettra.network.rest.port", "jettra.rest.port", "server.rest.port", "server.port", "jettra.server.port", "rest.port"},
            new String[]{"CLUSTER_NODE_REST_PORT", "JETTRA_REST_PORT", "JETTRA_SERVER_PORT", "SERVER_PORT", "JETTRA_NETWORK_REST_PORT"},
            String.valueOf(defaultRest));
        this.restPort = Integer.parseInt(configuredRest);

        this.clusterPeers = getPropOrEnv(props, 
            new String[]{"jettra.cluster.peers", "cluster.peers"}, 
            new String[]{"JETTRA_CLUSTER_PEERS"}, 
            "");

        String defaultMultinode = (clusterProps != null && clusterProps.containsKey("cluster.multinode.active"))
            ? clusterProps.getProperty("cluster.multinode.active", "on") : "on";
        String multinodeStr = getPropOrEnv(props, 
            new String[]{"cluster.multinode.active", "jettra.cluster.multinode.active"}, 
            new String[]{"JETTRA_CLUSTER_MULTINODE_ACTIVE"}, 
            defaultMultinode).trim();
        this.clusterMultinodeActive = "on".equalsIgnoreCase(multinodeStr) || "true".equalsIgnoreCase(multinodeStr);

        this.memTableSizeMb = Integer.parseInt(getPropOrEnv(
            props, "jettra.storage.memtable.size.mb", "JETTRA_MEMTABLE_SIZE_MB", "128"));
        this.ramGlobalLimitMb = Integer.parseInt(getPropOrEnv(
            props, "jettra.storage.ram.global.limit.mb", "JETTRA_RAM_GLOBAL_LIMIT_MB", "2048"));
        this.offHeapDirect = Boolean.parseBoolean(props.getProperty("jettra.storage.offheap.direct", "true"));
        this.fileExtension = props.getProperty("jettra.storage.file.extension", ".jettra");
        String modeStr = getPropOrEnv(props, 
            new String[]{"jettra.storage.mode", "storage.mode"}, 
            new String[]{"JETTRA_STORAGE_MODE", "STORAGE_MODE"}, 
            "OFF_HEAP");
        this.storageMode = StorageMode.fromString(modeStr);
        String modeLogKey = this.storageMode.name() + "|" + effectivePath;
        if (!modeLogKey.equals(lastLoggedStorageMode)) {
            lastLoggedStorageMode = modeLogKey;
            System.out.printf("[JettraStoreConfig] Parámetro 'jettra.storage.mode' configurado como: %s (%s)%n",
                this.storageMode.name(), this.storageMode.getDescription());
        }
        this.ringSaturationThresholdPercent = Integer.parseInt(props.getProperty("jettra.ring.saturation.threshold.percent", "85"));
        this.ringReleaseTargetPercent = Integer.parseInt(props.getProperty("jettra.ring.release.target.percent", "45"));
        this.jettraPoliceActive = Boolean.parseBoolean(props.getProperty("jettrapolice.active", "true"));
        this.jettraPoliceIntervalMs = Long.parseLong(props.getProperty("jettrapolice.interval.ms", "2000"));
        try {
            double ramWarn = Double.parseDouble(props.getProperty("jettrapolice.ram.warning.threshold", "75"));
            double ramCrit = Double.parseDouble(props.getProperty("jettrapolice.ram.critical.threshold", "85"));
            int maxBatch = Integer.parseInt(props.getProperty("jettrapolice.max.safe.batch.size", "100"));
            io.jettra.store.police.JettraPolice.getInstance().setRamWarningThreshold(ramWarn);
            io.jettra.store.police.JettraPolice.getInstance().setRamCriticalThreshold(ramCrit);
            io.jettra.store.police.JettraPolice.getInstance().setMaxSafeBatchSize(maxBatch);
        } catch (Exception ignored) {}
        this.jmhMetricsActive = Boolean.parseBoolean(props.getProperty("jmh.metrics.active", "false"));
        this.jwtAlgorithm = props.getProperty("jettra.security.jwt.algorithm", "Ed25519");
        this.jwtExpirationSeconds = Long.parseLong(props.getProperty("jettra.security.jwt.expiration.seconds", "86400"));
        this.defaultAdminUsername = getPropOrEnv(props, "jettra.security.default.admin.username", "JETTRA_ADMIN_USERNAME", "admin");
        this.defaultAdminPassword = getPropOrEnv(props, "jettra.security.default.admin.password", "JETTRA_ADMIN_PASSWORD", "admin-jettra");
        this.samplesAutoload = Boolean.parseBoolean(getPropOrEnv(props,
            new String[]{"jettra.samples.autoload", "jettra.samples.enabled"},
            new String[]{"JETTRA_SAMPLES_AUTOLOAD", "JETTRA_SAMPLES_ENABLED"},
            "false"));

        this.indexInitialCapacity = Integer.parseInt(props.getProperty("jettra.index.initial.capacity", "256"));
        this.indexMaxInMemoryKeys = Integer.parseInt(props.getProperty("jettra.index.max.inmemory.keys", "50000"));
        this.indexCompactStorage = Boolean.parseBoolean(props.getProperty("jettra.index.compact.storage", "true"));
        
        String configuredIndexPath = null;
        for (String sp : new String[]{"index.storage.path", "jettra.index.storage.path"}) {
            String val = System.getProperty(sp);
            if (val != null && !val.isBlank()) {
                configuredIndexPath = val.trim();
                break;
            }
        }
        if (configuredIndexPath == null) {
            for (String ev : new String[]{"INDEX_STORAGE_PATH", "JETTRA_INDEX_STORAGE_PATH"}) {
                String val = System.getenv(ev);
                if (val != null && !val.isBlank()) {
                    configuredIndexPath = val.trim();
                    break;
                }
            }
        }
        if (configuredIndexPath == null && props != null) {
            String isp = props.getProperty("index.storage.path");
            String jisp = props.getProperty("jettra.index.storage.path");
            boolean ispCustom = isp != null && !isp.isBlank() && !isp.equals("~/jettra/data/indexes") && !isp.equals("/jettra/data/indexes");
            boolean jispCustom = jisp != null && !jisp.isBlank() && !jisp.equals("~/jettra/data/indexes") && !jisp.equals("/jettra/data/indexes");

            if (ispCustom && !jispCustom) {
                configuredIndexPath = isp.trim();
            } else if (jispCustom && !ispCustom) {
                configuredIndexPath = jisp.trim();
            } else if (isp != null && !isp.isBlank()) {
                configuredIndexPath = isp.trim();
            } else if (jisp != null && !jisp.isBlank()) {
                configuredIndexPath = jisp.trim();
            }
        }
        if (configuredIndexPath == null) {
            configuredIndexPath = effectivePath + "/indexes";
        }
        if (configuredIndexPath.startsWith("~" + java.io.File.separator) || configuredIndexPath.startsWith("~/")) {
            configuredIndexPath = System.getProperty("user.home") + configuredIndexPath.substring(1);
        } else if (configuredIndexPath.equals("~")) {
            configuredIndexPath = System.getProperty("user.home");
        }
        this.indexStoragePath = configuredIndexPath;
        ensureStorageDirectoriesExist();
        this.autoFlushBatchSize = Integer.parseInt(props.getProperty("jettra.storage.autoflush.batch.size", "50000"));
        this.queryDefaultLimit = Integer.parseInt(props.getProperty("jettra.query.default.limit", "50"));
        this.queryMaxLimit = Integer.parseInt(props.getProperty("jettra.query.max.limit", "5000"));
        this.queryPageSize = Integer.parseInt(props.getProperty("jettra.query.pagesize", "50"));

        // RF-66: Parámetros de replicación PRIMARY -> SECONDARY
        this.replicationBatchMaxSize = Math.max(1, Integer.parseInt(getPropOrEnv(
            props, "jettra.replication.batch.max.size", "JETTRA_REPLICATION_BATCH_MAX_SIZE", "64")));
        this.replicationBatchMaxBytes = Math.max(1024, Integer.parseInt(getPropOrEnv(
            props, "jettra.replication.batch.max.bytes", "JETTRA_REPLICATION_BATCH_MAX_BYTES", "524288")));
        this.replicationBatchFlushMs = Math.max(1L, Long.parseLong(getPropOrEnv(
            props, "jettra.replication.batch.flush.ms", "JETTRA_REPLICATION_BATCH_FLUSH_MS", "10")));
        this.replicationMaxInflightBatches = Math.max(1, Integer.parseInt(getPropOrEnv(
            props, "jettra.replication.max.inflight.batches", "JETTRA_REPLICATION_MAX_INFLIGHT_BATCHES", "8")));
        this.replicationQueueCapacity = Math.max(16, Integer.parseInt(getPropOrEnv(
            props, "jettra.replication.queue.capacity", "JETTRA_REPLICATION_QUEUE_CAPACITY", "4096")));
        this.replicationCompressionEnabled = Boolean.parseBoolean(getPropOrEnv(
            props, "jettra.replication.compression.enabled", "JETTRA_REPLICATION_COMPRESSION_ENABLED", "true"));
        this.replicationCompressionThresholdBytes = Math.max(256, Integer.parseInt(getPropOrEnv(
            props, "jettra.replication.compression.threshold.bytes", "JETTRA_REPLICATION_COMPRESSION_THRESHOLD_BYTES", "4096")));
        this.replicationDurabilityMode = io.jettra.store.cluster.ReplicationDurabilityMode.fromString(getPropOrEnv(
            props, "jettra.replication.durability.mode", "JETTRA_REPLICATION_DURABILITY_MODE", "LOCAL_PERSIST"));
        this.replicationLogWindowSize = Math.max(64, Integer.parseInt(getPropOrEnv(
            props, "jettra.replication.log.window.size", "JETTRA_REPLICATION_LOG_WINDOW_SIZE", "10000")));
        this.replicationCheckpointInterval = Math.max(1, Integer.parseInt(getPropOrEnv(
            props, "jettra.replication.checkpoint.interval", "JETTRA_REPLICATION_CHECKPOINT_INTERVAL", "100")));
        this.replicationAuthSecret = getPropOrEnv(
            props, "jettra.replication.auth.secret", "JETTRA_REPLICATION_AUTH_SECRET", "");
        this.replicationTlsEnabled = Boolean.parseBoolean(getPropOrEnv(
            props, "jettra.replication.tls.enabled", "JETTRA_REPLICATION_TLS_ENABLED", "false"));
        this.replicationTlsKeystorePath = getPropOrEnv(
            props, "jettra.replication.tls.keystore.path", "JETTRA_REPLICATION_TLS_KEYSTORE_PATH", "");
        this.replicationTlsKeystorePassword = getPropOrEnv(
            props, "jettra.replication.tls.keystore.password", "JETTRA_REPLICATION_TLS_KEYSTORE_PASSWORD", "");
        this.replicationTlsTruststorePath = getPropOrEnv(
            props, "jettra.replication.tls.truststore.path", "JETTRA_REPLICATION_TLS_TRUSTSTORE_PATH", "");
        this.replicationTlsTruststorePassword = getPropOrEnv(
            props, "jettra.replication.tls.truststore.password", "JETTRA_REPLICATION_TLS_TRUSTSTORE_PASSWORD", "");
        this.replicationTlsClientAuth = Boolean.parseBoolean(getPropOrEnv(
            props, "jettra.replication.tls.client.auth", "JETTRA_REPLICATION_TLS_CLIENT_AUTH", "false"));
        this.replicationBackoffInitialMs = Math.max(5L, Long.parseLong(getPropOrEnv(
            props, "jettra.replication.backoff.initial.ms", "JETTRA_REPLICATION_BACKOFF_INITIAL_MS", "50")));
        this.replicationBackoffMaxMs = Math.max(this.replicationBackoffInitialMs, Long.parseLong(getPropOrEnv(
            props, "jettra.replication.backoff.max.ms", "JETTRA_REPLICATION_BACKOFF_MAX_MS", "5000")));
        this.replicationCircuitFailureThreshold = Math.max(1, Integer.parseInt(getPropOrEnv(
            props, "jettra.replication.circuit.failure.threshold", "JETTRA_REPLICATION_CIRCUIT_FAILURE_THRESHOLD", "5")));
        this.replicationCircuitOpenMs = Math.max(100L, Long.parseLong(getPropOrEnv(
            props, "jettra.replication.circuit.open.ms", "JETTRA_REPLICATION_CIRCUIT_OPEN_MS", "3000")));

        // Resolver pares del clúster con IPs y puertos configurados
        List<ClusterNode> peersList = new ArrayList<>();
        boolean hasExplicitPeersEnv = (this.clusterPeers != null && !this.clusterPeers.isBlank());
        if (hasExplicitPeersEnv) {
            for (String entry : this.clusterPeers.split(",")) {
                String[] p = entry.trim().split(":");
                if (p.length >= 3) {
                    String id = p[0].trim();
                    String host = p[1].trim();
                    int port = Integer.parseInt(p[2].trim());
                    ClusterNode.Role role = (p.length >= 4 && "PRIMARY".equalsIgnoreCase(p[3].trim())) 
                        ? ClusterNode.Role.PRIMARY : ClusterNode.Role.SECONDARY;
                    peersList.add(new ClusterNode(id, host, port, role));
                }
            }
        } else if (!clusterNodes.isEmpty()) {
            for (JettraConfigValidator.ClusterNodeInfo node : clusterNodes) {
                if (!node.id().equalsIgnoreCase(this.nodeId) && (nodeNum == null || !nodeNum.equals(node.nodeNumber()))) {
                    ClusterNode.Role peerRole = "PRIMARY".equalsIgnoreCase(node.role()) 
                        ? ClusterNode.Role.PRIMARY : ClusterNode.Role.SECONDARY;
                    ClusterNode peer = new ClusterNode(node.id(), node.ip(), node.grpcPort(), peerRole);
                    String persistedStatus = this.clusterNodeStatuses.get(node.id().toLowerCase(java.util.Locale.ROOT));
                    if ("STOPPED".equalsIgnoreCase(persistedStatus)) {
                        peer.stop();
                    }
                    peersList.add(peer);
                }
            }
        }
        boolean allowStandby = !"false".equalsIgnoreCase(getPropOrEnv(
            props, "jettra.cluster.standby.enabled", "JETTRA_CLUSTER_STANDBY_ENABLED", "true"));
        this.standbyMode = allowStandby && this.clusterMultinodeActive && clusterNodes.isEmpty()
            && !hasExplicitPeersEnv && this.nodeRole != ClusterNode.Role.PRIMARY;
        this.parsedPeers = Collections.unmodifiableList(peersList);
    }

    public static JettraStoreConfig load() {
        JettraConfigValidator.ensureConfigFilesExist();

        Path configPath = JettraConfigValidator.locateMicroProfileConfigFile();
        Properties configProps = JettraConfigValidator.loadProperties(configPath, 
            "/META-INF/microprofile-config.properties", "/microprofile-config.properties", "/jettraserver.config");

        Path stateFile = JettraConfigValidator.resolveClusterStateFile(configProps);
        String configuredRole = getPropOrEnv(configProps,
            new String[]{"cluster.node.role", "jettra.node.role", "jettra.cluster.node.role", "node.role"},
            new String[]{"CLUSTER_NODE_ROLE", "JETTRA_NODE_ROLE", "JETTRA_CLUSTER_NODE_ROLE"},
            "PRIMARY");
        boolean isPrimaryRole = "PRIMARY".equalsIgnoreCase(configuredRole);
        Path optionalSeed = isPrimaryRole
            ? JettraConfigValidator.locatePrimarySeedFile(configPath, stateFile != null ? stateFile.getParent() : null)
            : null;
        Properties stateProps = JettraConfigValidator.seedOrLoadClusterState(stateFile, optionalSeed);
        if (stateProps == null && isPrimaryRole) {
            stateProps = JettraConfigValidator.seedClusterStateFromClasspathIfApplicable(stateFile, configPath, configProps);
        }
        if (stateProps == null && isPrimaryRole) {
            stateProps = JettraConfigValidator.bootstrapInitialPrimaryOrPeersState(stateFile, configProps);
        }

        Properties effectiveTopologyProps = stateProps != null ? stateProps : new Properties();
        return new JettraStoreConfig(configProps, effectiveTopologyProps, configProps);
    }

    public String getConfiguredStoragePath() { return rawConfiguredPath; }
    public String getStoragePath() { return storagePath; }

    /**
     * Verifica de forma idempotente que existan y sean accesibles tanto {@code jettra.storage.path}
     * como el directorio de estado del clúster ({@code <jettra.storage.path>/jettra-cluster/state} por RF-90
     * o el override explícito), creándolos automáticamente con {@code Files.createDirectories}.
     */
    public final void ensureStorageDirectoriesExist() {
        if (this.storagePath != null && !this.storagePath.isBlank()) {
            Path dir;
            try {
                dir = Path.of(this.storagePath);
            } catch (java.nio.file.InvalidPathException ex) {
                throw new JettraConfigurationException(
                    "Ruta inválida en 'jettra.storage.path' ('" + this.storagePath + "'): " + ex.getMessage(), ex);
            }
            JettraConfigValidator.ensureDirectoryReady(dir, "jettra.storage.path");
            if (!this.clusterStateDirExplicit) {
                Path derivedStateDir = JettraConfigValidator.resolveClusterStateDirFromStoragePath(dir);
                JettraConfigValidator.ensureDirectoryReady(
                    derivedStateDir, "jettra.storage.path/" + JettraConfigValidator.CLUSTER_STATE_RELATIVE_SUBDIR);
            }
        }
        if (this.clusterStateConfigDir != null && !this.clusterStateConfigDir.isBlank()) {
            Path stateDir;
            try {
                stateDir = Path.of(this.clusterStateConfigDir);
            } catch (java.nio.file.InvalidPathException ex) {
                throw new JettraConfigurationException(
                    "Ruta inválida en 'jettra.cluster_state_config_dir' ('" + this.clusterStateConfigDir + "'): " + ex.getMessage(), ex);
            }
            JettraConfigValidator.ensureDirectoryReady(
                stateDir,
                this.clusterStateDirExplicit
                    ? "jettra.cluster_state_config_dir"
                    : "jettra.storage.path/" + JettraConfigValidator.CLUSTER_STATE_RELATIVE_SUBDIR);
        }
    }
    public int getMemTableSizeMb() { return memTableSizeMb; }
    public int getRamGlobalLimitMb() { return ramGlobalLimitMb; }
    public boolean isOffHeapDirect() { return offHeapDirect; }
    public String getFileExtension() { return fileExtension; }
    public StorageMode getStorageMode() { return storageMode; }
    public int getRingSaturationThresholdPercent() { return ringSaturationThresholdPercent; }
    public int getRingReleaseTargetPercent() { return ringReleaseTargetPercent; }
    public boolean isJettraPoliceActive() { return jettraPoliceActive; }
    public long getJettraPoliceIntervalMs() { return jettraPoliceIntervalMs; }
    public boolean isJmhMetricsActive() { return jmhMetricsActive; }
    public String getJwtAlgorithm() { return jwtAlgorithm; }
    public long getJwtExpirationSeconds() { return jwtExpirationSeconds; }
    public String getDefaultAdminUsername() { return defaultAdminUsername; }
    public String getDefaultAdminPassword() { return defaultAdminPassword; }
    public int getGrpcPort() { return grpcPort; }
    public int getRestPort() { return restPort; }
    public String getNodeIp() { return nodeIp; }

    public int getIndexInitialCapacity() { return indexInitialCapacity; }
    public int getIndexMaxInMemoryKeys() { return indexMaxInMemoryKeys; }
    public boolean isIndexCompactStorage() { return indexCompactStorage; }
    public String getIndexStoragePath() { return indexStoragePath; }
    public int getAutoFlushBatchSize() { return autoFlushBatchSize; }
    public int getQueryDefaultLimit() { return queryDefaultLimit; }
    public int getQueryMaxLimit() { return queryMaxLimit; }
    public int getQueryPageSize() { return queryPageSize; }

    // RF-66: Getters de configuración de replicación PRIMARY -> SECONDARY
    public int getReplicationBatchMaxSize() { return replicationBatchMaxSize; }
    public int getReplicationBatchMaxBytes() { return replicationBatchMaxBytes; }
    public long getReplicationBatchFlushMs() { return replicationBatchFlushMs; }
    public int getReplicationMaxInflightBatches() { return replicationMaxInflightBatches; }
    public int getReplicationQueueCapacity() { return replicationQueueCapacity; }
    public boolean isReplicationCompressionEnabled() { return replicationCompressionEnabled; }
    public int getReplicationCompressionThresholdBytes() { return replicationCompressionThresholdBytes; }
    public io.jettra.store.cluster.ReplicationDurabilityMode getReplicationDurabilityMode() { return replicationDurabilityMode; }
    public int getReplicationLogWindowSize() { return replicationLogWindowSize; }
    public int getReplicationCheckpointInterval() { return replicationCheckpointInterval; }
    public String getReplicationAuthSecret() { return replicationAuthSecret; }
    public boolean isReplicationTlsEnabled() { return replicationTlsEnabled; }
    public String getReplicationTlsKeystorePath() { return replicationTlsKeystorePath; }
    public String getReplicationTlsKeystorePassword() { return replicationTlsKeystorePassword; }
    public String getReplicationTlsTruststorePath() { return replicationTlsTruststorePath; }
    public String getReplicationTlsTruststorePassword() { return replicationTlsTruststorePassword; }
    public boolean isReplicationTlsClientAuth() { return replicationTlsClientAuth; }
    public long getReplicationBackoffInitialMs() { return replicationBackoffInitialMs; }
    public long getReplicationBackoffMaxMs() { return replicationBackoffMaxMs; }
    public int getReplicationCircuitFailureThreshold() { return replicationCircuitFailureThreshold; }
    public long getReplicationCircuitOpenMs() { return replicationCircuitOpenMs; }

    public boolean isClusterMultinodeActive() { return clusterMultinodeActive; }
    public String getClusterMultinodeActive() { return clusterMultinodeActive ? "on" : "off"; }
    public boolean isSamplesAutoload() { return samplesAutoload; }

    public String getNodeId() { return nodeId; }
    public ClusterNode.Role getNodeRole() { return nodeRole; }
    public void setNodeRole(ClusterNode.Role role) { this.nodeRole = role; }
    public String getClusterPeers() { return clusterPeers; }

    public List<ClusterNode> getParsedPeers() {
        return parsedPeers;
    }

    public List<JettraConfigValidator.ClusterNodeInfo> getAllClusterNodes() {
        return allClusterNodes;
    }

    public String getClusterStateConfigDir() { return clusterStateConfigDir; }
    public Path getClusterStateFile() { return clusterStateFile; }
    public boolean isClusterStateDirExplicit() { return clusterStateDirExplicit; }
    public boolean isStandbyMode() { return standbyMode; }
    public void setStandbyMode(boolean standbyMode) { this.standbyMode = standbyMode; }
    public long getClusterStateVersion() { return clusterStateVersion; }
    public void setClusterStateVersion(long clusterStateVersion) { this.clusterStateVersion = clusterStateVersion; }
    public java.util.Map<String, String> getClusterNodeStatuses() { return clusterNodeStatuses; }
    public synchronized void updateRuntimeTopology(
            List<JettraConfigValidator.ClusterNodeInfo> nodes,
            java.util.Map<String, String> statuses,
            long version) {
        if (nodes != null) {
            this.allClusterNodes = Collections.unmodifiableList(new ArrayList<>(nodes));
            List<ClusterNode> updated = new ArrayList<>();
            for (var n : nodes) {
                if (!n.id().equalsIgnoreCase(this.nodeId)) {
                    ClusterNode.Role r = "PRIMARY".equalsIgnoreCase(n.role()) ? ClusterNode.Role.PRIMARY : ClusterNode.Role.SECONDARY;
                    ClusterNode p = new ClusterNode(n.id(), n.ip(), n.grpcPort(), r);
                    if (statuses != null && "STOPPED".equalsIgnoreCase(statuses.get(n.id().toLowerCase(java.util.Locale.ROOT)))) {
                        p.stop();
                    }
                    updated.add(p);
                }
            }
            this.parsedPeers = Collections.unmodifiableList(updated);
        }
        if (statuses != null) {
            this.clusterNodeStatuses.clear();
            this.clusterNodeStatuses.putAll(statuses);
        }
        if (version > 0) {
            this.clusterStateVersion = version;
        }
    }
}
