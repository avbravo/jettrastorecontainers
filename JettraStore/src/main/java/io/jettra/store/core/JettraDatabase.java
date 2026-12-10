package io.jettra.store.core;

import io.jettra.json.JettraJson;
import io.jettra.json.JsonObject;
import io.jettra.json.JsonArray;
import io.jettra.store.cluster.ClusterNode;
import io.jettra.store.cluster.DynamicRingEngine;
import io.jettra.store.engine.index.JettraIndexManager;
import io.jettra.store.engine.models.*;
import io.jettra.store.engine.panama.NativeMemTable;
import io.jettra.store.police.JettraPolice;
import io.jettra.store.sample.JettraStoreSamples;
import com.jettra.memory.api.JettraMemoryConfig;
import com.jettra.memory.api.JettraMemoryEngine;
import com.jettra.memory.engine.StorageMetrics;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.Reader;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import io.jettra.store.offheap.JettraTransactionContext;
import io.jettra.store.offheap.OffHeapPageBuffer;
import io.jettra.store.offheap.OffHeapPageManager;
import io.jettra.store.offheap.OffHeapSlottedMap;

public final class JettraDatabase implements AutoCloseable {
    private final String databaseName;
    private final JettraStoreConfig config;
    private final NativeMemTable memTable;
    private final JettraIndexManager indexManager;
    private final DynamicRingEngine ringEngine;
    private final AtomicBoolean distributedRingActive = new AtomicBoolean(false);
    private volatile JettraMemoryEngine memoryEngine;
    private volatile OffHeapSlottedMap offHeapDatabaseStore;
    private volatile OffHeapPageManager offHeapPageManager;
    private volatile boolean offHeapPageManagerInitialized = false;
    private static final Set<String> WARNED_OFFHEAP_FALLBACKS = ConcurrentHashMap.newKeySet();
    private volatile StorageMode storageMode;
    private volatile long remoteMemTableUsedBytes = 0L;
    private volatile int bucketPageMaxRecords = JettraBucketPageStore.DEFAULT_MAX_RECORDS_PER_PAGE;
    private volatile int bucketPageMaxBytes = JettraBucketPageStore.DEFAULT_MAX_PAGE_BYTES;
    private final Map<String, JettraBucketPageStore.BucketPageStats> remoteBucketPageStats = new ConcurrentHashMap<>();

    private final Map<String, DocumentEngine> documentEngines = new ConcurrentHashMap<>();
    private final Map<String, VectorEngine> vectorEngines = new ConcurrentHashMap<>();
    private final Map<String, GraphEngine> graphEngines = new ConcurrentHashMap<>();
    private final Map<String, TimeSeriesEngine> timeSeriesEngines = new ConcurrentHashMap<>();
    private final Map<String, KeyValueEngine> keyValueEngines = new ConcurrentHashMap<>();
    private final Map<String, GeospatialEngine> geospatialEngines = new ConcurrentHashMap<>();
    private final Map<String, ColumnarEngine> columnarEngines = new ConcurrentHashMap<>();
    private final Map<String, io.jettra.store.engine.models.RecordsEngine<?>> recordsEngines = new ConcurrentHashMap<>();
    private final Map<String, JettraBucketSchema.BucketMetadata> bucketSchemas = new ConcurrentHashMap<>();

    public JettraDatabase(String databaseName, JettraStoreConfig config) {
        this(databaseName, config, null);
    }

    public JettraDatabase(String databaseName, JettraStoreConfig config, DynamicRingEngine ringEngine) {
        this.databaseName = databaseName;
        this.config = config != null ? config : JettraStoreConfig.load();
        this.indexManager = new JettraIndexManager(databaseName, this.config);
        long memTableBytes = this.config.getMemTableSizeMb() * 1024L * 1024L;
        this.memTable = new NativeMemTable(memTableBytes);
        this.ringEngine = (ringEngine != null) ? ringEngine : new DynamicRingEngine(this.config.getNodeId(), 
            this.config.getRingSaturationThresholdPercent() / 100.0, 
            this.config.getRingReleaseTargetPercent() / 100.0,
            this.config.isClusterMultinodeActive());

        // Los motores auxiliares (JettraMemoryEngine, OffHeapSlottedMap, OffHeapPageManager)
        // se inicializan de forma perezosa (lazy) al primer uso para minimizar el consumo de RAM y threads.
        this.storageMode = (this.config != null && this.config.getStorageMode() != null) ? this.config.getStorageMode() : StorageMode.OFF_HEAP;
        this.indexManager.setDiskPersistenceEnabled(isPersistentDiskMode());

        if (this.config.isClusterMultinodeActive() && this.ringEngine.getPeers().isEmpty()) {
            for (ClusterNode peer : this.config.getParsedPeers()) {
                this.ringEngine.registerPeer(peer);
            }
        }

        // 1. Cargar estado previo de disco si existe
        boolean loaded = loadFromDisk();
        loadBucketsFromDisk();
        loadBucketRecordsFromDiskIfNeeded();
        synchronizeLoadedIndexesWithEngines();

        // 2. No cargar bases de datos de ejemplo automáticamente al ejecutar JettraStore
        // (solo se instalan si se habilita explícitamente -Djettra.samples.autoload=true o JETTRA_SAMPLES_AUTOLOAD=true)
        boolean autoload = (this.config != null && this.config.isSamplesAutoload())
                || Boolean.getBoolean("jettra.samples.autoload")
                || Boolean.parseBoolean(System.getenv("JETTRA_SAMPLES_AUTOLOAD"));
        if (!loaded && getAllBucketNames().isEmpty()
                && autoload
                && JettraStoreSamples.isSampleDatabase(databaseName)) {
            if (!isReadOnlyNode()) {
                JettraStoreSamples.installSample(databaseName, this);
                try {
                    flushMemTable();
                } catch (Exception ignored) {}
            }
        }
    }

    /**
     * Determina si el nodo actual opera en modo de solo lectura (SECONDARY en modo multinodo).
     */
    public boolean isReadOnlyNode() {
        return config != null && config.isClusterMultinodeActive() && config.getNodeRole() == ClusterNode.Role.SECONDARY;
    }

    /**
     * Valida que el nodo actual permita mutaciones (escrituras, actualizaciones, eliminaciones).
     * En nodos SECUNDARIOS se lanza una excepción explícita que bloquea la mutación.
     */
    public void assertWritable() {
        if (isReadOnlyNode()) {
            throw new UnsupportedOperationException(String.format(
                "[READ-ONLY REPLICA] El nodo actual '%s' tiene rol SECUNDARIO (SECONDARY). " +
                "Las operaciones de inserción, actualización y eliminación sólo están permitidas en el nodo PRIMARIO (PRIMARY).",
                config != null ? config.getNodeId() : "secondary"
            ));
        }
    }

    public double getRamSaturationPercentage() {
        Runtime rt = Runtime.getRuntime();
        long used = rt.totalMemory() - rt.freeMemory();
        return ((double) used / (double) rt.maxMemory()) * 100.0;
    }

    public boolean isDistributedRingActive() {
        return distributedRingActive.get();
    }

    public void setDistributedRingActive(boolean active) {
        distributedRingActive.set(active);
    }

    public DynamicRingEngine getRingEngine() {
        return ringEngine;
    }

    public void activateDistributedRingTransition(String reason) {
        if (!this.config.isClusterMultinodeActive()) {
            // Distribución desactivada (cluster.multinode.active=off): operaciones solo locales
            return;
        }
        this.distributedRingActive.set(true);
        double ramPct = getRamSaturationPercentage();
        if (ringEngine != null) {
            ringEngine.evaluateMemorySaturation(ramPct / 100.0, memTable);
        }
        JettraPolice.getInstance().recordAlert("RING_SATURATION_ACTIVATED", 
            String.format("[PREVENTIVO] Base de datos '%s': RAM al %.1f%%. Activada Transición Dinámica a Anillo Distribuido (%s).", 
                databaseName, ramPct, reason));

        if (ringEngine != null) {
            List<ClusterNode> peers = ringEngine.getPeers();
            long offloadBytes = (memTable != null ? memTable.getUsedBytes() : 128L * 1024L * 1024L) / Math.max(1, peers.size());
            for (ClusterNode peer : peers) {
                peer.receiveOffloadedRingPayload("node-01", offloadBytes);
            }
        }

        JettraPolice.getInstance().recordAlert("RING_LOAD_BALANCED", 
            String.format("[BALANCEADO] Particiones de '%s' descargadas a nodos secundarios (node-02, node-03). RAM local normalizada a %.1f%%.", 
                databaseName, (double) config.getRingReleaseTargetPercent()));
    }

    private void onEngineCreated(String engineType, String engineName, byte[] payload) {
        if (config != null && config.isClusterMultinodeActive() && config.getNodeRole() == ClusterNode.Role.PRIMARY) {
            io.jettra.store.JettraStoreServer server = io.jettra.store.JettraStoreServer.getActiveInstance();
            if (server != null) {
                server.replicateCreateEngine(databaseName, engineName, engineType, payload);
            }
            io.jettra.store.cluster.JettraClusterEventBus.getInstance().publish(
                io.jettra.store.cluster.ClusterLiveEvent.TYPE_ENGINE_CREATED,
                config.getNodeId(), "cluster",
                String.format("Motor especializado '%s' [%s] en base '%s' creado y sincronizado en el clúster", engineName, engineType, databaseName),
                "db=" + databaseName + ",engine=" + engineName + ",type=" + engineType
            );
        }
    }

    public DocumentEngine getDocumentEngine(String name) {
        String resolved = resolveExistingEngineName(documentEngines.keySet(), name);
        String effectiveName = resolved != null ? resolved : name;
        boolean isNew = !documentEngines.containsKey(effectiveName);
        DocumentEngine eng = documentEngines.computeIfAbsent(effectiveName, n -> new DocumentEngine(n, this));
        if (isNew) {
            onEngineCreated("DOCUMENT", effectiveName, null);
        }
        return eng;
    }

    /**
     * Resuelve de forma insensible a mayúsculas el nombre canónico de un bucket existente
     * (en motores de documentos o en el catálogo de esquemas) sin crear motores fantasma.
     */
    public String resolveDocumentBucketName(String name) {
        if (name == null || name.isBlank()) {
            return name;
        }
        String clean = name.trim();
        String existing = resolveExistingEngineName(documentEngines.keySet(), clean);
        if (existing != null) {
            return existing;
        }
        JettraBucketSchema.BucketMetadata meta = findBucketMetadata(clean);
        return meta != null ? meta.bucketName() : clean;
    }

    /**
     * Obtiene un {@link DocumentEngine} existente sin instanciar ni registrar un bucket nuevo si no existe.
     */
    public DocumentEngine getDocumentEngineIfPresent(String name) {
        if (name == null || name.isBlank()) {
            return null;
        }
        String existing = resolveExistingEngineName(documentEngines.keySet(), name.trim());
        return existing != null ? documentEngines.get(existing) : null;
    }

    public static String resolveExistingEngineName(Collection<String> names, String requestedName) {
        if (names == null || requestedName == null || requestedName.isBlank()) {
            return null;
        }
        String trimmed = requestedName.trim();
        if (names.contains(trimmed)) {
            return trimmed;
        }
        for (String candidate : names) {
            if (candidate != null && candidate.equalsIgnoreCase(trimmed)) {
                return candidate;
            }
        }
        return null;
    }

    public StreamResponse<Map<String, Object>> streamBucket(String bucketName) {
        DocumentEngine eng = getDocumentEngineIfPresent(bucketName);
        return eng != null ? eng.streamAll() : StreamResponse.empty();
    }

    public StreamResponse<Map<String, Object>> streamBucket(String bucketName, int limit) {
        DocumentEngine eng = getDocumentEngineIfPresent(bucketName);
        return eng != null ? eng.streamAll(limit) : StreamResponse.empty();
    }

    public VectorEngine getVectorEngine(String name, int dimensions) {
        boolean isNew = !vectorEngines.containsKey(name);
        VectorEngine eng = vectorEngines.computeIfAbsent(name, k -> new VectorEngine(k, dimensions));
        if (isNew) {
            byte[] payload = String.valueOf(dimensions).getBytes(java.nio.charset.StandardCharsets.UTF_8);
            onEngineCreated("VECTOR", name, payload);
        }
        return eng;
    }

    public GraphEngine getGraphEngine(String name) {
        boolean isNew = !graphEngines.containsKey(name);
        GraphEngine eng = graphEngines.computeIfAbsent(name, GraphEngine::new);
        if (isNew) {
            onEngineCreated("GRAPH", name, null);
        }
        return eng;
    }

    public TimeSeriesEngine getTimeSeriesEngine(String name) {
        boolean isNew = !timeSeriesEngines.containsKey(name);
        TimeSeriesEngine eng = timeSeriesEngines.computeIfAbsent(name, TimeSeriesEngine::new);
        if (isNew) {
            onEngineCreated("TIMESERIES", name, null);
        }
        return eng;
    }

    public KeyValueEngine getKeyValueEngine(String name) {
        boolean isNew = !keyValueEngines.containsKey(name);
        KeyValueEngine eng = keyValueEngines.computeIfAbsent(name, k -> new KeyValueEngine(k, this));
        if (isNew) {
            onEngineCreated("KEY_VALUE", name, null);
        }
        return eng;
    }

    public void onDocumentInsert(String bucketName, String id, Map<String, Object> doc) {
        if (indexManager != null) {
            indexManager.onDocumentInsert(bucketName, id, doc);
        }
        flushPersistentStorage();
        if (config != null && config.isClusterMultinodeActive() && config.getNodeRole() == ClusterNode.Role.PRIMARY) {
            io.jettra.store.JettraStoreServer server = io.jettra.store.JettraStoreServer.getActiveInstance();
            if (server != null) {
                byte[] jsonBytes = new io.jettra.json.JettraJson().toJson(doc).getBytes(java.nio.charset.StandardCharsets.UTF_8);
                server.replicatePutDocument(databaseName, bucketName, id, jsonBytes);
            }
            io.jettra.store.cluster.JettraClusterEventBus.getInstance().publish(
                io.jettra.store.cluster.ClusterLiveEvent.TYPE_DOCUMENT_REPLICATED,
                config.getNodeId(), "cluster",
                String.format("Documento '%s' en bucket '%s' de base '%s' replicado a nodos secundarios", id, bucketName, databaseName),
                "db=" + databaseName + ",bucket=" + bucketName + ",id=" + id
            );
        }
    }

    public void onDocumentDelete(String bucketName, String id) {
        if (indexManager != null) {
            indexManager.onDocumentDelete(bucketName, id, null);
        }
        flushPersistentStorage();
        if (config != null && config.isClusterMultinodeActive() && config.getNodeRole() == ClusterNode.Role.PRIMARY) {
            io.jettra.store.JettraStoreServer server = io.jettra.store.JettraStoreServer.getActiveInstance();
            if (server != null) {
                server.replicateDeleteDocument(databaseName, bucketName, id);
            }
            io.jettra.store.cluster.JettraClusterEventBus.getInstance().publish(
                io.jettra.store.cluster.ClusterLiveEvent.TYPE_DOCUMENT_DELETED,
                config.getNodeId(), "cluster",
                String.format("Documento '%s' en bucket '%s' de base '%s' eliminado y propagado al clúster", id, bucketName, databaseName),
                "db=" + databaseName + ",bucket=" + bucketName + ",id=" + id
            );
        }
    }

    public void onKeyValuePut(String namespace, String key, byte[] value) {
        flushPersistentStorage();
        if (config != null && config.isClusterMultinodeActive() && config.getNodeRole() == ClusterNode.Role.PRIMARY) {
            io.jettra.store.JettraStoreServer server = io.jettra.store.JettraStoreServer.getActiveInstance();
            if (server != null) {
                server.replicatePutRecord(databaseName, namespace, key, value);
            }
            io.jettra.store.cluster.JettraClusterEventBus.getInstance().publish(
                io.jettra.store.cluster.ClusterLiveEvent.TYPE_RECORD_REPLICATED,
                config.getNodeId(), "cluster",
                String.format("Registro KV '%s' en '%s' de base '%s' replicado a nodos secundarios", key, namespace, databaseName),
                "db=" + databaseName + ",ns=" + namespace + ",key=" + key
            );
        }
    }

    public void onKeyValueDelete(String namespace, String key) {
        flushPersistentStorage();
        if (config != null && config.isClusterMultinodeActive() && config.getNodeRole() == ClusterNode.Role.PRIMARY) {
            io.jettra.store.JettraStoreServer server = io.jettra.store.JettraStoreServer.getActiveInstance();
            if (server != null) {
                server.replicateDeleteRecord(databaseName, namespace, key);
            }
        }
    }

    public GeospatialEngine getGeospatialEngine(String name) {
        boolean isNew = !geospatialEngines.containsKey(name);
        GeospatialEngine eng = geospatialEngines.computeIfAbsent(name, GeospatialEngine::new);
        if (isNew) {
            onEngineCreated("GEOSPATIAL", name, null);
        }
        return eng;
    }

    public ColumnarEngine getColumnarEngine(String name) {
        boolean isNew = !columnarEngines.containsKey(name);
        ColumnarEngine eng = columnarEngines.computeIfAbsent(name, ColumnarEngine::new);
        if (isNew) {
            onEngineCreated("COLUMNAR", name, null);
        }
        return eng;
    }

    @SuppressWarnings("unchecked")
    public <T extends Record> io.jettra.store.engine.models.RecordsEngine<T> getRecordsEngine(String name, Class<T> recordClass) {
        boolean isNew = !recordsEngines.containsKey(name);
        var eng = (io.jettra.store.engine.models.RecordsEngine<T>) recordsEngines.computeIfAbsent(name, k -> new io.jettra.store.engine.models.RecordsEngine<>(name, recordClass));
        if (isNew) {
            byte[] payload = recordClass != null ? recordClass.getName().getBytes(java.nio.charset.StandardCharsets.UTF_8) : null;
            onEngineCreated("RECORDS", name, payload);
        }
        return eng;
    }

    public io.jettra.store.engine.models.RecordsEngine<?> getRecordsEngine(String name) {
        return recordsEngines.get(name);
    }

    public java.util.Set<String> getRecordsEngineNames() {
        return java.util.Collections.unmodifiableSet(recordsEngines.keySet());
    }

    public void ensureEngineInternal(String engineType, String engineName, byte[] payload) {
        if (engineType == null || engineName == null) return;
        switch (engineType.toUpperCase()) {
            case "DOCUMENT" -> documentEngines.computeIfAbsent(engineName, n -> new DocumentEngine(n, this));
            case "KEY_VALUE" -> keyValueEngines.computeIfAbsent(engineName, k -> new KeyValueEngine(k, this));
            case "VECTOR" -> {
                int dims = 128;
                if (payload != null && payload.length > 0) {
                    try {
                        dims = Integer.parseInt(new String(payload, java.nio.charset.StandardCharsets.UTF_8).trim());
                    } catch (Exception ignored) {}
                }
                final int finalDims = dims;
                vectorEngines.computeIfAbsent(engineName, k -> new VectorEngine(k, finalDims));
            }
            case "GRAPH" -> graphEngines.computeIfAbsent(engineName, GraphEngine::new);
            case "TIMESERIES" -> timeSeriesEngines.computeIfAbsent(engineName, TimeSeriesEngine::new);
            case "GEOSPATIAL" -> geospatialEngines.computeIfAbsent(engineName, GeospatialEngine::new);
            case "COLUMNAR" -> columnarEngines.computeIfAbsent(engineName, ColumnarEngine::new);
            case "RECORDS" -> {
                Class<?> rClass = Record.class;
                if (payload != null && payload.length > 0) {
                    try {
                        String clsName = new String(payload, java.nio.charset.StandardCharsets.UTF_8).trim();
                        rClass = Class.forName(clsName);
                    } catch (Exception ignored) {}
                }
                final Class<?> finalClass = rClass;
                recordsEngines.computeIfAbsent(engineName, k -> (io.jettra.store.engine.models.RecordsEngine) new io.jettra.store.engine.models.RecordsEngine(engineName, finalClass));
            }
            default -> documentEngines.computeIfAbsent(engineName, n -> new DocumentEngine(n, this));
        }
    }

    public boolean isPersistentDiskMode() {
        return !getStorageMode().isJvmRam();
    }

    public Path getDatabaseDirectory() {
        return Path.of(config.getStoragePath(), databaseName);
    }

    public void flushPersistentStorage() {
        if (!isPersistentDiskMode()) {
            return;
        }
        try {
            if (getStorageMode().isDiskMemory()) {
                JettraMemoryEngine me = this.memoryEngine;
                if (me != null) {
                    me.flush();
                }
            } else if (getStorageMode().isOffHeap()) {
                OffHeapPageManager pm = this.offHeapPageManager;
                if (pm != null) {
                    pm.flushAll();
                }
            }
        } catch (Exception ignored) {}
        saveToDisk();
    }

    public void flushMemTable() throws IOException {
        if (!isPersistentDiskMode()) {
            return;
        }
        Path dbDir = getDatabaseDirectory();
        Files.createDirectories(dbDir);
        Path target = Path.of(config.getStoragePath(), databaseName + "_sstable" + config.getFileExtension());
        if (target.getParent() != null) {
            Files.createDirectories(target.getParent());
        }
        memTable.flushToJettraFile(target);
        Path dbSstable = dbDir.resolve(databaseName + "_sstable" + config.getFileExtension());
        memTable.flushToJettraFile(dbSstable);
        saveToDisk();
    }

    public static Path resolveMetaFile(String dbName, JettraStoreConfig config) {
        if (dbName == null) return null;
        if (config != null && config.getStoragePath() != null) {
            Path inDbDir = Path.of(config.getStoragePath(), dbName, dbName + "_meta.json");
            if (Files.exists(inDbDir)) return inDbDir;
            Path p = Path.of(config.getStoragePath(), dbName + "_meta.json");
            if (Files.exists(p)) return p;
        }
        if (config != null && config.getConfiguredStoragePath() != null) {
            Path inDbDir = Path.of(config.getConfiguredStoragePath(), dbName, dbName + "_meta.json");
            if (Files.exists(inDbDir)) return inDbDir;
            Path p = Path.of(config.getConfiguredStoragePath(), dbName + "_meta.json");
            if (Files.exists(p)) return p;
        }
        Path p = Path.of("./data/jettra", dbName + "_meta.json");
        if (Files.exists(p)) return p;
        p = Path.of("data/jettra", dbName + "_meta.json");
        if (Files.exists(p)) return p;
        p = Path.of("../data/jettra", dbName + "_meta.json");
        if (Files.exists(p)) return p;
        p = Path.of(System.getProperty("user.home") + "/jettra/data", dbName + "_meta.json");
        if (Files.exists(p)) return p;
        return null;
    }

    public static int getLightweightBucketCount(String databaseName, JettraStoreConfig config) {
        if (databaseName == null) return 0;
        Path metaFile = resolveMetaFile(databaseName, config);
        if (metaFile == null || !Files.exists(metaFile)) {
            boolean autoload = (config != null && config.isSamplesAutoload())
                    || Boolean.getBoolean("jettra.samples.autoload")
                    || Boolean.parseBoolean(System.getenv("JETTRA_SAMPLES_AUTOLOAD"));
            if (autoload && JettraStoreSamples.isSampleDatabase(databaseName)) {
                return JettraStoreSamples.getSampleBucketCount(databaseName);
            }
            return 0;
        }

        try (FileChannel channel = FileChannel.open(metaFile, StandardOpenOption.READ);
             Arena arena = Arena.ofShared()) {
            long size = channel.size();
            MemorySegment segment = channel.map(FileChannel.MapMode.READ_ONLY, 0, size, arena);
            PanamaOffHeapScanner s = new PanamaOffHeapScanner(segment, size);
            s.skipWhitespace();
            if (s.peek() == '{') s.read();
            Set<String> buckets = new HashSet<>();
            while (s.hasMore() && s.peek() != '}') {
                s.skipWhitespaceAndSeparators();
                String key = s.readQuotedString();
                if (key == null) break;
                s.skipWhitespaceAndSeparators();
                if ("buckets".equals(key) || "collections".equals(key)) {
                    s.skipWhitespace();
                    if (s.peek() == '[') {
                        s.read();
                        while (s.hasMore() && s.peek() != ']') {
                            s.skipWhitespaceAndSeparators();
                            String bucketName = s.readQuotedString();
                            if (bucketName != null) buckets.add(bucketName);
                        }
                        return buckets.size();
                    }
                } else if ("documentEngines".equals(key) || "keyValueEngines".equals(key) ||
                           "timeSeriesEngines".equals(key) || "geospatialEngines".equals(key) ||
                           "vectorEngines".equals(key) || "graphEngines".equals(key) ||
                           "columnarEngines".equals(key) || "recordsEngines".equals(key)) {
                    s.skipWhitespace();
                    if (s.peek() == '{') {
                        s.read();
                        while (s.hasMore() && s.peek() != '}') {
                            s.skipWhitespaceAndSeparators();
                            String itemKey = s.readQuotedString();
                            if (itemKey == null) break;
                            buckets.add(itemKey);
                            s.skipValue();
                        }
                        s.skipWhitespace();
                        if (s.peek() == '}') s.read();
                    } else {
                        s.skipValue();
                    }
                } else {
                    s.skipValue();
                }
            }
            return buckets.size();
        } catch (Exception e) {
            return 0;
        }
    }

    public synchronized boolean saveToDisk() {
        if (!isPersistentDiskMode()) {
            return false;
        }
        Path rootDir = Path.of(config.getStoragePath());
        Path dbDir = getDatabaseDirectory();
        Path metaFile = rootDir.resolve(databaseName + "_meta.json");
        Path dbMetaFile = dbDir.resolve(databaseName + "_meta.json");
        try {
            Files.createDirectories(rootDir);
            Files.createDirectories(dbDir);
            byte[] metaBytes = serializeMetadataBytes();
            Files.write(metaFile, metaBytes, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE);
            Files.write(dbMetaFile, metaBytes, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE);

            if (getStorageMode().isDiskMemory()) {
                JettraMemoryEngine me = getMemoryEngine();
                if (me != null) {
                    me.flush();
                }
            } else if (getStorageMode().isOffHeap()) {
                OffHeapPageManager pm = getOffHeapPageManager();
                if (pm != null) {
                    pm.flushAll();
                }
            }
            saveBucketRecordsToDisk(dbDir);
            saveBucketsToDisk();
            if (indexManager != null) {
                indexManager.saveIndexesAndSequencesToDisk();
            }
            return true;
        } catch (IOException e) {
            return false;
        }
    }

    public void setBucketPageLayout(int maxRecordsPerPage, int maxPageBytes) {
        this.bucketPageMaxRecords = Math.max(1, maxRecordsPerPage);
        this.bucketPageMaxBytes = Math.max(1024, maxPageBytes);
    }

    private void saveBucketRecordsToDisk(Path dbDir) {
        try {
            Path bucketsDir = dbDir.resolve("buckets");
            Files.createDirectories(bucketsDir);
            JettraJson json = new JettraJson();

            // 1. Asegurar directorio de cada bucket registrado
            for (String bName : getAllBucketNames()) {
                JettraBucketPageStore.ensureBucketDirectory(dbDir, bName);
            }

            // 2. Persistir registros agrupados en páginas binarias .jettra por directorio de bucket
            for (var entry : documentEngines.entrySet()) {
                String bucket = entry.getKey();
                String safeName = sanitizeFileSegment(bucket);
                var docEng = entry.getValue();
                List<JettraBucketPageStore.PageEntry> pageEntries = JettraBucketPageStore.encodeDocumentEntries(docEng, json);
                JettraBucketSchema.BucketMetadata meta = findBucketMetadata(bucket);
                String declaredEngine = meta != null ? meta.engineType() : "DOCUMENT";
                if (!pageEntries.isEmpty() || "DOCUMENT".equalsIgnoreCase(declaredEngine) || "OBJECT".equalsIgnoreCase(declaredEngine) || "RELATIONAL".equalsIgnoreCase(declaredEngine)) {
                    JettraBucketPageStore.writeBucketPages(
                            dbDir, bucket, declaredEngine, pageEntries, bucketPageMaxRecords, bucketPageMaxBytes);
                }

                StringBuilder sb = new StringBuilder("[\n");
                boolean first = true;
                for (var doc : docEng.findAll()) {
                    if (!first) sb.append(",\n");
                    first = false;
                    sb.append("  ").append(json.toJson(doc));
                }
                sb.append("\n]\n");
                Files.writeString(bucketsDir.resolve(safeName + ".json"), sb.toString(), StandardCharsets.UTF_8,
                        StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE);
            }
            for (var entry : keyValueEngines.entrySet()) {
                String bucket = entry.getKey();
                String safeName = sanitizeFileSegment(bucket);
                var kvEng = entry.getValue();
                List<JettraBucketPageStore.PageEntry> kvEntries = JettraBucketPageStore.encodeKeyValueEntries(kvEng);
                DocumentEngine docShadow = getDocumentEngineIfPresent(bucket);
                if (!kvEntries.isEmpty() || docShadow == null || docShadow.isEmpty()) {
                    JettraBucketPageStore.writeBucketPages(
                            dbDir, bucket, "KEY_VALUE", kvEntries, bucketPageMaxRecords, bucketPageMaxBytes);
                }

                StringBuilder sb = new StringBuilder("{\n");
                boolean first = true;
                for (var pair : kvEng.getAll().entrySet()) {
                    if (!first) sb.append(",\n");
                    first = false;
                    String b64 = Base64.getEncoder().encodeToString(pair.getValue());
                    sb.append("  \"").append(JettraJson.escapeString(pair.getKey())).append("\": \"").append(b64).append("\"");
                }
                sb.append("\n}\n");
                Files.writeString(bucketsDir.resolve(safeName + "_kv.json"), sb.toString(), StandardCharsets.UTF_8,
                        StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE);
            }
            for (var entry : vectorEngines.entrySet()) {
                var vEntries = JettraBucketPageStore.encodeVectorEntries(entry.getValue());
                DocumentEngine docShadow = getDocumentEngineIfPresent(entry.getKey());
                if (!vEntries.isEmpty() || docShadow == null || docShadow.isEmpty()) {
                    JettraBucketPageStore.writeBucketPages(
                            dbDir, entry.getKey(), "VECTOR", vEntries, bucketPageMaxRecords, bucketPageMaxBytes);
                }
            }
            for (var entry : graphEngines.entrySet()) {
                var gEntries = JettraBucketPageStore.encodeGraphEntries(entry.getValue(), json);
                DocumentEngine docShadow = getDocumentEngineIfPresent(entry.getKey());
                if (!gEntries.isEmpty() || docShadow == null || docShadow.isEmpty()) {
                    JettraBucketPageStore.writeBucketPages(
                            dbDir, entry.getKey(), "GRAPH", gEntries, bucketPageMaxRecords, bucketPageMaxBytes);
                }
            }
            for (var entry : timeSeriesEngines.entrySet()) {
                var tsEntries = JettraBucketPageStore.encodeTimeSeriesEntries(entry.getValue());
                DocumentEngine docShadow = getDocumentEngineIfPresent(entry.getKey());
                if (!tsEntries.isEmpty() || docShadow == null || docShadow.isEmpty()) {
                    JettraBucketPageStore.writeBucketPages(
                            dbDir, entry.getKey(), "TIMESERIES", tsEntries, bucketPageMaxRecords, bucketPageMaxBytes);
                }
            }
            for (var entry : geospatialEngines.entrySet()) {
                var geoEntries = JettraBucketPageStore.encodeGeospatialEntries(entry.getValue());
                DocumentEngine docShadow = getDocumentEngineIfPresent(entry.getKey());
                if (!geoEntries.isEmpty() || docShadow == null || docShadow.isEmpty()) {
                    JettraBucketPageStore.writeBucketPages(
                            dbDir, entry.getKey(), "GEOSPATIAL", geoEntries, bucketPageMaxRecords, bucketPageMaxBytes);
                }
            }
            for (var entry : columnarEngines.entrySet()) {
                var colEntries = JettraBucketPageStore.encodeColumnarEntries(entry.getValue());
                DocumentEngine docShadow = getDocumentEngineIfPresent(entry.getKey());
                if (!colEntries.isEmpty() || docShadow == null || docShadow.isEmpty()) {
                    JettraBucketPageStore.writeBucketPages(
                            dbDir, entry.getKey(), "COLUMNAR", colEntries, bucketPageMaxRecords, bucketPageMaxBytes);
                }
            }
            for (var entry : recordsEngines.entrySet()) {
                var recEntries = JettraBucketPageStore.encodeRecordsEntries(entry.getValue(), json);
                DocumentEngine docShadow = getDocumentEngineIfPresent(entry.getKey());
                if (!recEntries.isEmpty() || docShadow == null || docShadow.isEmpty()) {
                    JettraBucketPageStore.writeBucketPages(
                            dbDir, entry.getKey(), "JAVA_RECORD", recEntries, bucketPageMaxRecords, bucketPageMaxBytes);
                }
            }
        } catch (Exception ignored) {}
    }

    private static String sanitizeFileSegment(String raw) {
        if (raw == null || raw.isBlank()) return "default";
        return raw.trim().replaceAll("[^a-zA-Z0-9._-]", "_");
    }

    public byte[] serializeMetadataBytes() {
        return serializeMetadataBytes(-1);
    }

    public byte[] serializeSummarySnapshotBytes(int maxRecordsPerBucket) {
        return serializeMetadataBytes(maxRecordsPerBucket);
    }

    private byte[] serializeMetadataBytes(int maxRecordsPerBucket) {
        JettraJson json = new JettraJson();
        java.io.StringWriter writer = new java.io.StringWriter();
        try {
            writer.write("{\n");
            writer.write("  \"databaseName\": \"" + databaseName + "\",\n");
            writer.write("  \"storageMode\": \"" + getStorageMode().getCode() + "\",\n");
            writer.write("  \"savedAt\": " + System.currentTimeMillis() + ",\n");
            writer.write("  \"memTableUsedBytes\": " + getEffectiveMemTableUsedBytes() + ",\n");

            // Metadatos ligeros de buckets al inicio
            List<String> allBuckets = new ArrayList<>(getAllBucketNames());
            writer.write("  \"buckets\": [");
            for (int i = 0; i < allBuckets.size(); i++) {
                writer.write("\"" + JettraJson.escapeString(allBuckets.get(i)) + "\"" + (i < allBuckets.size() - 1 ? ", " : ""));
            }
            writer.write("],\n");

            writer.write("  \"bucketSchemas\": " + JettraBucketSchema.toBucketsCatalogJson(bucketSchemas.values()) + ",\n");

            // 1. Documentos
            writer.write("  \"documentEngines\": {\n");
            boolean firstCol = true;
            for (var entry : documentEngines.entrySet()) {
                if (!firstCol) writer.write(",\n");
                firstCol = false;
                writer.write("    \"" + JettraJson.escapeString(entry.getKey()) + "\": [\n");
                boolean firstDoc = true;
                int docWritten = 0;
                for (var doc : entry.getValue().findAll()) {
                    if (maxRecordsPerBucket > 0 && docWritten >= maxRecordsPerBucket) break;
                    if (!firstDoc) writer.write(",\n");
                    firstDoc = false;
                    writer.write("      " + json.toJson(doc));
                    docWritten++;
                }
                writer.write("\n    ]");
            }
            writer.write("\n  },\n");

            // 2. Key-Value
            writer.write("  \"keyValueEngines\": {\n");
            boolean firstKV = true;
            for (var entry : keyValueEngines.entrySet()) {
                if (!firstKV) writer.write(",\n");
                firstKV = false;
                writer.write("    \"" + JettraJson.escapeString(entry.getKey()) + "\": {\n");
                boolean firstPair = true;
                for (var pair : entry.getValue().getAll().entrySet()) {
                    if (!firstPair) writer.write(",\n");
                    firstPair = false;
                    writer.write("      \"" + JettraJson.escapeString(pair.getKey()) + "\": \"" +
                            JettraJson.escapeString(new String(pair.getValue(), StandardCharsets.UTF_8)) + "\"");
                }
                writer.write("\n    }");
            }
            writer.write("\n  },\n");

            // 3. TimeSeries
            writer.write("  \"timeSeriesEngines\": {\n");
            boolean firstTS = true;
            for (var entry : timeSeriesEngines.entrySet()) {
                if (!firstTS) writer.write(",\n");
                firstTS = false;
                writer.write("    \"" + JettraJson.escapeString(entry.getKey()) + "\": {\n");
                boolean firstP = true;
                for (var p : entry.getValue().getAll().entrySet()) {
                    if (!firstP) writer.write(",\n");
                    firstP = false;
                    writer.write("      \"" + p.getKey() + "\": " + p.getValue());
                }
                writer.write("\n    }");
            }
            writer.write("\n  },\n");

            // 4. Geospatial
            writer.write("  \"geospatialEngines\": {\n");
            boolean firstGeo = true;
            for (var entry : geospatialEngines.entrySet()) {
                if (!firstGeo) writer.write(",\n");
                firstGeo = false;
                writer.write("    \"" + JettraJson.escapeString(entry.getKey()) + "\": [\n");
                boolean firstPt = true;
                for (var p : entry.getValue().getAllPoints().values()) {
                    if (!firstPt) writer.write(",\n");
                    firstPt = false;
                    writer.write("      {\"id\": \"" + JettraJson.escapeString(p.id()) +
                            "\", \"lat\": " + p.latitude() + ", \"lon\": " + p.longitude() + "}");
                }
                writer.write("\n    ]");
            }
            writer.write("\n  },\n");

            // 5. Vectors
            writer.write("  \"vectorEngines\": {\n");
            boolean firstVec = true;
            for (var entry : vectorEngines.entrySet()) {
                if (!firstVec) writer.write(",\n");
                firstVec = false;
                writer.write("    \"" + JettraJson.escapeString(entry.getKey()) + "\": {\n");
                writer.write("      \"dimensions\": " + entry.getValue().getDimensions() + ",\n");
                writer.write("      \"vectors\": {\n");
                boolean firstVData = true;
                for (var pair : entry.getValue().getAllVectors().entrySet()) {
                    if (!firstVData) writer.write(",\n");
                    firstVData = false;
                    writer.write("        \"" + JettraJson.escapeString(pair.getKey()) + "\": [");
                    float[] fa = pair.getValue();
                    for (int idx = 0; idx < fa.length; idx++) {
                        writer.write(String.valueOf(fa[idx]) + (idx < fa.length - 1 ? ", " : ""));
                    }
                    writer.write("]");
                }
                writer.write("\n      }\n    }");
            }
            writer.write("\n  },\n");

            // 6. Graphs
            writer.write("  \"graphEngines\": {\n");
            boolean firstGr = true;
            for (var entry : graphEngines.entrySet()) {
                if (!firstGr) writer.write(",\n");
                firstGr = false;
                writer.write("    \"" + JettraJson.escapeString(entry.getKey()) + "\": {\n");
                writer.write("      \"vertices\": [");
                var verts = new ArrayList<>(entry.getValue().getVertices());
                for (int i = 0; i < verts.size(); i++) {
                    writer.write("\"" + JettraJson.escapeString(verts.get(i)) + "\"" + (i < verts.size() - 1 ? ", " : ""));
                }
                writer.write("],\n      \"edges\": {\n");
                boolean firstEdge = true;
                for (var edgeEntry : entry.getValue().getAllEdges().entrySet()) {
                    if (edgeEntry.getValue() == null || edgeEntry.getValue().isEmpty()) continue;
                    if (!firstEdge) writer.write(",\n");
                    firstEdge = false;
                    writer.write("        \"" + JettraJson.escapeString(edgeEntry.getKey()) + "\": [\n");
                    boolean firstEl = true;
                    for (var edge : edgeEntry.getValue()) {
                        if (!firstEl) writer.write(",\n");
                        firstEl = false;
                        writer.write("          {\"target\": \"" + JettraJson.escapeString(edge.targetVertex()) +
                                "\", \"label\": \"" + JettraJson.escapeString(edge.label()) + "\"}");
                    }
                    writer.write("\n        ]");
                }
                writer.write("\n      }\n    }");
            }
            writer.write("\n  },\n");

            // 7. Columnar
            writer.write("  \"columnarEngines\": {\n");
            boolean firstColm = true;
            for (var entry : columnarEngines.entrySet()) {
                if (!firstColm) writer.write(",\n");
                firstColm = false;
                writer.write("    \"" + JettraJson.escapeString(entry.getKey()) + "\": {\n");
                writer.write("      \"rowCount\": " + entry.getValue().getRowCount() + ",\n");
                writer.write("      \"numericColumns\": {\n");
                boolean firstNum = true;
                for (var nc : entry.getValue().getNumericColumns().entrySet()) {
                    if (!firstNum) writer.write(",\n");
                    firstNum = false;
                    writer.write("        \"" + JettraJson.escapeString(nc.getKey()) + "\": [");
                    var list = nc.getValue();
                    for (int i = 0; i < list.size(); i++) {
                        writer.write(list.get(i).toString() + (i < list.size() - 1 ? ", " : ""));
                    }
                    writer.write("]");
                }
                writer.write("\n      },\n");
                writer.write("      \"textColumns\": {\n");
                boolean firstTxt = true;
                for (var tc : entry.getValue().getTextColumns().entrySet()) {
                    if (!firstTxt) writer.write(",\n");
                    firstTxt = false;
                    writer.write("        \"" + JettraJson.escapeString(tc.getKey()) + "\": [");
                    var list = tc.getValue();
                    for (int i = 0; i < list.size(); i++) {
                        writer.write("\"" + JettraJson.escapeString(list.get(i)) + "\"" + (i < list.size() - 1 ? ", " : ""));
                    }
                    writer.write("]");
                }
                writer.write("\n      }\n    }");
            }
            writer.write("\n  },\n");

            // 8. Java Records
            writer.write("  \"recordsEngines\": {\n");
            boolean firstRecEng = true;
            for (var entry : recordsEngines.entrySet()) {
                if (!firstRecEng) writer.write(",\n");
                firstRecEng = false;
                var recEng = entry.getValue();
                writer.write("    \"" + JettraJson.escapeString(entry.getKey()) + "\": {\n");
                String clsName = recEng.getRecordClass() != null ? recEng.getRecordClass().getName() : "";
                writer.write("      \"recordClass\": \"" + JettraJson.escapeString(clsName) + "\",\n");
                writer.write("      \"records\": {\n");
                boolean firstRec = true;
                for (var recEntry : recEng.getAll().entrySet()) {
                    if (!firstRec) writer.write(",\n");
                    firstRec = false;
                    writer.write("        \"" + JettraJson.escapeString(recEntry.getKey()) + "\": " + json.toJson(recEntry.getValue()));
                }
                writer.write("\n      }\n    }");
            }
            writer.write("\n  },\n");

            // 9. Secondary Indexes
            writer.write("  \"indexes\": [\n");
            boolean firstIdx = true;
            for (var idx : indexManager.listIndexes(null)) {
                if (!firstIdx) writer.write(",\n");
                firstIdx = false;
                writer.write("    {\"name\": \"" + JettraJson.escapeString(idx.name()) + "\", " +
                        "\"bucket\": \"" + JettraJson.escapeString(idx.bucket()) + "\", " +
                        "\"field\": \"" + JettraJson.escapeString(idx.field()) + "\", " +
                        "\"type\": \"" + JettraJson.escapeString(idx.type()) + "\", " +
                        "\"unique\": " + idx.unique() + ", " +
                        "\"entriesCount\": " + idx.entriesCount() + "}");
            }
            writer.write("\n  ],\n");

            // 10. Estadísticas reales de directorios y páginas .jettra por bucket
            writer.write("  \"bucketPageStats\": [\n");
            boolean firstPs = true;
            for (var ps : listBucketPageStats()) {
                if (!firstPs) writer.write(",\n");
                firstPs = false;
                writer.write("    {\"bucketName\": \"" + JettraJson.escapeString(ps.bucketName()) + "\", " +
                        "\"engineType\": \"" + JettraJson.escapeString(ps.engineType()) + "\", " +
                        "\"directoryPath\": \"" + JettraJson.escapeString(ps.directoryPath()) + "\", " +
                        "\"pageCount\": " + ps.pageCount() + ", " +
                        "\"recordCount\": " + ps.recordCount() + ", " +
                        "\"totalPageBytes\": " + ps.totalPageBytes() + ", " +
                        "\"checksumVerified\": " + ps.checksumVerified() + ", " +
                        "\"pageFiles\": [");
                List<String> files = ps.pageFiles();
                for (int i = 0; i < files.size(); i++) {
                    writer.write("\"" + JettraJson.escapeString(files.get(i)) + "\"" + (i < files.size() - 1 ? ", " : ""));
                }
                writer.write("]}");
            }
            writer.write("\n  ]\n");

            writer.write("}\n");
            return writer.toString().getBytes(StandardCharsets.UTF_8);
        } catch (Exception e) {
            return new byte[0];
        }
    }

    public boolean loadFromDisk() {
        Path metaFile = resolveMetaFile(databaseName, config);
        return loadFromDisk(metaFile);
    }

    public synchronized boolean loadFromDisk(Path metaFile) {
        if (metaFile == null || !Files.exists(metaFile)) {
            return false;
        }

        try {
            long fileSize = Files.size(metaFile);
            double currentRam = getRamSaturationPercentage();

            // Supervisión predictiva JettraPolice: si el archivo es masivo (> 50MB) o RAM > 70%
            boolean shouldRing = (fileSize > 50L * 1024L * 1024L) || (currentRam >= 70.0);
            if (shouldRing) {
                activateDistributedRingTransition("DENSIDAD_OFF_HEAP_MASIVA");
            }

            // Usar Scanner Off-Heap de Project Panama si el archivo existe
            boolean loaded = loadUsingPanamaOffHeap(metaFile, shouldRing);
            this.indexManager.setDiskPersistenceEnabled(isPersistentDiskMode());
            if (loaded) {
                synchronizeLoadedIndexesWithEngines();
            }
            return loaded;
        } catch (Throwable e) {
            return false;
        }
    }

    private boolean isHeapCriticallyLow() {
        Runtime rt = Runtime.getRuntime();
        long max = rt.maxMemory();
        long used = rt.totalMemory() - rt.freeMemory();
        long free = max - used;
        if (free < Math.max(64L * 1024L * 1024L, (long) (max * 0.12))) {
            System.gc();
            used = rt.totalMemory() - rt.freeMemory();
            free = max - used;
            return free < Math.max(48L * 1024L * 1024L, (long) (max * 0.10));
        }
        return false;
    }

    private void triggerLowMemoryRingGuard() {
        this.distributedRingActive.set(true);
        activateDistributedRingTransition("DENSIDAD_OFF_HEAP_MASIVA");
        JettraPolice.getInstance().recordAlert("HEAP_EXHAUSTION_PREVENTED",
            String.format("[CENTINELA OFF-HEAP] Base de datos '%s': Prevención activa de OutOfMemoryError activada durante carga masiva.", databaseName));
    }

    /**
     * Carga metadatos, esquemas de buckets, registros e índices directamente desde un arreglo de bytes JSON
     * sin requerir escritura previa en disco (útil para clientes remotos o entornos con storage no escribible).
     */
    public synchronized boolean loadFromSnapshotBytes(byte[] snapshotBytes) {
        if (snapshotBytes == null || snapshotBytes.length == 0) {
            return false;
        }
        try (Arena arena = Arena.ofConfined()) {
            MemorySegment segment = arena.allocateFrom(ValueLayout.JAVA_BYTE, snapshotBytes);
            boolean ok = parseSnapshotSegment(segment, snapshotBytes.length, "memory-snapshot");
            this.indexManager.setDiskPersistenceEnabled(isPersistentDiskMode());
            if (ok) {
                synchronizeLoadedIndexesWithEngines();
            }
            return ok;
        } catch (Throwable e) {
            return false;
        }
    }

    private boolean loadUsingPanamaOffHeap(Path metaFile, boolean ringModeActive) {
        try (FileChannel channel = FileChannel.open(metaFile, StandardOpenOption.READ);
             Arena arena = Arena.ofShared()) {
            long size = channel.size();
            MemorySegment segment = channel.map(FileChannel.MapMode.READ_ONLY, 0, size, arena);
            return parseSnapshotSegment(segment, size, metaFile.toString());
        } catch (OutOfMemoryError oom) {
            triggerLowMemoryRingGuard();
            System.err.printf("[JettraDatabase:%s] Aviso: Límite de Heap alcanzado cargando '%s'. Activado modo Anillo/Off-Heap.%n",
                databaseName, metaFile);
            return true;
        } catch (Exception e) {
            System.err.printf("[JettraDatabase:%s] Error cargando metadatos y registros desde '%s': %s%n",
                databaseName, metaFile, e.getMessage());
            return false;
        }
    }

    private boolean parseSnapshotSegment(MemorySegment segment, long size, String sourceLabel) {
        JettraJson json = new JettraJson();
        try {
            PanamaOffHeapScanner scanner = new PanamaOffHeapScanner(segment, size);

            scanner.skipWhitespace();
            if (scanner.peek() == '{') scanner.read();

            while (scanner.hasMore() && scanner.peek() != '}') {
                scanner.skipWhitespaceAndSeparators();
                if (scanner.peek() == '}') break;
                String sectionKey = scanner.readKeyString();
                if (sectionKey == null) break;
                scanner.skipWhitespaceAndSeparators();

                switch (sectionKey) {
                    case "storageMode" -> {
                        String modeVal = scanner.readQuotedString();
                        StorageMode parsed = StorageMode.parseStrict(modeVal);
                        if (parsed != null) {
                            this.storageMode = parsed;
                        }
                    }
                    case "memTableUsedBytes" -> {
                        Number n = scanner.readNumberValue();
                        if (n != null) {
                            this.remoteMemTableUsedBytes = Math.max(0L, n.longValue());
                        }
                    }
                    case "bucketSchemas" -> {
                        String arrJson = scanner.readBalancedArray();
                        if (arrJson != null && !arrJson.isBlank()) {
                            for (JettraBucketSchema.BucketMetadata bm : JettraBucketSchema.parseBucketsCatalogJson(arrJson)) {
                                bucketSchemas.put(bm.compositeKey(), bm);
                                ensureEngineBucketAllocated(bm.engineType(), bm.bucketName());
                            }
                        }
                    }
                    case "documentEngines" -> {
                        scanner.skipWhitespace();
                        if (scanner.peek() == '{') {
                            scanner.read();
                            while (scanner.hasMore() && scanner.peek() != '}') {
                                scanner.skipWhitespaceAndSeparators();
                                if (scanner.peek() == '}') break;
                                String colName = scanner.readKeyString();
                                if (colName == null) break;
                                scanner.skipWhitespaceAndSeparators();
                                if (scanner.peek() == '[') {
                                    parseDocumentArrayIntoEngine(scanner, colName, json, true);
                                } else {
                                    scanner.skipValue();
                                }
                            }
                            scanner.skipWhitespace();
                            if (scanner.peek() == '}') scanner.read();
                        } else {
                            scanner.skipValue();
                        }
                    }
                    case "keyValueEngines" -> {
                        scanner.skipWhitespace();
                        if (scanner.peek() == '{') {
                            scanner.read();
                            while (scanner.hasMore() && scanner.peek() != '}') {
                                scanner.skipWhitespaceAndSeparators();
                                if (scanner.peek() == '}') break;
                                String ns = scanner.readKeyString();
                                if (ns == null) break;
                                scanner.skipWhitespaceAndSeparators();
                                if (scanner.peek() == '{') {
                                    scanner.read();
                                    var kvEng = getKeyValueEngine(ns);
                                    kvEng.applyReplicatedClear();
                                    String lastValStr = null;
                                    byte[] lastValBytes = null;
                                    long kvCount = 0;
                                    while (scanner.hasMore() && scanner.peek() != '}') {
                                        scanner.skipWhitespaceAndSeparators();
                                        if (scanner.peek() == '}') break;
                                        if ((++kvCount & 0x3FFF) == 0 && isHeapCriticallyLow()) {
                                            triggerLowMemoryRingGuard();
                                            scanner.skipToObjectEnd();
                                            break;
                                        }
                                        String k = scanner.readQuotedString();
                                        if (k == null) break;
                                        scanner.skipWhitespaceAndSeparators();
                                        String v = scanner.readCachedValueString();
                                        if (v != null) {
                                            byte[] bytes;
                                            if (v.equals(lastValStr) && lastValBytes != null) {
                                                bytes = lastValBytes;
                                            } else {
                                                bytes = v.getBytes(StandardCharsets.UTF_8);
                                                lastValStr = v;
                                                lastValBytes = bytes;
                                            }
                                            kvEng.applyReplicatedPut(k, bytes);
                                        } else {
                                            scanner.skipValue();
                                        }
                                    }
                                    scanner.skipWhitespace();
                                    if (scanner.peek() == '}') scanner.read();
                                } else {
                                    scanner.skipValue();
                                }
                            }
                            scanner.skipWhitespace();
                            if (scanner.peek() == '}') scanner.read();
                        } else {
                            scanner.skipValue();
                        }
                    }
                    case "timeSeriesEngines" -> {
                        scanner.skipWhitespace();
                        if (scanner.peek() == '{') {
                            scanner.read();
                            while (scanner.hasMore() && scanner.peek() != '}') {
                                scanner.skipWhitespaceAndSeparators();
                                if (scanner.peek() == '}') break;
                                String metric = scanner.readKeyString();
                                if (metric == null) break;
                                scanner.skipWhitespaceAndSeparators();
                                if (scanner.peek() == '{') {
                                    scanner.read();
                                    var tsEng = getTimeSeriesEngine(metric);
                                    tsEng.clear();
                                    long tsCount = 0;
                                    while (scanner.hasMore() && scanner.peek() != '}') {
                                        scanner.skipWhitespaceAndSeparators();
                                        if (scanner.peek() == '}') break;
                                        if ((++tsCount & 0x3FFF) == 0 && isHeapCriticallyLow()) {
                                            triggerLowMemoryRingGuard();
                                            scanner.skipToObjectEnd();
                                            break;
                                        }
                                        String tsStr = scanner.readQuotedString();
                                        if (tsStr == null) break;
                                        scanner.skipWhitespaceAndSeparators();
                                        Number valNum = scanner.readNumberValue();
                                        if (valNum != null) {
                                            try {
                                                long ts = Long.parseLong(tsStr);
                                                tsEng.record(ts, valNum.doubleValue());
                                            } catch (Exception ignored) {}
                                        }
                                    }
                                    scanner.skipWhitespace();
                                    if (scanner.peek() == '}') scanner.read();
                                } else {
                                    scanner.skipValue();
                                }
                            }
                            scanner.skipWhitespace();
                            if (scanner.peek() == '}') scanner.read();
                        } else {
                            scanner.skipValue();
                        }
                    }
                    case "geospatialEngines" -> {
                        scanner.skipWhitespace();
                        if (scanner.peek() == '{') {
                            scanner.read();
                            while (scanner.hasMore() && scanner.peek() != '}') {
                                scanner.skipWhitespaceAndSeparators();
                                if (scanner.peek() == '}') break;
                                String layer = scanner.readKeyString();
                                if (layer == null) break;
                                scanner.skipWhitespaceAndSeparators();
                                if (scanner.peek() == '[') {
                                    scanner.read();
                                    var geoEng = getGeospatialEngine(layer);
                                    geoEng.clear();
                                    long geoCount = 0;
                                    while (scanner.hasMore() && scanner.peek() != ']') {
                                        scanner.skipWhitespaceAndSeparators();
                                        if (scanner.peek() == ']') break;
                                        if ((++geoCount & 0x3FFF) == 0 && isHeapCriticallyLow()) {
                                            triggerLowMemoryRingGuard();
                                            scanner.skipToArrayEnd();
                                            break;
                                        }
                                        io.jettra.collections.map.UnifiedMap<String, Object> gp = scanner.readDocumentObject(json);
                                        if (gp != null) {
                                            Object idObj = gp.get("id");
                                            Object latObj = gp.get("lat");
                                            Object lonObj = gp.get("lon");
                                            if (idObj != null && latObj != null && lonObj != null) {
                                                double lat = (latObj instanceof Number n) ? n.doubleValue() : Double.parseDouble(latObj.toString());
                                                double lon = (lonObj instanceof Number n) ? n.doubleValue() : Double.parseDouble(lonObj.toString());
                                                geoEng.insertPoint(idObj.toString(), lat, lon);
                                            }
                                        } else {
                                            scanner.skipValue();
                                        }
                                    }
                                    scanner.skipWhitespace();
                                    if (scanner.peek() == ']') scanner.read();
                                } else {
                                    scanner.skipValue();
                                }
                            }
                            scanner.skipWhitespace();
                            if (scanner.peek() == '}') scanner.read();
                        } else {
                            scanner.skipValue();
                        }
                    }
                    case "vectorEngines" -> {
                        scanner.skipWhitespace();
                        if (scanner.peek() == '{') {
                            scanner.read();
                            while (scanner.hasMore() && scanner.peek() != '}') {
                                scanner.skipWhitespaceAndSeparators();
                                if (scanner.peek() == '}') break;
                                String vName = scanner.readKeyString();
                                if (vName == null) break;
                                scanner.skipWhitespaceAndSeparators();
                                if (scanner.peek() == '{') {
                                    scanner.read();
                                    int dims = 3;
                                    VectorEngine vecEng = null;
                                    float[] lastVec = null;
                                    while (scanner.hasMore() && scanner.peek() != '}') {
                                        scanner.skipWhitespaceAndSeparators();
                                        if (scanner.peek() == '}') break;
                                        String prop = scanner.readKeyString();
                                        if (prop == null) break;
                                        scanner.skipWhitespaceAndSeparators();
                                        if ("dimensions".equals(prop)) {
                                            Number n = scanner.readNumberValue();
                                            dims = (n != null) ? n.intValue() : 3;
                                            vecEng = getVectorEngine(vName, dims);
                                            vecEng.clear();
                                        } else if ("vectors".equals(prop)) {
                                            if (vecEng == null) {
                                                vecEng = getVectorEngine(vName, dims);
                                                vecEng.clear();
                                            }
                                            scanner.skipWhitespace();
                                            if (scanner.peek() == '{') {
                                                scanner.read();
                                                long vecCount = 0;
                                                while (scanner.hasMore() && scanner.peek() != '}') {
                                                    scanner.skipWhitespaceAndSeparators();
                                                    if (scanner.peek() == '}') break;
                                                    if ((++vecCount & 0x3FFF) == 0 && isHeapCriticallyLow()) {
                                                        triggerLowMemoryRingGuard();
                                                        scanner.skipToObjectEnd();
                                                        break;
                                                    }
                                                    String vid = scanner.readQuotedString();
                                                    if (vid == null) break;
                                                    scanner.skipWhitespaceAndSeparators();
                                                    float[] fa = scanner.readFloatArray(dims);
                                                    if (fa != null && fa.length == dims) {
                                                        if (lastVec != null && Arrays.equals(fa, lastVec)) {
                                                            fa = lastVec;
                                                        } else {
                                                            lastVec = fa;
                                                        }
                                                        vecEng.index(vid, fa);
                                                    }
                                                }
                                                scanner.skipWhitespace();
                                                if (scanner.peek() == '}') scanner.read();
                                            } else {
                                                scanner.skipValue();
                                            }
                                        } else {
                                            scanner.skipValue();
                                        }
                                    }
                                    scanner.skipWhitespace();
                                    if (scanner.peek() == '}') scanner.read();
                                } else {
                                    scanner.skipValue();
                                }
                            }
                            scanner.skipWhitespace();
                            if (scanner.peek() == '}') scanner.read();
                        } else {
                            scanner.skipValue();
                        }
                    }
                    case "graphEngines" -> {
                        scanner.skipWhitespace();
                        if (scanner.peek() == '{') {
                            scanner.read();
                            while (scanner.hasMore() && scanner.peek() != '}') {
                                scanner.skipWhitespaceAndSeparators();
                                if (scanner.peek() == '}') break;
                                String gName = scanner.readKeyString();
                                if (gName == null) break;
                                scanner.skipWhitespaceAndSeparators();
                                if (scanner.peek() == '{') {
                                    scanner.read();
                                    var gEng = getGraphEngine(gName);
                                    gEng.clear();
                                    while (scanner.hasMore() && scanner.peek() != '}') {
                                        scanner.skipWhitespaceAndSeparators();
                                        if (scanner.peek() == '}') break;
                                        String prop = scanner.readKeyString();
                                        if (prop == null) break;
                                        scanner.skipWhitespaceAndSeparators();
                                        if ("vertices".equals(prop)) {
                                            scanner.skipWhitespace();
                                            if (scanner.peek() == '[') {
                                                scanner.read();
                                                long vCount = 0;
                                                while (scanner.hasMore() && scanner.peek() != ']') {
                                                    scanner.skipWhitespaceAndSeparators();
                                                    if (scanner.peek() == ']') break;
                                                    if ((++vCount & 0x3FFF) == 0 && isHeapCriticallyLow()) {
                                                        triggerLowMemoryRingGuard();
                                                        scanner.skipToArrayEnd();
                                                        break;
                                                    }
                                                    String vId = scanner.readCachedValueString();
                                                    if (vId != null) {
                                                        gEng.addVertex(vId);
                                                    } else {
                                                        scanner.skipValue();
                                                    }
                                                }
                                                scanner.skipWhitespace();
                                                if (scanner.peek() == ']') scanner.read();
                                            } else {
                                                scanner.skipValue();
                                            }
                                        } else if ("edges".equals(prop)) {
                                            scanner.skipWhitespace();
                                            if (scanner.peek() == '{') {
                                                scanner.read();
                                                long eCount = 0;
                                                while (scanner.hasMore() && scanner.peek() != '}') {
                                                    scanner.skipWhitespaceAndSeparators();
                                                    if (scanner.peek() == '}') break;
                                                    if ((++eCount & 0x3FFF) == 0 && isHeapCriticallyLow()) {
                                                        triggerLowMemoryRingGuard();
                                                        scanner.skipToObjectEnd();
                                                        break;
                                                    }
                                                    String src = scanner.readCachedValueString();
                                                    if (src == null) break;
                                                    scanner.skipWhitespaceAndSeparators();
                                                    if (scanner.peek() == '[') {
                                                        scanner.read();
                                                        while (scanner.hasMore() && scanner.peek() != ']') {
                                                            scanner.skipWhitespaceAndSeparators();
                                                            if (scanner.peek() == ']') break;
                                                            io.jettra.collections.map.UnifiedMap<String, Object> eo = scanner.readDocumentObject(json);
                                                            if (eo != null) {
                                                                Object tgtObj = eo.get("target");
                                                                Object lblObj = eo.get("label");
                                                                if (tgtObj != null && lblObj != null) {
                                                                    gEng.addEdge(src, tgtObj.toString(), lblObj.toString(), Map.of());
                                                                }
                                                            } else {
                                                                scanner.skipValue();
                                                            }
                                                        }
                                                        scanner.skipWhitespace();
                                                        if (scanner.peek() == ']') scanner.read();
                                                    } else {
                                                        scanner.skipValue();
                                                    }
                                                }
                                                scanner.skipWhitespace();
                                                if (scanner.peek() == '}') scanner.read();
                                            } else {
                                                scanner.skipValue();
                                            }
                                        } else {
                                            scanner.skipValue();
                                        }
                                    }
                                    scanner.skipWhitespace();
                                    if (scanner.peek() == '}') scanner.read();
                                } else {
                                    scanner.skipValue();
                                }
                            }
                            scanner.skipWhitespace();
                            if (scanner.peek() == '}') scanner.read();
                        } else {
                            scanner.skipValue();
                        }
                    }
                    case "columnarEngines" -> {
                        scanner.skipWhitespace();
                        if (scanner.peek() == '{') {
                            scanner.read();
                            while (scanner.hasMore() && scanner.peek() != '}') {
                                scanner.skipWhitespaceAndSeparators();
                                if (scanner.peek() == '}') break;
                                String tableName = scanner.readKeyString();
                                if (tableName == null) break;
                                scanner.skipWhitespaceAndSeparators();
                                String tableObjStr = scanner.readBalancedObject();
                                if (tableObjStr != null) {
                                    JsonObject to = json.fromJson(tableObjStr, JsonObject.class);
                                    if (to != null) {
                                        var colEng = getColumnarEngine(tableName);
                                        colEng.clear();
                                        int rowCount = to.has("rowCount") ? to.getAsInt("rowCount") : 0;
                                        Map<String, List<Double>> numCols = new HashMap<>();
                                        if (to.has("numericColumns")) {
                                            JsonObject no = to.getAsJsonObject("numericColumns");
                                            if (no != null) {
                                                for (String k : no.keySet()) {
                                                    JsonArray arr = no.getAsJsonArray(k);
                                                    if (arr != null) {
                                                        List<Double> list = new ArrayList<>(arr.size());
                                                        for (int i = 0; i < arr.size(); i++) {
                                                            try {
                                                                list.add(Double.parseDouble(arr.get(i).toString()));
                                                            } catch (Exception ignored) {}
                                                        }
                                                        numCols.put(k, list);
                                                    }
                                                }
                                            }
                                        }
                                        Map<String, List<String>> txtCols = new HashMap<>();
                                        if (to.has("textColumns")) {
                                            JsonObject txo = to.getAsJsonObject("textColumns");
                                            if (txo != null) {
                                                for (String k : txo.keySet()) {
                                                    JsonArray arr = txo.getAsJsonArray(k);
                                                    if (arr != null) {
                                                        List<String> list = new ArrayList<>(arr.size());
                                                        for (int i = 0; i < arr.size(); i++) {
                                                            list.add(arr.get(i) != null ? arr.get(i).toString() : "");
                                                        }
                                                        txtCols.put(k, list);
                                                    }
                                                }
                                            }
                                        }
                                        colEng.appendBatch(numCols, txtCols, rowCount);
                                    }
                                }
                            }
                            scanner.skipWhitespace();
                            if (scanner.peek() == '}') scanner.read();
                        } else {
                            scanner.skipValue();
                        }
                    }
                    case "recordsEngines" -> {
                        scanner.skipWhitespace();
                        if (scanner.peek() == '{') {
                            scanner.read();
                            while (scanner.hasMore() && scanner.peek() != '}') {
                                scanner.skipWhitespaceAndSeparators();
                                if (scanner.peek() == '}') break;
                                String entityName = scanner.readKeyString();
                                if (entityName == null) break;
                                scanner.skipWhitespaceAndSeparators();
                                if (scanner.peek() == '{') {
                                    scanner.read();
                                    Class<?> recClass = null;
                                    java.lang.reflect.RecordComponent[] recComps = null;
                                    Class<?>[] recCompTypes = null;
                                    java.lang.reflect.Constructor<?> recCtor = null;
                                    io.jettra.store.engine.models.RecordsEngine rawEng = null;

                                    while (scanner.hasMore() && scanner.peek() != '}') {
                                        scanner.skipWhitespaceAndSeparators();
                                        if (scanner.peek() == '}') break;
                                        String prop = scanner.readKeyString();
                                        if (prop == null) break;
                                        scanner.skipWhitespaceAndSeparators();
                                        if ("recordClass".equals(prop)) {
                                            String clsName = scanner.readQuotedString();
                                            if (clsName != null && !clsName.isBlank()) {
                                                try {
                                                    recClass = Class.forName(clsName);
                                                    if (Record.class.isAssignableFrom(recClass)) {
                                                        @SuppressWarnings("unchecked")
                                                        Class<? extends Record> checkedClass = (Class<? extends Record>) recClass;
                                                        rawEng = (io.jettra.store.engine.models.RecordsEngine) getRecordsEngine(entityName, checkedClass);
                                                        rawEng.clear();
                                                        recComps = recClass.getRecordComponents();
                                                        recCompTypes = new Class<?>[recComps.length];
                                                        for (int i = 0; i < recComps.length; i++) {
                                                            recCompTypes[i] = recComps[i].getType();
                                                        }
                                                        recCtor = recClass.getDeclaredConstructor(recCompTypes);
                                                        recCtor.setAccessible(true);
                                                    }
                                                } catch (Exception ignored) {}
                                            }
                                        } else if ("records".equals(prop)) {
                                            scanner.skipWhitespace();
                                            if (scanner.peek() == '{' && rawEng != null && recCtor != null && recComps != null) {
                                                scanner.read();
                                                long recCount = 0;
                                                while (scanner.hasMore() && scanner.peek() != '}') {
                                                    scanner.skipWhitespaceAndSeparators();
                                                    if (scanner.peek() == '}') break;
                                                    if ((++recCount & 0x3FFF) == 0 && isHeapCriticallyLow()) {
                                                        triggerLowMemoryRingGuard();
                                                        scanner.skipToObjectEnd();
                                                        break;
                                                    }
                                                    String rid = scanner.readQuotedString();
                                                    if (rid == null) break;
                                                    scanner.skipWhitespaceAndSeparators();
                                                    Record inst = scanner.readRecordInstance(rid, recComps, recCompTypes, recCtor, json);
                                                    if (inst != null) {
                                                        rawEng.persist(rid, inst);
                                                    }
                                                }
                                                scanner.skipWhitespace();
                                                if (scanner.peek() == '}') scanner.read();
                                            } else {
                                                scanner.skipValue();
                                            }
                                        } else {
                                            scanner.skipValue();
                                        }
                                    }
                                    scanner.skipWhitespace();
                                    if (scanner.peek() == '}') scanner.read();
                                } else {
                                    scanner.skipValue();
                                }
                            }
                            scanner.skipWhitespace();
                            if (scanner.peek() == '}') scanner.read();
                        } else {
                            scanner.skipValue();
                        }
                    }
                    case "indexes" -> {
                        scanner.skipWhitespace();
                        if (scanner.peek() == '[') {
                            scanner.read();
                            while (scanner.hasMore() && scanner.peek() != ']') {
                                scanner.skipWhitespaceAndSeparators();
                                if (scanner.peek() == ']') break;
                                String idxStr = scanner.readBalancedObject();
                                if (idxStr != null) {
                                    JsonObject io = json.fromJson(idxStr, JsonObject.class);
                                    if (io != null && io.has("name") && (io.has("bucket") || io.has("collection")) && io.has("field")) {
                                        String name = io.getAsString("name");
                                        String bucket = io.has("bucket") ? io.getAsString("bucket") : io.getAsString("collection");
                                        String field = io.getAsString("field");
                                        String type = io.has("type") ? io.getAsString("type") : "HASH";
                                        boolean unique = io.has("unique") && io.getAsBoolean("unique");
                                        var docEng = getDocumentEngine(bucket);
                                        indexManager.applyReplicatedIndex(bucket, name, field, type, unique, docEng);
                                    }
                                }
                            }
                            scanner.skipWhitespace();
                            if (scanner.peek() == ']') scanner.read();
                        } else {
                            scanner.skipValue();
                        }
                    }
                    case "bucketPageStats" -> {
                        scanner.skipWhitespace();
                        if (scanner.peek() == '[') {
                            scanner.read();
                            while (scanner.hasMore() && scanner.peek() != ']') {
                                scanner.skipWhitespaceAndSeparators();
                                if (scanner.peek() == ']') break;
                                String psStr = scanner.readBalancedObject();
                                if (psStr != null) {
                                    JsonObject pso = json.fromJson(psStr, JsonObject.class);
                                    if (pso != null && pso.has("bucketName")) {
                                        String bName = pso.getAsString("bucketName");
                                        String eType = pso.has("engineType") ? pso.getAsString("engineType") : "DOCUMENT";
                                        String dirPath = pso.has("directoryPath") ? pso.getAsString("directoryPath") : "";
                                        int pageCount = pso.get("pageCount") instanceof Number n ? n.intValue() : 0;
                                        long recCount = pso.get("recordCount") instanceof Number n ? n.longValue() : 0L;
                                        long totalBytes = pso.get("totalPageBytes") instanceof Number n ? n.longValue() : 0L;
                                        boolean verified = !pso.has("checksumVerified") || pso.getAsBoolean("checksumVerified");
                                        List<String> files = new ArrayList<>();
                                        Object pfObj = pso.get("pageFiles");
                                        if (pfObj instanceof JsonArray pfArr) {
                                            for (int fi = 0; fi < pfArr.size(); fi++) {
                                                Object fn = pfArr.get(fi);
                                                if (fn != null) files.add(String.valueOf(fn));
                                            }
                                        }
                                        if (bName != null && !bName.isBlank()) {
                                            remoteBucketPageStats.put(bName.trim().toLowerCase(Locale.ROOT),
                                                    new JettraBucketPageStore.BucketPageStats(
                                                            bName.trim(), eType, dirPath, pageCount, recCount,
                                                            totalBytes, verified, Collections.unmodifiableList(files)));
                                        }
                                    }
                                }
                            }
                            scanner.skipWhitespace();
                            if (scanner.peek() == ']') scanner.read();
                        } else {
                            scanner.skipValue();
                        }
                    }
                    default -> scanner.skipValue();
                }
            }
            return true;
        } catch (OutOfMemoryError oom) {
            triggerLowMemoryRingGuard();
            System.err.printf("[JettraDatabase:%s] Aviso: Límite de Heap alcanzado cargando '%s'. Activado modo Anillo/Off-Heap.%n",
                databaseName, sourceLabel);
            return true;
        } catch (Exception e) {
            System.err.printf("[JettraDatabase:%s] Error cargando metadatos y registros desde '%s': %s%n",
                databaseName, sourceLabel, e.getMessage());
            return false;
        }
    }

    /**
     * Escáner JSON Zero-Copy Off-Heap implementado con Project Panama FFM (Foreign Function & Memory API).
     * Mapea archivos masivos directamente a memoria nativa sin tocar el Heap de la JVM,
     * eliminando cualquier riesgo de OutOfMemoryError.
     */
    public static final class PanamaOffHeapScanner {
        private static final int KEY_CACHE_SIZE = 512;
        private static final int KEY_CACHE_MASK = KEY_CACHE_SIZE - 1;
        private static final int VAL_CACHE_SIZE = 65536;
        private static final int VAL_CACHE_MASK = VAL_CACHE_SIZE - 1;
        private static final int DOUBLE_CACHE_SIZE = 8192;
        private static final int DOUBLE_CACHE_MASK = DOUBLE_CACHE_SIZE - 1;

        private final MemorySegment segment;
        private final long size;
        private long offset = 0;

        private final String[] keyCacheValues = new String[KEY_CACHE_SIZE];
        private final long[] keyCacheSlices = new long[KEY_CACHE_SIZE];
        private final String[] valCacheValues = new String[VAL_CACHE_SIZE];
        private final long[] valCacheSlices = new long[VAL_CACHE_SIZE];
        private final Double[] doubleCache = new Double[DOUBLE_CACHE_SIZE];

        public PanamaOffHeapScanner(MemorySegment segment, long size) {
            this.segment = segment;
            this.size = size;
        }

        public boolean hasMore() {
            return offset < size;
        }

        public int peek() {
            if (offset >= size) return -1;
            return segment.get(ValueLayout.JAVA_BYTE, offset) & 0xFF;
        }

        public int read() {
            if (offset >= size) return -1;
            return segment.get(ValueLayout.JAVA_BYTE, offset++) & 0xFF;
        }

        public void skipWhitespaceAndSeparators() {
            while (offset < size) {
                byte b = segment.get(ValueLayout.JAVA_BYTE, offset);
                if (Character.isWhitespace((char) b) || b == ',' || b == ':') {
                    offset++;
                } else {
                    break;
                }
            }
        }

        public void skipWhitespace() {
            while (offset < size) {
                byte b = segment.get(ValueLayout.JAVA_BYTE, offset);
                if (Character.isWhitespace((char) b)) {
                    offset++;
                } else {
                    break;
                }
            }
        }

        private boolean sliceEquals(long posA, long posB, int len) {
            int i = 0;
            while (i + 8 <= len) {
                if (segment.get(ValueLayout.JAVA_LONG_UNALIGNED, posA + i) != segment.get(ValueLayout.JAVA_LONG_UNALIGNED, posB + i)) {
                    return false;
                }
                i += 8;
            }
            while (i < len) {
                if (segment.get(ValueLayout.JAVA_BYTE, posA + i) != segment.get(ValueLayout.JAVA_BYTE, posB + i)) {
                    return false;
                }
                i++;
            }
            return true;
        }

        private String unescapeSlice(long startPos, int len) {
            byte[] raw = segment.asSlice(startPos, len).toArray(ValueLayout.JAVA_BYTE);
            String s = new String(raw, StandardCharsets.UTF_8);
            StringBuilder sb = new StringBuilder(s.length());
            for (int i = 0; i < s.length(); i++) {
                char c = s.charAt(i);
                if (c == '\\' && i + 1 < s.length()) {
                    char esc = s.charAt(++i);
                    switch (esc) {
                        case '"' -> sb.append('"');
                        case '\\' -> sb.append('\\');
                        case '/' -> sb.append('/');
                        case 'b' -> sb.append('\b');
                        case 'f' -> sb.append('\f');
                        case 'n' -> sb.append('\n');
                        case 'r' -> sb.append('\r');
                        case 't' -> sb.append('\t');
                        case 'u' -> {
                            if (i + 4 < s.length()) {
                                try {
                                    sb.append((char) Integer.parseInt(s.substring(i + 1, i + 5), 16));
                                    i += 4;
                                } catch (Exception ignored) {}
                            }
                        }
                        default -> sb.append(esc);
                    }
                } else {
                    sb.append(c);
                }
            }
            return sb.toString();
        }

        private String readStringInternal(String[] cacheVals, long[] cacheSlices, int cacheMask) {
            skipWhitespace();
            if (offset >= size || segment.get(ValueLayout.JAVA_BYTE, offset) != '"') return null;
            offset++; // consume "
            long startPos = offset;
            boolean escaped = false;
            boolean hasEscape = false;
            int hash = 0x811c9dc5;
            while (offset < size) {
                byte b = segment.get(ValueLayout.JAVA_BYTE, offset++);
                if (escaped) {
                    escaped = false;
                } else if (b == '\\') {
                    escaped = true;
                    hasEscape = true;
                } else if (b == '"') {
                    long len = (offset - 1) - startPos;
                    if (len <= 0) return "";
                    if (hasEscape) {
                        return unescapeSlice(startPos, (int) len);
                    }
                    if (cacheVals != null && len <= 96 && startPos < (1L << 47)) {
                        int slot = (hash ^ (hash >>> 16)) & cacheMask;
                        String cached = cacheVals[slot];
                        if (cached != null) {
                            long prevSlice = cacheSlices[slot];
                            int prevLen = (int) (prevSlice & 0xFFFFL);
                            long prevStart = prevSlice >>> 16;
                            if (prevLen == len && sliceEquals(prevStart, startPos, (int) len)) {
                                return cached;
                            }
                        }
                        String created = new String(segment.asSlice(startPos, len).toArray(ValueLayout.JAVA_BYTE), StandardCharsets.UTF_8);
                        cacheVals[slot] = created;
                        cacheSlices[slot] = (startPos << 16) | (len & 0xFFFFL);
                        return created;
                    }
                    return new String(segment.asSlice(startPos, len).toArray(ValueLayout.JAVA_BYTE), StandardCharsets.UTF_8);
                } else if (cacheVals != null) {
                    hash = (hash ^ (b & 0xFF)) * 0x01000193;
                }
            }
            return null;
        }

        public String readQuotedString() {
            return readStringInternal(null, null, 0);
        }

        public String readKeyString() {
            return readStringInternal(keyCacheValues, keyCacheSlices, KEY_CACHE_MASK);
        }

        public String readCachedValueString() {
            return readStringInternal(valCacheValues, valCacheSlices, VAL_CACHE_MASK);
        }

        private Double cacheDouble(double d) {
            long bits = Double.doubleToRawLongBits(d);
            int slot = (int) ((bits ^ (bits >>> 32)) ^ (bits >>> 16)) & DOUBLE_CACHE_MASK;
            Double cached = doubleCache[slot];
            if (cached != null && Double.doubleToRawLongBits(cached) == bits) {
                return cached;
            }
            Double boxed = Double.valueOf(d);
            doubleCache[slot] = boxed;
            return boxed;
        }

        public Number readNumberValue() {
            skipWhitespace();
            if (offset >= size) return 0;
            long startPos = offset;
            boolean negative = false;
            byte first = segment.get(ValueLayout.JAVA_BYTE, offset);
            if (first == '-') {
                negative = true;
                offset++;
            } else if (first == '+') {
                offset++;
            }
            long intPart = 0;
            int intDigits = 0;
            boolean isFloating = false;
            boolean hasExponent = false;
            while (offset < size) {
                byte b = segment.get(ValueLayout.JAVA_BYTE, offset);
                if (b >= '0' && b <= '9') {
                    intPart = intPart * 10 + (b - '0');
                    intDigits++;
                    offset++;
                } else {
                    break;
                }
            }
            long fracPart = 0;
            long fracDiv = 1;
            int fracDigits = 0;
            if (offset < size && segment.get(ValueLayout.JAVA_BYTE, offset) == '.') {
                isFloating = true;
                offset++;
                while (offset < size) {
                    byte b = segment.get(ValueLayout.JAVA_BYTE, offset);
                    if (b >= '0' && b <= '9') {
                        if (fracDigits < 15) {
                            fracPart = fracPart * 10 + (b - '0');
                            fracDiv *= 10;
                        }
                        fracDigits++;
                        offset++;
                    } else {
                        break;
                    }
                }
            }
            if (offset < size) {
                byte b = segment.get(ValueLayout.JAVA_BYTE, offset);
                if (b == 'e' || b == 'E') {
                    isFloating = true;
                    hasExponent = true;
                    offset++;
                    while (offset < size) {
                        byte eb = segment.get(ValueLayout.JAVA_BYTE, offset);
                        if ((eb >= '0' && eb <= '9') || eb == '-' || eb == '+') {
                            offset++;
                        } else {
                            break;
                        }
                    }
                }
            }
            if (intDigits == 0 && fracDigits == 0) {
                return 0;
            }
            if (hasExponent || intDigits > 18 || fracDigits > 9) {
                long len = offset - startPos;
                String numStr = new String(segment.asSlice(startPos, len).toArray(ValueLayout.JAVA_BYTE), StandardCharsets.UTF_8);
                try {
                    if (isFloating) return cacheDouble(Double.parseDouble(numStr));
                    long l = Long.parseLong(numStr);
                    if (l >= Integer.MIN_VALUE && l <= Integer.MAX_VALUE) return (int) l;
                    return l;
                } catch (Exception e) {
                    return 0;
                }
            }
            if (!isFloating) {
                long val = negative ? -intPart : intPart;
                if (val >= Integer.MIN_VALUE && val <= Integer.MAX_VALUE) {
                    return Integer.valueOf((int) val);
                }
                return Long.valueOf(val);
            }
            double d = intPart + ((double) fracPart / (double) fracDiv);
            if (negative) d = -d;
            return cacheDouble(d);
        }

        public float[] readFloatArray(int expectedDims) {
            skipWhitespace();
            if (offset >= size || segment.get(ValueLayout.JAVA_BYTE, offset) != '[') {
                skipValue();
                return null;
            }
            offset++; // consume '['
            float[] arr = new float[Math.max(1, expectedDims)];
            int idx = 0;
            while (offset < size) {
                skipWhitespaceAndSeparators();
                if (offset >= size) break;
                if (segment.get(ValueLayout.JAVA_BYTE, offset) == ']') {
                    offset++;
                    break;
                }
                Number n = readNumberValue();
                if (idx == arr.length) {
                    arr = Arrays.copyOf(arr, arr.length * 2);
                }
                arr[idx++] = (n != null) ? n.floatValue() : 0f;
            }
            return (idx == arr.length) ? arr : Arrays.copyOf(arr, idx);
        }

        public io.jettra.collections.map.UnifiedMap<String, Object> readDocumentObject(JettraJson fallbackJson) {
            skipWhitespace();
            if (offset >= size || segment.get(ValueLayout.JAVA_BYTE, offset) != '{') return null;
            offset++; // consume '{'
            io.jettra.collections.map.UnifiedMap<String, Object> map = io.jettra.collections.map.UnifiedMap.newMap(8);
            while (offset < size) {
                skipWhitespaceAndSeparators();
                if (offset >= size) break;
                if (segment.get(ValueLayout.JAVA_BYTE, offset) == '}') {
                    offset++;
                    break;
                }
                String key = readKeyString();
                if (key == null) {
                    skipObjectBody();
                    break;
                }
                skipWhitespaceAndSeparators();
                Object val = readJsonValue(key, fallbackJson);
                map.put(key, val);
            }
            return map;
        }

        public Record readRecordInstance(
                String rid,
                java.lang.reflect.RecordComponent[] comps,
                Class<?>[] compTypes,
                java.lang.reflect.Constructor<?> ctor,
                JettraJson fallbackJson) {
            skipWhitespace();
            if (offset >= size || segment.get(ValueLayout.JAVA_BYTE, offset) != '{') {
                skipValue();
                return null;
            }
            offset++; // consume '{'
            Object[] args = new Object[comps.length];
            while (offset < size) {
                skipWhitespaceAndSeparators();
                if (offset >= size) break;
                if (segment.get(ValueLayout.JAVA_BYTE, offset) == '}') {
                    offset++;
                    break;
                }
                String key = readKeyString();
                if (key == null) {
                    skipObjectBody();
                    break;
                }
                skipWhitespaceAndSeparators();
                int compIdx = -1;
                for (int i = 0; i < comps.length; i++) {
                    if (comps[i].getName().equals(key)) {
                        compIdx = i;
                        break;
                    }
                }
                if (compIdx >= 0) {
                    Object rawVal = readJsonValue(key, fallbackJson);
                    if (rawVal instanceof String s && s.equals(rid)) {
                        rawVal = rid;
                    }
                    args[compIdx] = coerceRecordValue(rawVal, compTypes[compIdx]);
                } else {
                    skipValue();
                }
            }
            for (int i = 0; i < args.length; i++) {
                if (args[i] == null && compTypes[i].isPrimitive()) {
                    args[i] = coerceRecordValue(0, compTypes[i]);
                }
            }
            try {
                return (Record) ctor.newInstance(args);
            } catch (Exception e) {
                return null;
            }
        }

        private Object coerceRecordValue(Object val, Class<?> targetType) {
            if (val == null) return null;
            if (targetType.isInstance(val)) return val;
            if (targetType == String.class) return val.toString();
            if (targetType == double.class || targetType == Double.class) {
                return (val instanceof Number n) ? n.doubleValue() : Double.parseDouble(val.toString());
            }
            if (targetType == long.class || targetType == Long.class) {
                return (val instanceof Number n) ? n.longValue() : Long.parseLong(val.toString());
            }
            if (targetType == int.class || targetType == Integer.class) {
                return (val instanceof Number n) ? n.intValue() : Integer.parseInt(val.toString());
            }
            if (targetType == float.class || targetType == Float.class) {
                return (val instanceof Number n) ? n.floatValue() : Float.parseFloat(val.toString());
            }
            if (targetType == boolean.class || targetType == Boolean.class) {
                return (val instanceof Boolean b) ? b : Boolean.parseBoolean(val.toString());
            }
            return val;
        }

        private Object readJsonValue(String key, JettraJson fallbackJson) {
            skipWhitespace();
            if (offset >= size) return null;
            byte b = segment.get(ValueLayout.JAVA_BYTE, offset);
            if (b == '"') {
                boolean isUniqueKey = "_id".equals(key) || "_ref_detalle".equals(key) || "_ref_factura".equals(key)
                    || "razon_social".equals(key) || "rfc_tax_id".equals(key) || "auditId".equals(key)
                    || "folioFiscal".equals(key) || "hashSha256".equals(key) || "rfcReceptor".equals(key);
                return isUniqueKey ? readQuotedString() : readCachedValueString();
            }
            if (b == '-' || b == '+' || (b >= '0' && b <= '9')) {
                return readNumberValue();
            }
            if (b == 't' || b == 'T' || b == 'f' || b == 'F') {
                String tok = readPrimitiveToken();
                return "true".equalsIgnoreCase(tok) ? Boolean.TRUE : Boolean.FALSE;
            }
            if (b == 'n' || b == 'N') {
                readPrimitiveToken();
                return null;
            }
            if (b == '{') {
                String nested = readBalancedObject();
                return (nested != null && fallbackJson != null) ? fallbackJson.parse(nested) : null;
            }
            if (b == '[') {
                String nested = readBalancedArray();
                return (nested != null && fallbackJson != null) ? fallbackJson.parse(nested) : null;
            }
            return readPrimitiveToken();
        }

        public String readPrimitiveToken() {
            skipWhitespace();
            long startPos = offset;
            while (offset < size) {
                byte b = segment.get(ValueLayout.JAVA_BYTE, offset);
                if (Character.isWhitespace((char) b) || b == ',' || b == '}' || b == ']' || b == ':') {
                    break;
                }
                offset++;
            }
            long len = offset - startPos;
            if (len <= 0) return null;
            return new String(segment.asSlice(startPos, len).toArray(ValueLayout.JAVA_BYTE), StandardCharsets.UTF_8);
        }

        public String readBalancedObject() {
            skipWhitespace();
            if (offset >= size || segment.get(ValueLayout.JAVA_BYTE, offset) != '{') return null;
            long startPos = offset++;
            int depth = 1;
            boolean inString = false;
            boolean escaped = false;
            while (offset < size && depth > 0) {
                byte b = segment.get(ValueLayout.JAVA_BYTE, offset++);
                if (inString) {
                    if (escaped) escaped = false;
                    else if (b == '\\') escaped = true;
                    else if (b == '"') inString = false;
                } else {
                    if (b == '"') inString = true;
                    else if (b == '{') depth++;
                    else if (b == '}') depth--;
                }
            }
            if (depth != 0) return null;
            long len = offset - startPos;
            if (len > 67_108_864L) { // 64 MB por objeto/bloque de motor
                return null;
            }
            return new String(segment.asSlice(startPos, len).toArray(ValueLayout.JAVA_BYTE), StandardCharsets.UTF_8);
        }

        public String readBalancedArray() {
            skipWhitespace();
            if (offset >= size || segment.get(ValueLayout.JAVA_BYTE, offset) != '[') return null;
            long startPos = offset++;
            int depth = 1;
            boolean inString = false;
            boolean escaped = false;
            while (offset < size && depth > 0) {
                byte b = segment.get(ValueLayout.JAVA_BYTE, offset++);
                if (inString) {
                    if (escaped) escaped = false;
                    else if (b == '\\') escaped = true;
                    else if (b == '"') inString = false;
                } else {
                    if (b == '"') inString = true;
                    else if (b == '[') depth++;
                    else if (b == ']') depth--;
                }
            }
            if (depth != 0) return null;
            long len = offset - startPos;
            if (len > 67_108_864L) {
                return null;
            }
            return new String(segment.asSlice(startPos, len).toArray(ValueLayout.JAVA_BYTE), StandardCharsets.UTF_8);
        }

        public void skipToArrayEnd() {
            skipArrayBody();
            if (offset > 0 && segment.get(ValueLayout.JAVA_BYTE, offset - 1) == ']') {
                offset--;
            }
        }

        public void skipToObjectEnd() {
            skipObjectBody();
            if (offset > 0 && segment.get(ValueLayout.JAVA_BYTE, offset - 1) == '}') {
                offset--;
            }
        }

        public void skipArrayBody() {
            int depth = 1;
            boolean inString = false;
            boolean escaped = false;
            while (offset < size && depth > 0) {
                byte b = segment.get(ValueLayout.JAVA_BYTE, offset++);
                if (inString) {
                    if (escaped) escaped = false;
                    else if (b == '\\') escaped = true;
                    else if (b == '"') inString = false;
                } else {
                    if (b == '"') inString = true;
                    else if (b == '[') depth++;
                    else if (b == ']') depth--;
                }
            }
        }

        public void skipObjectBody() {
            int depth = 1;
            boolean inString = false;
            boolean escaped = false;
            while (offset < size && depth > 0) {
                byte b = segment.get(ValueLayout.JAVA_BYTE, offset++);
                if (inString) {
                    if (escaped) escaped = false;
                    else if (b == '\\') escaped = true;
                    else if (b == '"') inString = false;
                } else {
                    if (b == '"') inString = true;
                    else if (b == '{') depth++;
                    else if (b == '}') depth--;
                }
            }
        }

        public void skipValue() {
            skipWhitespaceAndSeparators();
            if (offset >= size) return;
            byte b = segment.get(ValueLayout.JAVA_BYTE, offset);
            if (b == '{') {
                offset++;
                skipObjectBody();
            } else if (b == '[') {
                offset++;
                skipArrayBody();
            } else if (b == '"') {
                readQuotedString();
            } else {
                while (offset < size) {
                    byte ob = segment.get(ValueLayout.JAVA_BYTE, offset);
                    if (Character.isWhitespace((char) ob) || ob == ',' || ob == '}' || ob == ']') {
                        break;
                    }
                    offset++;
                }
            }
        }
    }

    @Override
    public void close() {
        try {
            flushPersistentStorage();
        } catch (Exception ignored) {}
        try {
            OffHeapPageManager pm = this.offHeapPageManager;
            if (pm != null) {
                pm.close();
            }
        } catch (Exception ignored) {}
        try {
            OffHeapSlottedMap store = this.offHeapDatabaseStore;
            if (store != null) {
                store.close();
            }
        } catch (Exception ignored) {}
        try {
            JettraMemoryEngine me = this.memoryEngine;
            if (me != null) {
                me.close();
            }
        } catch (Exception ignored) {}
        try {
            memTable.close();
        } catch (Exception ignored) {}
    }

    public void drop() {
        close();
        documentEngines.clear();
        vectorEngines.clear();
        graphEngines.clear();
        timeSeriesEngines.clear();
        keyValueEngines.clear();
        geospatialEngines.clear();
        columnarEngines.clear();
        recordsEngines.clear();
        deleteStorageFiles();
    }

    private void deleteStorageFiles() {
        deleteDiskPersistenceFiles();
    }

    public void deleteDiskPersistenceFiles() {
        String[] paths = {
            config.getStoragePath(),
            config.getConfiguredStoragePath(),
            "./data/jettra",
            "data/jettra",
            "../data/jettra",
            "/jettra/data"
        };
        for (String pStr : paths) {
            if (pStr == null || pStr.isBlank()) continue;
            try {
                Path dir = Path.of(pStr);
                Path dbSubDir = dir.resolve(databaseName);
                if (Files.exists(dbSubDir) && Files.isDirectory(dbSubDir)) {
                    try (var walk = Files.walk(dbSubDir)) {
                        walk.sorted(Comparator.reverseOrder()).forEach(f -> {
                            try { Files.deleteIfExists(f); } catch (Exception ignored) {}
                        });
                    }
                }
                Files.deleteIfExists(dir.resolve(databaseName + "_meta.json"));
                Files.deleteIfExists(dir.resolve(databaseName + "_buckets.json"));
                Files.deleteIfExists(dir.resolve(databaseName + "_sstable" + config.getFileExtension()));
                Files.deleteIfExists(dir.resolve(databaseName + config.getFileExtension()));
                Files.deleteIfExists(dir.resolve(databaseName + "_sstable.jettra"));
                Files.deleteIfExists(dir.resolve(databaseName + ".jettra"));
                Files.deleteIfExists(dir.resolve(databaseName + "_wal.jettra"));
                Files.deleteIfExists(dir.resolve(databaseName + "_indexes.json"));
                Files.deleteIfExists(dir.resolve(databaseName + "_sequences.json"));
                Files.deleteIfExists(dir.resolve(databaseName + "_indexes.json.tmp"));
                Files.deleteIfExists(dir.resolve(databaseName + "_sequences.json.tmp"));
                Files.deleteIfExists(dir.resolve(databaseName + "_versions.json"));
                Files.deleteIfExists(dir.resolve(databaseName + "_versions.json.tmp"));
                Files.deleteIfExists(dir.resolve(databaseName + "_backup.snap"));
            } catch (Exception ignored) {}
        }
    }

    public String getEngineType(String collectionName) {
        if (documentEngines.containsKey(collectionName)) return "DOCUMENT";
        if (vectorEngines.containsKey(collectionName)) return "VECTOR";
        if (graphEngines.containsKey(collectionName)) return "GRAPH";
        if (timeSeriesEngines.containsKey(collectionName)) return "TIMESERIES";
        if (keyValueEngines.containsKey(collectionName)) return "KEYVALUE";
        if (geospatialEngines.containsKey(collectionName)) return "GEOSPATIAL";
        if (columnarEngines.containsKey(collectionName)) return "COLUMNAR";
        if (recordsEngines.containsKey(collectionName)) return "RECORDS";
        return "DOCUMENT";
    }

    public long getRecordCount(String collectionName) {
        if (documentEngines.containsKey(collectionName)) return documentEngines.get(collectionName).count();
        return getRecordCountExceptDocument(collectionName);
    }

    public long getRecordCountExceptDocument(String collectionName) {
        if (vectorEngines.containsKey(collectionName)) return vectorEngines.get(collectionName).size();
        if (graphEngines.containsKey(collectionName)) return graphEngines.get(collectionName).size();
        if (timeSeriesEngines.containsKey(collectionName)) return timeSeriesEngines.get(collectionName).size();
        if (keyValueEngines.containsKey(collectionName)) return keyValueEngines.get(collectionName).size();
        if (geospatialEngines.containsKey(collectionName)) return geospatialEngines.get(collectionName).size();
        if (columnarEngines.containsKey(collectionName)) return columnarEngines.get(collectionName).size();
        if (recordsEngines.containsKey(collectionName)) return recordsEngines.get(collectionName).size();
        return 0;
    }

    public java.util.Set<String> getDocumentEngineNames() { return java.util.Collections.unmodifiableSet(documentEngines.keySet()); }
    public java.util.Set<String> getVectorEngineNames() { return java.util.Collections.unmodifiableSet(vectorEngines.keySet()); }
    public java.util.Set<String> getGraphEngineNames() { return java.util.Collections.unmodifiableSet(graphEngines.keySet()); }
    public java.util.Set<String> getTimeSeriesEngineNames() { return java.util.Collections.unmodifiableSet(timeSeriesEngines.keySet()); }
    public java.util.Set<String> getKeyValueEngineNames() { return java.util.Collections.unmodifiableSet(keyValueEngines.keySet()); }
    public java.util.Set<String> getGeospatialEngineNames() { return java.util.Collections.unmodifiableSet(geospatialEngines.keySet()); }
    public java.util.Set<String> getColumnarEngineNames() { return java.util.Collections.unmodifiableSet(columnarEngines.keySet()); }

    public java.util.Set<String> getAllBucketNames() {
        java.util.Set<String> all = new java.util.TreeSet<>();
        all.addAll(documentEngines.keySet());
        all.addAll(vectorEngines.keySet());
        all.addAll(graphEngines.keySet());
        all.addAll(timeSeriesEngines.keySet());
        all.addAll(keyValueEngines.keySet());
        all.addAll(geospatialEngines.keySet());
        all.addAll(columnarEngines.keySet());
        all.addAll(recordsEngines.keySet());
        for (JettraBucketSchema.BucketMetadata bm : bucketSchemas.values()) {
            if (bm != null && bm.bucketName() != null && !bm.bucketName().isBlank()) {
                all.add(bm.bucketName());
            }
        }
        return all;
    }

    public long getAllRecordCount() {
        long count = 0;
        for (var eng : documentEngines.values()) {
            count += eng.count();
        }
        for (var eng : keyValueEngines.values()) {
            count += eng.size();
        }
        for (var eng : timeSeriesEngines.values()) {
            count += eng.size();
        }
        for (var eng : geospatialEngines.values()) {
            count += eng.size();
        }
        for (var eng : vectorEngines.values()) {
            count += eng.getAllVectors().size();
        }
        for (var eng : graphEngines.values()) {
            count += eng.size();
        }
        for (var eng : columnarEngines.values()) {
            count += eng.getRowCount();
        }
        for (var eng : recordsEngines.values()) {
            count += eng.count();
        }
        return count;
    }

    public boolean dropBucket(String name) {
        boolean removed = false;
        if (documentEngines.remove(name) != null) removed = true;
        if (vectorEngines.remove(name) != null) removed = true;
        if (graphEngines.remove(name) != null) removed = true;
        if (timeSeriesEngines.remove(name) != null) removed = true;
        if (keyValueEngines.remove(name) != null) removed = true;
        if (geospatialEngines.remove(name) != null) removed = true;
        if (columnarEngines.remove(name) != null) removed = true;
        if (recordsEngines.remove(name) != null) removed = true;
        if (name != null) {
            remoteBucketPageStats.remove(name.trim().toLowerCase(Locale.ROOT));
            if (indexManager != null) {
                indexManager.removeBucketIndexes(name);
            }
            if (isPersistentDiskMode()) {
                JettraBucketPageStore.deleteBucketDirectory(getDatabaseDirectory(), name);
            }
        }
        if (removed) {
            saveToDisk();
        }
        return removed;
    }

    public String getDatabaseName() { return databaseName; }
    public NativeMemTable getMemTable() { return memTable; }
    public long getEffectiveMemTableUsedBytes() {
        long nativeUsed = memTable.getUsedBytes();
        if (nativeUsed > 0L) {
            return Math.max(nativeUsed, remoteMemTableUsedBytes);
        }
        if (remoteMemTableUsedBytes > 0L) {
            return remoteMemTableUsedBytes;
        }
        return estimateActiveRecordBytes();
    }

    private long estimateActiveRecordBytes() {
        long total = 0L;
        for (var eng : documentEngines.values()) {
            total += eng.count() * 192L;
        }
        for (var eng : keyValueEngines.values()) {
            total += eng.size() * 96L;
        }
        for (var eng : vectorEngines.values()) {
            total += eng.size() * (32L + (long) eng.getDimensions() * 4L);
        }
        for (var eng : graphEngines.values()) {
            total += eng.size() * 128L;
        }
        for (var eng : timeSeriesEngines.values()) {
            total += eng.size() * 64L;
        }
        for (var eng : geospatialEngines.values()) {
            total += eng.size() * 80L;
        }
        for (var eng : columnarEngines.values()) {
            total += eng.size() * 128L;
        }
        for (var eng : recordsEngines.values()) {
            total += eng.size() * 160L;
        }
        return total;
    }
    public JettraStoreConfig getConfig() { return config; }
    public JettraIndexManager getIndexManager() { return indexManager; }

    public StorageMode getStorageMode() {
        return storageMode != null ? storageMode : StorageMode.OFF_HEAP;
    }

    public static StorageMode readPersistedStorageMode(String databaseName, JettraStoreConfig config) {
        StorageMode fallback = (config != null && config.getStorageMode() != null)
                ? config.getStorageMode()
                : StorageMode.OFF_HEAP;
        if (databaseName == null || databaseName.isBlank()) {
            return fallback;
        }
        Path metaFile = resolveMetaFile(databaseName, config);
        if (metaFile == null || !Files.exists(metaFile)) {
            return fallback;
        }
        try (FileChannel channel = FileChannel.open(metaFile, StandardOpenOption.READ);
             Arena arena = Arena.ofShared()) {
            long size = channel.size();
            if (size <= 0) {
                return fallback;
            }
            MemorySegment segment = channel.map(FileChannel.MapMode.READ_ONLY, 0, size, arena);
            PanamaOffHeapScanner s = new PanamaOffHeapScanner(segment, size);
            s.skipWhitespace();
            if (s.peek() == '{') {
                s.read();
            }
            while (s.hasMore() && s.peek() != '}') {
                s.skipWhitespaceAndSeparators();
                if (s.peek() == '}') break;
                String key = s.readKeyString();
                if (key == null) break;
                s.skipWhitespaceAndSeparators();
                if ("storageMode".equals(key)) {
                    String val = s.readQuotedString();
                    StorageMode parsed = StorageMode.parseStrict(val);
                    if (parsed != null) {
                        return parsed;
                    }
                } else {
                    s.skipValue();
                }
            }
        } catch (Exception ignored) {
        }
        return fallback;
    }

    public void setStorageMode(StorageMode storageMode) {
        this.storageMode = (storageMode != null) ? storageMode : StorageMode.OFF_HEAP;
        if (this.indexManager != null) {
            this.indexManager.setDiskPersistenceEnabled(isPersistentDiskMode());
        }
        System.out.printf("[JettraDatabase:%s] Modo de almacenamiento conmutado a: %s (%s)%n",
            databaseName, this.storageMode.getCode(), this.storageMode.getDescription());
        if (this.storageMode.isDiskMemory() && getMemoryEngine() != null) {
            // Sincronizar documentos existentes hacia JettraMemory (LSM Direct Off-Heap)
            io.jettra.json.JettraJson jsonHelper = new io.jettra.json.JettraJson();
            for (var entry : documentEngines.entrySet()) {
                String col = entry.getKey();
                for (var doc : entry.getValue()) {
                    String id = String.valueOf(doc.getOrDefault("_id", java.util.UUID.randomUUID().toString()));
                    try {
                        putRecordDiskMemory((byte) 1, col + ":" + id, jsonHelper.toJson(doc).getBytes(java.nio.charset.StandardCharsets.UTF_8));
                    } catch (Exception ignored) {}
                }
            }
            for (var kvEntry : keyValueEngines.entrySet()) {
                String ns = kvEntry.getKey();
                for (var pair : kvEntry.getValue().getAll().entrySet()) {
                    try {
                        putRecordDiskMemory((byte) 2, ns + ":" + pair.getKey(), pair.getValue());
                    } catch (Exception ignored) {}
                }
            }
        } else if (this.storageMode.isJvmRam()) {
            try {
                if (this.offHeapPageManager != null) {
                    this.offHeapPageManager.close();
                    this.offHeapPageManager = null;
                }
            } catch (Exception ignored) {}
            try {
                if (this.memoryEngine != null) {
                    this.memoryEngine.close();
                    this.memoryEngine = null;
                }
            } catch (Exception ignored) {}
            deleteDiskPersistenceFiles();
        } else if (this.storageMode.isOffHeap()) {
            io.jettra.json.JettraJson jsonHelper = new io.jettra.json.JettraJson();
            for (var entry : documentEngines.entrySet()) {
                String col = entry.getKey();
                for (var doc : entry.getValue()) {
                    String id = String.valueOf(doc.getOrDefault("_id", java.util.UUID.randomUUID().toString()));
                    try {
                        putRecordOffHeap(col + ":" + id, jsonHelper.toJson(doc).getBytes(java.nio.charset.StandardCharsets.UTF_8));
                    } catch (Exception ignored) {}
                }
            }
        }
    }

    public JettraMemoryEngine getMemoryEngine() {
        if (!getStorageMode().isDiskMemory()) {
            return this.memoryEngine;
        }
        JettraMemoryEngine me = this.memoryEngine;
        if (me != null) {
            return me;
        }
        synchronized (this) {
            if (this.memoryEngine == null) {
                try {
                    Path memDir = Path.of(this.config.getStoragePath(), databaseName, "jettra_memory");
                    JettraMemoryConfig memConfig = JettraMemoryConfig.builder()
                        .storageDirectory(memDir)
                        .storeName(databaseName)
                        .autoGcEnabled(true)
                        .compactionThreshold(0.25)
                        .build();
                    this.memoryEngine = new JettraMemoryEngine(memConfig);
                } catch (Exception ex) {
                    System.err.printf("[JettraDatabase] Aviso: JettraMemory off-heap fallback: %s%n", ex.getMessage());
                }
            }
            return this.memoryEngine;
        }
    }

    public void putRecordDiskMemory(byte engineId, String key, byte[] payload) throws IOException {
        if (getStorageMode().isJvmRam()) {
            return;
        }
        JettraMemoryEngine me = getMemoryEngine();
        if (me != null && me.getStoreConnector() != null) {
            me.getStoreConnector().putRecord(engineId, key, payload);
            me.flush();
        }
    }

    public byte[] getRecordDiskMemory(byte engineId, String key) throws IOException {
        JettraMemoryEngine me = getMemoryEngine();
        if (me != null && me.getStoreConnector() != null) {
            var rec = me.getStoreConnector().getRecord(engineId, key);
            return rec != null ? rec.payload() : null;
        }
        return null;
    }

    public boolean deleteRecordDiskMemory(byte engineId, String key) throws IOException {
        JettraMemoryEngine me = getMemoryEngine();
        if (me != null && me.getStoreConnector() != null) {
            boolean deleted = me.getStoreConnector().deleteRecord(engineId, key);
            if (deleted) {
                me.flush();
            }
            return deleted;
        }
        return false;
    }

    public StorageMetrics getMemoryMetrics() {
        JettraMemoryEngine me = this.memoryEngine;
        return me != null ? me.getMetrics() : null;
    }

    public void putOffHeapBinary(String key, byte[] data) throws IOException {
        if (getStorageMode().isJvmRam()) {
            return;
        }
        if (getStorageMode().isOffHeap()) {
            putRecordOffHeap(key, data);
            return;
        }
        JettraMemoryEngine me = getMemoryEngine();
        if (me != null) {
            me.put(key, data);
            me.flush();
        }
    }

    public byte[] getOffHeapBinary(String key) throws IOException {
        if (getStorageMode().isOffHeap()) {
            return getRecordOffHeap(key);
        }
        JettraMemoryEngine me = getMemoryEngine();
        return me != null ? me.get(key) : null;
    }

    public boolean deleteOffHeapBinary(String key) throws IOException {
        if (getStorageMode().isOffHeap()) {
            return deleteRecordOffHeap(key);
        }
        JettraMemoryEngine me = getMemoryEngine();
        boolean deleted = me != null && me.delete(key);
        if (deleted) {
            me.flush();
        }
        return deleted;
    }

    public void putRecordOffHeap(String key, byte[] payload) {
        getOffHeapDatabaseStore().put(key, payload);
        if (getStorageMode().isOffHeap()) {
            try {
                OffHeapPageManager pm = getOffHeapPageManager();
                if (pm != null && payload != null) {
                    byte[] keyBytes = (key != null ? key : "").getBytes(StandardCharsets.UTF_8);
                    byte[] framed = new byte[4 + keyBytes.length + payload.length];
                    framed[0] = (byte) ((keyBytes.length >>> 24) & 0xFF);
                    framed[1] = (byte) ((keyBytes.length >>> 16) & 0xFF);
                    framed[2] = (byte) ((keyBytes.length >>> 8) & 0xFF);
                    framed[3] = (byte) (keyBytes.length & 0xFF);
                    System.arraycopy(keyBytes, 0, framed, 4, keyBytes.length);
                    System.arraycopy(payload, 0, framed, 4 + keyBytes.length, payload.length);
                    pm.appendRecordAndFlush(framed);
                }
            } catch (Exception ignored) {}
        }
    }

    public byte[] getRecordOffHeap(String key) {
        OffHeapSlottedMap store = this.offHeapDatabaseStore;
        return store != null ? store.get(key) : null;
    }

    public MemorySegment getRecordOffHeapSlice(String key) {
        OffHeapSlottedMap store = this.offHeapDatabaseStore;
        return store != null ? store.getSlice(key) : null;
    }

    public boolean deleteRecordOffHeap(String key) {
        OffHeapSlottedMap store = this.offHeapDatabaseStore;
        boolean removed = store != null && store.remove(key);
        if (removed && getStorageMode().isOffHeap()) {
            try {
                OffHeapPageManager pm = getOffHeapPageManager();
                if (pm != null) {
                    pm.appendRecordAndFlush(("TOMBSTONE:" + key).getBytes(StandardCharsets.UTF_8));
                }
            } catch (Exception ignored) {}
        }
        return removed;
    }

    public OffHeapSlottedMap getOffHeapDatabaseStore() {
        OffHeapSlottedMap store = this.offHeapDatabaseStore;
        if (store != null) {
            return store;
        }
        synchronized (this) {
            if (this.offHeapDatabaseStore == null) {
                this.offHeapDatabaseStore = new OffHeapSlottedMap();
            }
            return this.offHeapDatabaseStore;
        }
    }

    public OffHeapPageManager getOffHeapPageManager() {
        if (!getStorageMode().isOffHeap()) {
            return this.offHeapPageManager;
        }
        OffHeapPageManager pm = this.offHeapPageManager;
        if (pm != null || this.offHeapPageManagerInitialized) {
            return pm;
        }
        synchronized (this) {
            if (!this.offHeapPageManagerInitialized) {
                try {
                    Path baseDir = resolveWritableOffHeapBaseDir();
                    if (baseDir != null) {
                        Path offHeapPath = baseDir.resolve(databaseName).resolve(databaseName + "_offheap.pages");
                        if (offHeapPath.getParent() != null) {
                            Files.createDirectories(offHeapPath.getParent());
                        }
                        this.offHeapPageManager = new OffHeapPageManager(offHeapPath);
                    }
                } catch (Exception ex) {
                    String warnKey = String.valueOf(this.config != null ? this.config.getStoragePath() : "")
                            + "|" + ex.getMessage();
                    if (WARNED_OFFHEAP_FALLBACKS.add(warnKey)) {
                        System.err.printf("[JettraDatabase] Aviso: JettraStore-OffHeap page manager fallback: %s%n", ex.getMessage());
                    }
                } finally {
                    this.offHeapPageManagerInitialized = true;
                }
            }
            return this.offHeapPageManager;
        }
    }

    private Path resolveWritableOffHeapBaseDir() {
        List<Path> candidates = new ArrayList<>();
        if (this.config != null && this.config.getStoragePath() != null && !this.config.getStoragePath().isBlank()) {
            candidates.add(Path.of(this.config.getStoragePath().trim()));
        }
        String home = System.getProperty("user.home");
        if (home != null && !home.isBlank()) {
            candidates.add(Path.of(home, "jettra", "data"));
        }
        String tmp = System.getProperty("java.io.tmpdir");
        if (tmp != null && !tmp.isBlank()) {
            candidates.add(Path.of(tmp, "jettra-offheap-data"));
        }
        for (Path base : candidates) {
            try {
                Path dbSub = base.resolve(databaseName);
                Files.createDirectories(dbSub);
                if (Files.isDirectory(dbSub) && Files.isWritable(dbSub)) {
                    return base;
                }
            } catch (Exception ignored) {}
        }
        return null;
    }

    public JettraTransactionContext newTransactionContext(long txId) {
        return new JettraTransactionContext(txId);
    }

    public io.jettra.store.calc.JettraAggregation.AggregationResult aggregate(
            String collection, 
            List<String> groupByFields, 
            List<io.jettra.store.calc.JettraAggregation.AggregateSpec> specs) {
        DocumentEngine engine = getDocumentEngine(collection);
        return io.jettra.store.calc.JettraAggregation.aggregate(engine, groupByFields, specs);
    }

    public io.jettra.store.calc.JettraAggregation.AggregationResult aggregate(
            String collection, 
            String groupByField, 
            io.jettra.store.calc.JettraAggregation.AggregateSpec... specs) {
        List<String> groups = (groupByField != null && !groupByField.isBlank()) ? List.of(groupByField) : Collections.emptyList();
        return aggregate(collection, groups, List.of(specs));
    }

    // =========================================================================
    // GESTIÓN DE BUCKETS ILIMITADOS Y ESTRUCTURAS (NONE vs DEFINED)
    // =========================================================================

    private Path resolveBucketsCatalogFile() {
        return Path.of(config.getStoragePath(), databaseName + "_buckets.json");
    }

    private Path resolveDatabaseDirBucketsCatalogFile() {
        return getDatabaseDirectory().resolve(databaseName + "_buckets.json");
    }

    public final void loadBucketsFromDisk() {
        try {
            Path preferred = Files.exists(resolveDatabaseDirBucketsCatalogFile())
                    ? resolveDatabaseDirBucketsCatalogFile()
                    : resolveBucketsCatalogFile();
            List<JettraBucketSchema.BucketMetadata> loaded = JettraBucketSchema.loadBucketsCatalog(preferred);
            for (JettraBucketSchema.BucketMetadata meta : loaded) {
                bucketSchemas.put(meta.compositeKey(), meta);
                ensureEngineBucketAllocated(meta.engineType(), meta.bucketName());
            }
        } catch (Exception ignored) {}
    }

    /**
     * Recupera registros persistidos en directorios de bucket ({@code <dbDir>/buckets/<bucket>/page_*.jettra})
     * y, en ausencia de páginas {@code .jettra}, desde respaldos JSON heredados ({@code *.json}, {@code *_kv.json}).
     */
    public final void loadBucketRecordsFromDiskIfNeeded() {
        if (!isPersistentDiskMode()) {
            return;
        }
        try {
            Path bucketsDir = getDatabaseDirectory().resolve("buckets");
            if (!Files.isDirectory(bucketsDir)) {
                return;
            }
            JettraJson json = new JettraJson();
            List<Path> children;
            try (var stream = Files.list(bucketsDir)) {
                children = stream.toList();
            }

            // 1. Prioridad: directorios de bucket con páginas binarias .jettra y validación CRC32
            for (Path child : children) {
                if (!Files.isDirectory(child)) {
                    continue;
                }
                hydrateBucketFromPageDirectory(child, json);
            }

            // 2. Respaldo compatible: archivos planos .json / _kv.json si no existen páginas .jettra cargadas
            for (Path file : children) {
                if (!Files.isRegularFile(file)) {
                    continue;
                }
                String fname = file.getFileName().toString();
                if (fname.endsWith("_kv.json")) {
                    String rawName = fname.substring(0, fname.length() - "_kv.json".length());
                    String bucket = resolveExistingEngineName(keyValueEngines.keySet(), rawName);
                    if (bucket == null) {
                        JettraBucketSchema.BucketMetadata meta = findBucketMetadata(rawName);
                        bucket = meta != null ? meta.bucketName() : rawName;
                    }
                    var existingKv = keyValueEngines.get(bucket);
                    if (existingKv == null || existingKv.size() == 0) {
                        loadKvFileFromDisk(file, bucket);
                    }
                } else if (fname.endsWith(".json")) {
                    String rawName = fname.substring(0, fname.length() - ".json".length());
                    String bucket = resolveDocumentBucketName(rawName);
                    DocumentEngine existingDoc = getDocumentEngineIfPresent(bucket);
                    if (existingDoc == null || existingDoc.isEmpty()) {
                        loadDocumentArrayFileFromDisk(file, bucket, json);
                    }
                }
            }
        } catch (Exception ignored) {}
    }

    private void hydrateBucketFromPageDirectory(Path bucketDir, JettraJson json) {
        try {
            List<Path> pageFiles = JettraBucketPageStore.listSortedPageFiles(bucketDir);
            String dirName = bucketDir.getFileName().toString();
            JettraBucketSchema.BucketMetadata existingMeta = findBucketMetadata(dirName);
            String bucket = existingMeta != null ? existingMeta.bucketName() : resolveDocumentBucketName(dirName);
            if (pageFiles.isEmpty()) {
                return;
            }
            String detectedEngine = existingMeta != null ? existingMeta.engineType() : "DOCUMENT";
            List<JettraBucketPageStore.PageEntry> allEntries = new ArrayList<>();
            for (Path pf : pageFiles) {
                var pageResult = JettraBucketPageStore.readSinglePageFile(pf, detectedEngine);
                if (pageResult.engineType() != null && !pageResult.engineType().isBlank()) {
                    detectedEngine = pageResult.engineType();
                }
                if (pageResult.bucketName() != null && !pageResult.bucketName().isBlank() && existingMeta == null) {
                    bucket = pageResult.bucketName();
                }
                allEntries.addAll(pageResult.entries());
            }

            String normEngine = JettraBucketSchema.normalizeEngineType(detectedEngine);
            if (findBucketMetadata(bucket) == null) {
                JettraBucketSchema.BucketMetadata recovered = new JettraBucketSchema.BucketMetadata(
                        databaseName, normEngine, bucket, JettraBucketSchema.StructureType.NONE, List.of(), System.currentTimeMillis());
                bucketSchemas.put(recovered.compositeKey(), recovered);
            }
            if (allEntries.isEmpty()) {
                ensureEngineBucketAllocated(normEngine, bucket);
                return;
            }

            switch (normEngine) {
                case "KEY_VALUE" -> {
                    var kvEng = getKeyValueEngine(bucket);
                    if (kvEng.size() == 0) {
                        for (var entry : allEntries) {
                            kvEng.applyReplicatedPut(entry.key(), entry.payload());
                        }
                    }
                }
                case "VECTOR" -> {
                    VectorEngine existingVec = vectorEngines.get(bucket);
                    if (existingVec == null || existingVec.size() == 0) {
                        for (var entry : allEntries) {
                            JsonObject obj = json.fromJson(new String(entry.payload(), StandardCharsets.UTF_8), JsonObject.class);
                            if (obj != null && obj.get("vector") instanceof JsonArray arr) {
                                int dims = obj.get("dimensions") instanceof Number n ? n.intValue() : arr.size();
                                VectorEngine ve = getVectorEngine(bucket, Math.max(1, dims));
                                float[] vec = new float[arr.size()];
                                for (int i = 0; i < arr.size(); i++) {
                                    Object val = arr.get(i);
                                    vec[i] = val instanceof Number num ? num.floatValue() : 0f;
                                }
                                ve.index(entry.key(), vec);
                            }
                        }
                    }
                }
                case "GRAPH" -> {
                    GraphEngine ge = getGraphEngine(bucket);
                    if (ge.size() == 0) {
                        for (var entry : allEntries) {
                            ge.addVertex(entry.key());
                            JsonObject obj = json.fromJson(new String(entry.payload(), StandardCharsets.UTF_8), JsonObject.class);
                            if (obj != null && obj.get("edges") instanceof JsonArray arr) {
                                for (int i = 0; i < arr.size(); i++) {
                                    if (arr.get(i) instanceof JsonObject eo) {
                                        String target = eo.getAsString("target");
                                        String label = eo.has("label") ? eo.getAsString("label") : "";
                                        if (target != null && !target.isBlank()) {
                                            ge.addEdge(entry.key(), target, label, Map.of());
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                case "TIMESERIES" -> {
                    TimeSeriesEngine te = getTimeSeriesEngine(bucket);
                    if (te.size() == 0) {
                        for (var entry : allEntries) {
                            try {
                                long ts = Long.parseLong(entry.key());
                                double v = Double.parseDouble(new String(entry.payload(), StandardCharsets.UTF_8).trim());
                                te.record(ts, v);
                            } catch (NumberFormatException ignored) {}
                        }
                    }
                }
                case "GEOSPATIAL" -> {
                    GeospatialEngine geo = getGeospatialEngine(bucket);
                    if (geo.size() == 0) {
                        for (var entry : allEntries) {
                            JsonObject obj = json.fromJson(new String(entry.payload(), StandardCharsets.UTF_8), JsonObject.class);
                            if (obj != null && obj.get("lat") instanceof Number lat && obj.get("lon") instanceof Number lon) {
                                geo.insertPoint(entry.key(), lat.doubleValue(), lon.doubleValue());
                            }
                        }
                    }
                }
                case "COLUMNAR" -> {
                    ColumnarEngine ce = getColumnarEngine(bucket);
                    if (ce.size() == 0) {
                        for (var entry : allEntries) {
                            JsonObject obj = json.fromJson(new String(entry.payload(), StandardCharsets.UTF_8), JsonObject.class);
                            if (obj != null) {
                                Map<String, List<Double>> numCols = new LinkedHashMap<>();
                                Map<String, List<String>> txtCols = new LinkedHashMap<>();
                                if (obj.get("numericColumns") instanceof JsonObject nc) {
                                    for (String key : nc.keySet()) {
                                        if (nc.get(key) instanceof JsonArray arr) {
                                            List<Double> list = new ArrayList<>(arr.size());
                                            for (int i = 0; i < arr.size(); i++) {
                                                list.add(arr.get(i) instanceof Number n ? n.doubleValue() : 0.0);
                                            }
                                            numCols.put(key, list);
                                        }
                                    }
                                }
                                if (obj.get("textColumns") instanceof JsonObject tc) {
                                    for (String key : tc.keySet()) {
                                        if (tc.get(key) instanceof JsonArray arr) {
                                            List<String> list = new ArrayList<>(arr.size());
                                            for (int i = 0; i < arr.size(); i++) {
                                                list.add(arr.get(i) != null ? String.valueOf(arr.get(i)) : "");
                                            }
                                            txtCols.put(key, list);
                                        }
                                    }
                                }
                                int rc = obj.get("rowCount") instanceof Number n ? n.intValue() : 0;
                                ce.appendBatch(numCols, txtCols, rc);
                            }
                        }
                    }
                }
                default -> {
                    DocumentEngine existingDoc = getDocumentEngineIfPresent(bucket);
                    if (existingDoc == null || existingDoc.isEmpty()) {
                        DocumentEngine docEng = getDocumentEngine(bucket);
                        Map<String, Map<String, Object>> batch = new LinkedHashMap<>(Math.min(allEntries.size(), 5000));
                        for (var entry : allEntries) {
                            @SuppressWarnings("unchecked")
                            Map<String, Object> parsed = json.fromJson(new String(entry.payload(), StandardCharsets.UTF_8), Map.class);
                            if (parsed != null) {
                                parsed.putIfAbsent("_id", entry.key());
                                batch.put(entry.key(), parsed);
                                if (batch.size() >= 5000) {
                                    docEng.applyReplicatedBatch(batch);
                                    batch.clear();
                                }
                            }
                        }
                        if (!batch.isEmpty()) {
                            docEng.applyReplicatedBatch(batch);
                        }
                    }
                }
            }
        } catch (Exception ex) {
            System.err.printf("[JettraDatabase:%s] Error recuperando páginas .jettra en '%s': %s%n",
                    databaseName, bucketDir, ex.getMessage());
        }
    }

    /**
     * Sincroniza todos los índices cargados desde disco o instantánea con los registros presentes
     * en los motores en memoria / páginas {@code .jettra}, asegurando consistencia tras reinicios.
     */
    public synchronized void synchronizeLoadedIndexesWithEngines() {
        if (indexManager == null) {
            return;
        }
        if (isPersistentDiskMode()) {
            indexManager.loadPerBucketIndexesFromDisk();
        }
        boolean updated = false;
        for (JettraIndexManager.IndexInfo info : indexManager.listIndexes(null)) {
            if (info == null || info.bucket() == null) continue;
            DocumentEngine docEng = getDocumentEngineIfPresent(info.bucket());
            if (docEng != null && (!docEng.isEmpty() && (indexManager.needsPopulation(info.name()) || docEng.count() != info.entriesCount()))) {
                indexManager.rebuildIndex(info.name(), docEng);
                updated = true;
            }
        }
        if (updated && isPersistentDiskMode()) {
            indexManager.saveIndexesAndSequencesToDisk();
        }
    }

    public JettraBucketPageStore.BucketPageStats getBucketPageStats(String bucketName) {
        if (bucketName == null || bucketName.isBlank()) {
            return new JettraBucketPageStore.BucketPageStats("", "DOCUMENT", "", 0, 0L, 0L, true, List.of());
        }
        String clean = resolveDocumentBucketName(bucketName.trim());
        var meta = findBucketMetadata(clean);
        String engineType = meta != null ? JettraBucketSchema.normalizeEngineType(meta.engineType()) : getEngineType(clean);
        if (isPersistentDiskMode()) {
            JettraBucketPageStore.BucketPageStats diskStats =
                    JettraBucketPageStore.inspectBucket(getDatabaseDirectory(), clean, engineType);
            if (diskStats.pageCount() > 0 || Files.isDirectory(JettraBucketPageStore.resolveBucketDirectory(getDatabaseDirectory(), clean))) {
                return diskStats;
            }
        }
        JettraBucketPageStore.BucketPageStats remote = remoteBucketPageStats.get(clean.toLowerCase(Locale.ROOT));
        if (remote != null) {
            return remote;
        }
        long count = getRecordCount(clean);
        String dirHint = isPersistentDiskMode()
                ? JettraBucketPageStore.resolveBucketDirectory(getDatabaseDirectory(), clean).toAbsolutePath().normalize().toString()
                : "JVM-RAM (volatile)";
        return new JettraBucketPageStore.BucketPageStats(clean, engineType, dirHint, 0, count, 0L, true, List.of());
    }

    public List<JettraBucketPageStore.BucketPageStats> listBucketPageStats() {
        List<JettraBucketPageStore.BucketPageStats> stats = new ArrayList<>();
        for (String bucket : getAllBucketNames()) {
            stats.add(getBucketPageStats(bucket));
        }
        return stats;
    }

    private void loadDocumentArrayFileFromDisk(Path docFile, String bucketName, JettraJson json) {
        try (FileChannel channel = FileChannel.open(docFile, StandardOpenOption.READ);
             Arena arena = Arena.ofConfined()) {
            long size = channel.size();
            if (size <= 2) return;
            MemorySegment seg = channel.map(FileChannel.MapMode.READ_ONLY, 0, size, arena);
            PanamaOffHeapScanner scanner = new PanamaOffHeapScanner(seg, size);
            scanner.skipWhitespace();
            if (scanner.peek() == '[') {
                parseDocumentArrayIntoEngine(scanner, bucketName, json, false);
            }
        } catch (Exception ignored) {}
    }

    private void loadKvFileFromDisk(Path kvFile, String bucketName) {
        try (FileChannel channel = FileChannel.open(kvFile, StandardOpenOption.READ);
             Arena arena = Arena.ofConfined()) {
            long size = channel.size();
            if (size <= 2) return;
            MemorySegment seg = channel.map(FileChannel.MapMode.READ_ONLY, 0, size, arena);
            PanamaOffHeapScanner scanner = new PanamaOffHeapScanner(seg, size);
            scanner.skipWhitespace();
            if (scanner.peek() == '{') {
                scanner.read();
                var kvEng = getKeyValueEngine(bucketName);
                while (scanner.hasMore() && scanner.peek() != '}') {
                    scanner.skipWhitespaceAndSeparators();
                    if (scanner.peek() == '}') break;
                    String k = scanner.readQuotedString();
                    if (k == null) break;
                    scanner.skipWhitespaceAndSeparators();
                    String b64 = scanner.readCachedValueString();
                    if (b64 != null) {
                        byte[] valBytes;
                        try {
                            valBytes = Base64.getDecoder().decode(b64);
                        } catch (IllegalArgumentException ex) {
                            valBytes = b64.getBytes(StandardCharsets.UTF_8);
                        }
                        kvEng.applyReplicatedPut(k, valBytes);
                    } else {
                        scanner.skipValue();
                    }
                }
            }
        } catch (Exception ignored) {}
    }

    private void parseDocumentArrayIntoEngine(PanamaOffHeapScanner scanner, String colName, JettraJson json, boolean clearExisting) {
        scanner.read();
        var docEng = getDocumentEngine(colName);
        if (clearExisting) {
            docEng.applyReplicatedClear();
        }
        Map<String, Map<String, Object>> batch = new HashMap<>(5000);
        boolean hasColIndexes = !indexManager.listIndexes(colName).isEmpty();
        long docCount = 0;

        while (scanner.hasMore() && scanner.peek() != ']') {
            scanner.skipWhitespaceAndSeparators();
            if (scanner.peek() == ']') break;
            if ((++docCount & 0x3FFF) == 0 && isHeapCriticallyLow()) {
                triggerLowMemoryRingGuard();
                scanner.skipToArrayEnd();
                break;
            }
            io.jettra.collections.map.UnifiedMap<String, Object> map = scanner.readDocumentObject(json);
            if (map != null) {
                Object rawId = map.get("_id");
                String id = (rawId != null) ? rawId.toString() : UUID.randomUUID().toString();
                map.put("_id", id);
                batch.put(id, map);
                if (batch.size() >= 5000) {
                    docEng.applyReplicatedBatch(batch);
                    if (hasColIndexes) {
                        for (var entry : batch.entrySet()) {
                            indexManager.onDocumentInsert(colName, entry.getKey(), entry.getValue());
                        }
                    }
                    batch.clear();
                }
            } else {
                scanner.skipValue();
            }
        }
        if (!batch.isEmpty()) {
            docEng.applyReplicatedBatch(batch);
            if (hasColIndexes) {
                for (var entry : batch.entrySet()) {
                    indexManager.onDocumentInsert(colName, entry.getKey(), entry.getValue());
                }
            }
            batch.clear();
        }
        scanner.skipWhitespace();
        if (scanner.peek() == ']') scanner.read();
    }

    public synchronized void saveBucketsToDisk() {
        if (!isPersistentDiskMode()) {
            return;
        }
        try {
            JettraBucketSchema.saveBucketsCatalog(resolveBucketsCatalogFile(), bucketSchemas.values());
            JettraBucketSchema.saveBucketsCatalog(resolveDatabaseDirBucketsCatalogFile(), bucketSchemas.values());
        } catch (Exception ex) {
            System.err.printf("[JettraDatabase:%s] Aviso persistiendo catálogo de buckets: %s%n", databaseName, ex.getMessage());
        }
    }

    private void ensureEngineBucketAllocated(String engineType, String bucketName) {
        if (bucketName == null || bucketName.isBlank()) return;
        String norm = JettraBucketSchema.normalizeEngineType(engineType);
        switch (norm) {
            case "VECTOR" -> getVectorEngine(bucketName, 3);
            case "GRAPH" -> getGraphEngine(bucketName);
            case "TIMESERIES" -> getTimeSeriesEngine(bucketName);
            case "KEY_VALUE" -> getKeyValueEngine(bucketName);
            case "COLUMNAR" -> getColumnarEngine(bucketName);
            case "GEOSPATIAL" -> getGeospatialEngine(bucketName);
            default -> getDocumentEngine(bucketName);
        }
    }

    /**
     * Crea o actualiza un bucket dentro de un engine específico de esta base de datos,
     * soportando buckets ilimitados con estructura {@code NONE} o {@code DEFINED}.
     */
    public synchronized JettraBucketSchema.BucketMetadata createBucket(
            String engineType,
            String bucketName,
            JettraBucketSchema.StructureType structureType,
            List<JettraBucketSchema.AttributeRule> attributes) {
        assertWritable();
        return applyReplicatedBucket(engineType, bucketName, structureType, attributes);
    }

    /**
     * Registra o actualiza un bucket y su esquema en almacenamiento local (usado tanto por el primario
     * tras validar escritura como por réplicas secundarias al aplicar tramas Raft {@code TYPE_CREATE_ENGINE}).
     */
    public synchronized JettraBucketSchema.BucketMetadata applyReplicatedBucket(
            String engineType,
            String bucketName,
            JettraBucketSchema.StructureType structureType,
            List<JettraBucketSchema.AttributeRule> attributes) {
        if (bucketName == null || bucketName.isBlank()) {
            throw new IllegalArgumentException("El nombre del bucket es obligatorio.");
        }
        String normEngine = JettraBucketSchema.normalizeEngineType(engineType);
        JettraBucketSchema.StructureType effectiveType = structureType != null ? structureType : JettraBucketSchema.StructureType.NONE;
        List<JettraBucketSchema.AttributeRule> effectiveAttrs =
                (effectiveType == JettraBucketSchema.StructureType.DEFINED && attributes != null)
                        ? attributes : List.of();
        if (effectiveType == JettraBucketSchema.StructureType.DEFINED && effectiveAttrs.isEmpty()) {
            throw new IllegalArgumentException("Un bucket con estructura DEFINED debe definir al menos un atributo.");
        }
        JettraBucketSchema.BucketMetadata meta = new JettraBucketSchema.BucketMetadata(
                databaseName, normEngine, bucketName.trim(), effectiveType, effectiveAttrs, System.currentTimeMillis());
        bucketSchemas.put(meta.compositeKey(), meta);
        ensureEngineBucketAllocated(normEngine, bucketName.trim());
        saveBucketsToDisk();
        saveToDisk();
        return meta;
    }

    public synchronized boolean dropBucket(String engineType, String bucketName) {
        assertWritable();
        if (bucketName == null || bucketName.isBlank()) return false;
        String targetName = resolveDocumentBucketName(bucketName);
        String key = JettraBucketSchema.buildKey(engineType, targetName);
        boolean removedMeta = bucketSchemas.remove(key) != null;
        if (!removedMeta) {
            var meta = findBucketMetadata(targetName);
            if (meta != null) {
                removedMeta = bucketSchemas.remove(meta.compositeKey()) != null;
            }
        }
        boolean removedCol = dropBucket(targetName);
        if (removedMeta || removedCol) {
            saveBucketsToDisk();
            saveToDisk();
        }
        return removedMeta || removedCol;
    }

    public JettraBucketSchema.BucketMetadata getBucketMetadata(String engineType, String bucketName) {
        if (bucketName == null || bucketName.isBlank()) return null;
        JettraBucketSchema.BucketMetadata exact = bucketSchemas.get(JettraBucketSchema.buildKey(engineType, bucketName));
        if (exact != null) return exact;
        return findBucketMetadata(bucketName);
    }

    public JettraBucketSchema.BucketMetadata findBucketMetadata(String bucketName) {
        if (bucketName == null || bucketName.isBlank()) return null;
        for (JettraBucketSchema.BucketMetadata m : bucketSchemas.values()) {
            if (m.bucketName().equalsIgnoreCase(bucketName.trim())) {
                return m;
            }
        }
        return null;
    }

    public List<JettraBucketSchema.BucketMetadata> listBuckets() {
        List<JettraBucketSchema.BucketMetadata> out = new ArrayList<>(bucketSchemas.values());
        out.sort(Comparator.comparing(JettraBucketSchema.BucketMetadata::engineType)
                .thenComparing(JettraBucketSchema.BucketMetadata::bucketName, String.CASE_INSENSITIVE_ORDER));
        return out;
    }

    public List<JettraBucketSchema.BucketMetadata> listBucketsByEngine(String engineType) {
        String norm = JettraBucketSchema.normalizeEngineType(engineType);
        List<JettraBucketSchema.BucketMetadata> out = new ArrayList<>();
        for (JettraBucketSchema.BucketMetadata m : bucketSchemas.values()) {
            if (m.engineType().equalsIgnoreCase(norm)) {
                out.add(m);
            }
        }
        out.sort(Comparator.comparing(JettraBucketSchema.BucketMetadata::bucketName, String.CASE_INSENSITIVE_ORDER));
        return out;
    }

    public JettraBucketSchema.ValidationResult validateBucketRecord(String engineType, String bucketName, Map<String, Object> record) {
        JettraBucketSchema.BucketMetadata meta = getBucketMetadata(engineType, bucketName);
        return JettraBucketSchema.validateRecord(meta, record);
    }

    /**
     * Inserta un nuevo registro en un bucket generando automáticamente un {@link JettraId} si no se indica ID,
     * validando estrictamente la unicidad de clave primaria (rechaza duplicados) y aplicando validación de estructura.
     */
    public synchronized String insertBucketRecord(String engineType, String bucketName, String id, Map<String, Object> record) {
        assertWritable();
        JettraBucketSchema.ValidationResult val = validateBucketRecord(engineType, bucketName, record);
        if (!val.valid()) {
            throw new IllegalArgumentException("Validación de estructura fallida para bucket '" + bucketName + "': " + val.getSummary());
        }
        String effectiveId = resolveJettraId(bucketName, id, record);
        Map<String, Object> payload = new LinkedHashMap<>();
        if (record != null) payload.putAll(record);
        payload.put("_id", effectiveId);
        payload.put("_version", Math.max(1L, extractDocumentVersion(payload)));
        payload.put("_updatedAt", java.time.Instant.now().toString());

        DocumentEngine docEngine = getDocumentEngine(bucketName.trim());
        if (docEngine.findById(effectiveId) != null) {
            throw new IllegalStateException("[PRIMARY KEY VIOLATION] Ya existe un registro con el identificador '"
                    + effectiveId + "' en el bucket '" + bucketName.trim() + "'.");
        }

        indexManager.prepareAndValidateForInsert(bucketName.trim(), effectiveId, payload);
        docEngine.insertStrict(effectiveId, payload);
        indexManager.onDocumentInsert(bucketName.trim(), effectiveId, payload);
        saveToDisk();
        return effectiveId;
    }

    /**
     * Inserta o actualiza un registro en un bucket aplicando validación de estructura ({@code NONE}/{@code DEFINED}),
     * manteniendo coherentes los índices secundarios del bucket, incrementando atómicamente {@code _version}
     * en cada actualización y persistiendo en disco.
     */
    public synchronized String upsertBucketRecord(String engineType, String bucketName, String id, Map<String, Object> record) {
        assertWritable();
        JettraBucketSchema.ValidationResult val = validateBucketRecord(engineType, bucketName, record);
        if (!val.valid()) {
            throw new IllegalArgumentException("Validación de estructura fallida para bucket '" + bucketName + "': " + val.getSummary());
        }
        String effectiveId = resolveJettraId(bucketName, id, record);
        Map<String, Object> payload = new LinkedHashMap<>();
        if (record != null) payload.putAll(record);
        payload.put("_id", effectiveId);

        // Autogenerar valores AUTO_INCREMENT y validar índices numéricos / UNIQUE
        indexManager.prepareAndValidateForInsert(bucketName.trim(), effectiveId, payload);

        DocumentEngine docEngine = getDocumentEngine(bucketName.trim());
        Map<String, Object> previous = docEngine.findById(effectiveId);
        String nowIso = java.time.Instant.now().toString();
        if (previous != null) {
            long prevVersion = Math.max(1L, extractDocumentVersion(previous));
            long incomingVersion = extractDocumentVersion(payload);
            long nextVersion = Math.max(prevVersion + 1L, incomingVersion);
            payload.put("_version", nextVersion);
            payload.put("_updatedAt", nowIso);
            indexManager.onDocumentDelete(bucketName.trim(), effectiveId, previous);
            docEngine.update(effectiveId, payload);
        } else {
            payload.put("_version", Math.max(1L, extractDocumentVersion(payload)));
            payload.put("_updatedAt", nowIso);
            docEngine.insert(effectiveId, payload);
        }
        indexManager.onDocumentInsert(bucketName.trim(), effectiveId, payload);
        saveToDisk();
        return effectiveId;
    }

    /**
     * Extrae de forma segura el número de versión ({@code _version}) de un documento.
     * Retorna {@code 0L} si no existe o no es numérico.
     */
    public static long extractDocumentVersion(Map<String, Object> doc) {
        if (doc == null) return 0L;
        Object raw = doc.get("_version");
        if (raw instanceof Number n) {
            return Math.max(0L, n.longValue());
        }
        if (raw != null) {
            try {
                return Math.max(0L, (long) Double.parseDouble(String.valueOf(raw).trim()));
            } catch (Exception ignored) {}
        }
        return 0L;
    }

    private String resolveJettraId(String bucketName, String id, Map<String, Object> record) {
        if (id != null && !id.isBlank()) {
            return id.trim();
        }
        if (record != null && record.get("_id") != null && !String.valueOf(record.get("_id")).isBlank()) {
            return String.valueOf(record.get("_id")).trim();
        }
        return JettraId.generate(databaseName, bucketName != null ? bucketName.trim() : "").toHexString();
    }

    public synchronized boolean deleteBucketRecord(String engineType, String bucketName, String id) {
        assertWritable();
        if (bucketName == null || id == null) return false;
        DocumentEngine docEngine = getDocumentEngine(bucketName.trim());
        Map<String, Object> previous = docEngine.findById(id);
        boolean deleted = docEngine.delete(id);
        if (deleted) {
            indexManager.onDocumentDelete(bucketName.trim(), id, previous);
            saveToDisk();
        }
        return deleted;
    }

}
