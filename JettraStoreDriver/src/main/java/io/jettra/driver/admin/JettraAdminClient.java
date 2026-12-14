package io.jettra.driver.admin;

import io.jettra.driver.JettraClient;
import io.jettra.store.backup.BackupManager;
import io.jettra.store.core.JettraBucketSchema;
import io.jettra.store.core.JettraDatabase;
import io.jettra.store.core.StorageMode;
import io.jettra.store.engine.index.JettraIndexManager;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/**
 * Cliente de administración para operaciones de Backup en caliente (formato compacto {@code .jettraback}),
 * Restauración y gestión de topología de clúster en JettraStore.
 */
public final class JettraAdminClient {
    private final String sessionToken;
    private final JettraClient client;
    private final HttpClient httpClient;

    public record AdminResult(boolean success, String message, long durationMs) {}

    public JettraAdminClient(String sessionToken) {
        this(sessionToken, null);
    }

    public JettraAdminClient(String sessionToken, JettraClient client) {
        this.sessionToken = sessionToken;
        this.client = client;
        this.httpClient = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(5))
            .build();
    }

    /**
     * Exporta una base de datos en memoria/disco al formato binario compacto {@code .jettraback}
     * ({@code JTBK0001} + tabla columnar + compresión GZIP).
     */
    public JettrabackCodec.EncodedBackup exportJettraback(JettraDatabase database, boolean includeSecondaryIndexes) throws IOException {
        if (database == null) {
            throw new IllegalArgumentException("La base de datos no puede ser nula.");
        }
        database.flushMemTable();

        String dbName = database.getDatabaseName();
        String storageMode = database.getStorageMode() != null ? database.getStorageMode().getCode() : "OFF-HEAP";
        String exportedBy = resolveAuthor();

        List<Map<String, Object>> bucketMetaList = new ArrayList<>();
        Map<String, List<Map<String, Object>>> recordsByBucket = new LinkedHashMap<>();

        Map<String, JettraBucketSchema.BucketMetadata> metaByBucket = new LinkedHashMap<>();
        try {
            List<JettraBucketSchema.BucketMetadata> listed = (client != null)
                    ? client.listBuckets(dbName)
                    : database.listBuckets();
            if (listed != null) {
                for (JettraBucketSchema.BucketMetadata bm : listed) {
                    if (bm != null && bm.bucketName() != null && !bm.bucketName().isBlank()) {
                        metaByBucket.putIfAbsent(bm.bucketName(), bm);
                    }
                }
            }
        } catch (Exception ignored) {}

        Set<String> allBucketNames = new LinkedHashSet<>(metaByBucket.keySet());
        try {
            allBucketNames.addAll(database.getAllBucketNames());
        } catch (Exception ignored) {}
        try {
            allBucketNames.addAll(database.getDocumentEngineNames());
        } catch (Exception ignored) {}

        JettraIndexManager indexManager = database.getIndexManager();

        for (String bucketName : allBucketNames) {
            if (bucketName == null || bucketName.isBlank()) continue;
            JettraBucketSchema.BucketMetadata bm = metaByBucket.get(bucketName);
            String engineType = bm != null ? bm.engineType() : "DOCUMENT";
            String structureType = bm != null && bm.structureType() != null ? bm.structureType().name() : "NONE";

            Map<String, Object> bMap = new LinkedHashMap<>();
            bMap.put("bucketName", bucketName);
            bMap.put("engineType", engineType);
            bMap.put("structureType", structureType);

            List<Map<String, Object>> attrList = new ArrayList<>();
            if (bm != null && bm.attributes() != null) {
                for (JettraBucketSchema.AttributeRule attr : bm.attributes()) {
                    Map<String, Object> am = new LinkedHashMap<>();
                    am.put("atribute_name", attr.atribute_name());
                    am.put("type_atribute", attr.type_atribute());
                    am.put("jettra_rules", attr.jettra_rules());
                    am.put("description", attr.description());
                    attrList.add(am);
                }
            }
            if (!attrList.isEmpty()) {
                bMap.put("attributes", attrList);
            }

            if (includeSecondaryIndexes && indexManager != null) {
                List<Map<String, Object>> idxList = new ArrayList<>();
                try {
                    List<JettraIndexManager.IndexInfo> indexes = indexManager.listIndexes(bucketName);
                    if (indexes != null) {
                        for (JettraIndexManager.IndexInfo idx : indexes) {
                            Map<String, Object> im = new LinkedHashMap<>();
                            im.put("name", idx.name());
                            im.put("field", idx.field());
                            im.put("type", idx.type());
                            im.put("unique", idx.unique());
                            idxList.add(im);
                        }
                    }
                } catch (Exception ignored) {}
                if (!idxList.isEmpty()) {
                    bMap.put("indexes", idxList);
                }
            }
            bucketMetaList.add(bMap);

            List<Map<String, Object>> bucketRecords = new ArrayList<>();
            if (client != null) {
                try {
                    List<Map<String, Object>> liveRecs = client.findAllBucketRecords(dbName, bucketName);
                    if (liveRecs != null && !liveRecs.isEmpty()) {
                        bucketRecords.addAll(liveRecs);
                    }
                } catch (Exception ignored) {}
            }
            if (bucketRecords.isEmpty()) {
                var docEng = database.getDocumentEngineIfPresent(bucketName);
                if (docEng != null) {
                    for (Map<String, Object> doc : docEng) {
                        if (doc != null && !doc.isEmpty()) {
                            bucketRecords.add(new LinkedHashMap<>(doc));
                        }
                    }
                }
            }
            if (!bucketRecords.isEmpty()) {
                recordsByBucket.put(bucketName, bucketRecords);
            }
        }

        return JettrabackCodec.encode(dbName, exportedBy, storageMode, bucketMetaList, recordsByBucket);
    }

    /**
     * Exporta una base de datos por nombre al formato binario compacto {@code .jettraback}.
     */
    public JettrabackCodec.EncodedBackup exportJettraback(String databaseName) throws IOException {
        JettraDatabase db = resolveDatabase(databaseName);
        if (db == null) {
            throw new IllegalArgumentException("Base de datos '" + databaseName + "' no encontrada.");
        }
        return exportJettraback(db, true);
    }

    /**
     * Ejecuta una copia de seguridad programática de la base de datos a la ruta especificada
     * en formato compacto {@code .jettraback}.
     */
    public AdminResult backupDatabase(JettraDatabase database, Path targetPath) {
        long start = System.currentTimeMillis();
        try {
            if (database == null) {
                return new AdminResult(false, "Base de datos nula", 0L);
            }
            Path resolvedTarget = resolveTargetFile(targetPath, database.getDatabaseName(), false);
            if (resolvedTarget.getParent() != null) {
                Files.createDirectories(resolvedTarget.getParent());
            }
            JettrabackCodec.EncodedBackup encoded = exportJettraback(database, true);
            Files.write(resolvedTarget, encoded.bytes());
            long dur = System.currentTimeMillis() - start;
            return new AdminResult(
                    true,
                    String.format(Locale.ROOT,
                            "Backup .jettraback completed to: %s (%d bytes, %d buckets, %d registros, ahorro %.1f%%)",
                            resolvedTarget, encoded.bytes().length, encoded.bucketCount(),
                            encoded.totalRecords(), encoded.spaceSavedPercent()),
                    dur
            );
        } catch (IOException e) {
            return new AdminResult(false, "Backup failed: " + e.getMessage(), System.currentTimeMillis() - start);
        }
    }

    /**
     * Ejecuta una copia de seguridad programática con opciones configurables generando
     * {@code <databaseName><yyyyMMddHHmmss>.jettraback}.
     */
    public BackupResult backupDatabase(String databaseName, BackupOptions options) {
        long start = System.currentTimeMillis();
        if (databaseName == null || databaseName.isBlank()) {
            return new BackupResult(false, "", 0L, 0L, "El nombre de la base de datos no puede estar vacío");
        }
        BackupOptions opts = (options != null) ? options : BackupOptions.builder().build();

        try {
            Path targetDir = JettrabackCodec.resolveUserPath(opts.targetDirectory());
            if (!Files.exists(targetDir)) {
                Files.createDirectories(targetDir);
            }

            String filename = JettrabackCodec.buildFileName(databaseName);
            Path targetPath = targetDir.resolve(filename);

            JettraDatabase db = resolveDatabase(databaseName);
            if (db == null) {
                return new BackupResult(false, "", System.currentTimeMillis() - start, 0L,
                        "Base de datos '" + databaseName + "' no encontrada.");
            }

            JettrabackCodec.EncodedBackup encoded = exportJettraback(db, opts.includeSecondaryIndexes());
            Files.write(targetPath, encoded.bytes());
            long dur = System.currentTimeMillis() - start;
            String msg = String.format(Locale.ROOT,
                    "Backup .jettraback completado exitosamente (%d buckets, %d registros, ahorro %.1f%%)",
                    encoded.bucketCount(), encoded.totalRecords(), encoded.spaceSavedPercent());
            return new BackupResult(true, targetPath.toAbsolutePath().toString(), dur, encoded.bytes().length, msg);
        } catch (Exception e) {
            long dur = System.currentTimeMillis() - start;
            return new BackupResult(false, "", dur, 0L, "Error en backup: " + e.getMessage());
        }
    }

    /**
     * Ejecuta una copia de seguridad programática de la base de datos hacia una ruta fija
     * en formato compacto {@code .jettraback}.
     */
    public BackupResult backupDatabase(String databaseName, Path targetPath) {
        long start = System.currentTimeMillis();
        try {
            JettraDatabase db = resolveDatabase(databaseName);
            if (db == null) {
                return new BackupResult(false, "", System.currentTimeMillis() - start, 0L,
                        "Base de datos '" + databaseName + "' no encontrada.");
            }
            Path resolvedTarget = resolveTargetFile(targetPath, databaseName, true);
            if (resolvedTarget.getParent() != null && !Files.exists(resolvedTarget.getParent())) {
                Files.createDirectories(resolvedTarget.getParent());
            }
            JettrabackCodec.EncodedBackup encoded = exportJettraback(db, true);
            Files.write(resolvedTarget, encoded.bytes());
            long dur = System.currentTimeMillis() - start;
            String msg = String.format(Locale.ROOT,
                    "Backup .jettraback completado exitosamente (%d buckets, %d registros, ahorro %.1f%%)",
                    encoded.bucketCount(), encoded.totalRecords(), encoded.spaceSavedPercent());
            return new BackupResult(true, resolvedTarget.toAbsolutePath().toString(), dur, encoded.bytes().length, msg);
        } catch (Exception e) {
            long dur = System.currentTimeMillis() - start;
            return new BackupResult(false, targetPath != null ? targetPath.toAbsolutePath().toString() : "",
                    dur, 0L, "Error en backup: " + e.getMessage());
        }
    }

    /**
     * Restaura una base de datos objetivo a partir de un archivo {@code .jettraback}
     * (con compatibilidad de respaldo para archivos físicos heredados {@code JETTRAST}).
     */
    public AdminResult restoreDatabase(Path sourceSnapshot, JettraDatabase targetDatabase) {
        long start = System.currentTimeMillis();
        try {
            if (sourceSnapshot == null || !Files.exists(sourceSnapshot)) {
                return new AdminResult(false, "Archivo de respaldo no existe: " + sourceSnapshot,
                        System.currentTimeMillis() - start);
            }
            if (targetDatabase == null) {
                return new AdminResult(false, "Base de datos destino nula", System.currentTimeMillis() - start);
            }
            byte[] raw = Files.readAllBytes(sourceSnapshot);
            if (JettrabackCodec.hasValidMagic(raw)) {
                RestoreStats stats = applyJettrabackBytes(raw, targetDatabase);
                long dur = System.currentTimeMillis() - start;
                return new AdminResult(true,
                        String.format(Locale.ROOT,
                                "Restore .jettraback completed from: %s (%d buckets, %d registros)",
                                sourceSnapshot, stats.buckets(), stats.records()),
                        dur);
            }
            if (isLegacyPhysicalSnapshot(raw)) {
                boolean res = BackupManager.restoreDatabase(sourceSnapshot, targetDatabase);
                long dur = System.currentTimeMillis() - start;
                return new AdminResult(res, "Restore completed from legacy snapshot: " + sourceSnapshot, dur);
            }
            return new AdminResult(false,
                    "Formato de respaldo inválido: se requiere un archivo .jettraback válido (cabecera JTBK0001).",
                    System.currentTimeMillis() - start);
        } catch (Exception e) {
            return new AdminResult(false, "Restore failed: " + e.getMessage(), System.currentTimeMillis() - start);
        }
    }

    /**
     * Restaura una base de datos especificada a partir de la ruta de un archivo {@code .jettraback}.
     */
    public RestoreResult restoreDatabase(String databaseName, Path snapshotPath) {
        long start = System.currentTimeMillis();
        try {
            if (snapshotPath == null || !Files.exists(snapshotPath)) {
                return new RestoreResult(false, System.currentTimeMillis() - start,
                        "Archivo de respaldo no encontrado: " + snapshotPath);
            }
            byte[] raw = Files.readAllBytes(snapshotPath);
            if (JettrabackCodec.hasValidMagic(raw)) {
                JettrabackCodec.DecodedBackup decoded = JettrabackCodec.decode(raw);
                String targetDbName = (databaseName != null && !databaseName.isBlank())
                        ? databaseName.trim()
                        : decoded.databaseName();
                StorageMode sm = StorageMode.fromString(decoded.storageMode());
                if (client != null) {
                    try {
                        client.createDatabase(targetDbName, sm);
                    } catch (Exception ignored) {}
                }
                JettraDatabase db = resolveDatabase(targetDbName);
                if (db == null) {
                    return new RestoreResult(false, System.currentTimeMillis() - start,
                            "Base de datos '" + targetDbName + "' no encontrada.");
                }
                RestoreStats stats = applyDecodedBackup(decoded, db);
                long dur = System.currentTimeMillis() - start;
                return new RestoreResult(true, dur,
                        String.format(Locale.ROOT,
                                "Restauración .jettraback exitosa en '%s' desde %s (%d buckets, %d registros)",
                                targetDbName, snapshotPath.getFileName(), stats.buckets(), stats.records()));
            }
            if (isLegacyPhysicalSnapshot(raw)) {
                JettraDatabase db = resolveDatabase(databaseName);
                if (db == null) {
                    return new RestoreResult(false, System.currentTimeMillis() - start,
                            "Base de datos '" + databaseName + "' no encontrada.");
                }
                boolean res = BackupManager.restoreDatabase(snapshotPath, db);
                long dur = System.currentTimeMillis() - start;
                return new RestoreResult(res, dur,
                        res ? "Restauración exitosa desde " + snapshotPath : "Fallo en la restauración");
            }
            return new RestoreResult(false, System.currentTimeMillis() - start,
                    "Formato de respaldo inválido en '" + snapshotPath.getFileName()
                            + "': se requiere un archivo .jettraback válido (cabecera JTBK0001).");
        } catch (Exception e) {
            long dur = System.currentTimeMillis() - start;
            return new RestoreResult(false, dur, "Error en restauración: " + e.getMessage());
        }
    }

    /**
     * Restaura una base de datos directamente desde bytes en formato {@code .jettraback}.
     */
    public RestoreResult restoreJettraback(String databaseName, byte[] jettrabackBytes) {
        long start = System.currentTimeMillis();
        try {
            if (!JettrabackCodec.hasValidMagic(jettrabackBytes)) {
                return new RestoreResult(false, System.currentTimeMillis() - start,
                        "Archivo inválido: se requiere un respaldo .jettraback válido (cabecera JTBK0001).");
            }
            JettrabackCodec.DecodedBackup decoded = JettrabackCodec.decode(jettrabackBytes);
            String targetDbName = (databaseName != null && !databaseName.isBlank())
                    ? databaseName.trim()
                    : decoded.databaseName();
            StorageMode sm = StorageMode.fromString(decoded.storageMode());
            if (client != null) {
                try {
                    client.createDatabase(targetDbName, sm);
                } catch (Exception ignored) {}
            }
            JettraDatabase db = resolveDatabase(targetDbName);
            if (db == null) {
                return new RestoreResult(false, System.currentTimeMillis() - start,
                        "Base de datos '" + targetDbName + "' no encontrada.");
            }
            RestoreStats stats = applyDecodedBackup(decoded, db);
            long dur = System.currentTimeMillis() - start;
            return new RestoreResult(true, dur,
                    String.format(Locale.ROOT,
                            "Restauración .jettraback exitosa en '%s' (%d buckets, %d registros)",
                            targetDbName, stats.buckets(), stats.records()));
        } catch (Exception e) {
            return new RestoreResult(false, System.currentTimeMillis() - start,
                    "Error al restaurar .jettraback: " + e.getMessage());
        }
    }

    /**
     * Restaura una base de datos especificada a partir de la ruta del snapshot en formato String.
     */
    public RestoreResult restoreDatabase(String databaseName, String snapshotPath) {
        if (snapshotPath == null || snapshotPath.isBlank()) {
            return new RestoreResult(false, 0L, "Ruta de snapshot inválida");
        }
        return restoreDatabase(databaseName, JettrabackCodec.resolveUserPath(snapshotPath));
    }

    /**
     * Lista todos los archivos {@code .jettraback} disponibles en un directorio ordenados por fecha descendente.
     */
    public List<Path> listJettrabackFiles(Path directory) {
        if (directory == null || !Files.isDirectory(directory)) {
            return Collections.emptyList();
        }
        try (var stream = Files.list(directory)) {
            return stream
                    .filter(Files::isRegularFile)
                    .filter(p -> JettrabackCodec.isJettrabackFileName(p.getFileName().toString()))
                    .sorted((a, b) -> {
                        try {
                            return Files.getLastModifiedTime(b).compareTo(Files.getLastModifiedTime(a));
                        } catch (IOException e) {
                            return 0;
                        }
                    })
                    .toList();
        } catch (IOException e) {
            return Collections.emptyList();
        }
    }

    /**
     * Consulta el estado de salud de un nodo del clúster a través del endpoint REST /api/v1/health.
     */
    public String getClusterHealth(String host, int port) {
        try {
            HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create("http://" + host + ":" + port + "/api/v1/health"))
                .header("Authorization", "Bearer " + sessionToken)
                .timeout(Duration.ofSeconds(3))
                .GET()
                .build();
            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
            return response.body();
        } catch (Exception e) {
            return "{\"status\":\"UNREACHABLE\",\"error\":\"" + e.getMessage() + "\"}";
        }
    }

    /**
     * Consulta el estado detallado de la topología del clúster a través del endpoint REST /api/v1/cluster/status.
     */
    public String getClusterStatus(String host, int port) {
        try {
            HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create("http://" + host + ":" + port + "/api/v1/cluster/status"))
                .header("Authorization", "Bearer " + sessionToken)
                .timeout(Duration.ofSeconds(3))
                .GET()
                .build();
            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
            return response.body();
        } catch (Exception e) {
            return "{\"status\":\"UNREACHABLE\",\"error\":\"" + e.getMessage() + "\"}";
        }
    }

    /**
     * Solicita el apagado controlado de un nodo a través del endpoint REST /api/v1/cluster/shutdown.
     */
    public boolean shutdownClusterNode(String host, int port) {
        try {
            HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create("http://" + host + ":" + port + "/api/v1/cluster/shutdown"))
                .header("Authorization", "Bearer " + sessionToken)
                .timeout(Duration.ofSeconds(3))
                .POST(HttpRequest.BodyPublishers.noBody())
                .build();
            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
            return response.statusCode() == 200;
        } catch (Exception ignored) {
            return false;
        }
    }

    private record RestoreStats(int buckets, long records) {}

    private RestoreStats applyJettrabackBytes(byte[] raw, JettraDatabase targetDatabase) throws IOException {
        JettrabackCodec.DecodedBackup decoded = JettrabackCodec.decode(raw);
        return applyDecodedBackup(decoded, targetDatabase);
    }

    private RestoreStats applyDecodedBackup(JettrabackCodec.DecodedBackup decoded, JettraDatabase targetDatabase) {
        String dbName = targetDatabase.getDatabaseName();
        Map<String, String> engineByBucket = new LinkedHashMap<>();
        int bucketsRestored = 0;
        long recordsRestored = 0L;

        // 1. Restaurar esquemas e índices de buckets si están incluidos en el .jettraback
        if (decoded.bucketMetadata() != null) {
            for (Map<String, Object> bm : decoded.bucketMetadata()) {
                String bName = bm.get("bucketName") != null ? String.valueOf(bm.get("bucketName")).trim() : "";
                if (bName.isBlank()) continue;
                String eng = bm.get("engineType") != null ? String.valueOf(bm.get("engineType")).trim() : "DOCUMENT";
                String stStr = bm.get("structureType") != null ? String.valueOf(bm.get("structureType")).trim() : "NONE";
                engineByBucket.put(bName, eng);

                JettraBucketSchema.StructureType st = JettraBucketSchema.StructureType.fromString(stStr);
                List<JettraBucketSchema.AttributeRule> rules = new ArrayList<>();
                if (bm.get("attributes") instanceof List<?> attrs) {
                    for (Object aObj : attrs) {
                        if (aObj instanceof Map<?, ?> am) {
                            rules.add(new JettraBucketSchema.AttributeRule(
                                    String.valueOf(am.get("atribute_name")),
                                    am.get("type_atribute") != null ? String.valueOf(am.get("type_atribute")) : "String",
                                    am.get("jettra_rules") != null ? String.valueOf(am.get("jettra_rules")) : "",
                                    am.get("description") != null ? String.valueOf(am.get("description")) : ""
                            ));
                        }
                    }
                }
                try {
                    if (client != null) {
                        client.createBucket(dbName, eng, bName, st, rules);
                    } else {
                        targetDatabase.createBucket(eng, bName, st, rules);
                    }
                } catch (Exception ignored) {}
                bucketsRestored++;

                if (bm.get("indexes") instanceof List<?> idxs) {
                    for (Object iObj : idxs) {
                        if (iObj instanceof Map<?, ?> im) {
                            String iName = im.get("name") != null ? String.valueOf(im.get("name")) : "";
                            String iField = im.get("field") != null ? String.valueOf(im.get("field")) : "";
                            String iType = im.get("type") != null ? String.valueOf(im.get("type")) : "BTREE";
                            boolean iUnique = Boolean.TRUE.equals(im.get("unique"));
                            if (iName.isBlank() || iField.isBlank()) continue;
                            try {
                                if (client != null) {
                                    if ("AUTO_INCREMENT".equalsIgnoreCase(iType)) {
                                        client.createAutoIncrementIndex(dbName, bName, iName, iField);
                                    } else {
                                        client.createBucketIndex(dbName, bName, iName, iField, iType, iUnique);
                                    }
                                } else if (targetDatabase.getIndexManager() != null) {
                                    targetDatabase.getIndexManager().createIndex(
                                            bName, iName, iField, iType, iUnique, targetDatabase.getDocumentEngine(bName));
                                }
                            } catch (Exception ignored) {}
                        }
                    }
                }
            }
        }

        // 2. Restaurar todos los registros por bucket
        if (decoded.buckets() != null) {
            for (Map.Entry<String, List<Map<String, Object>>> entry : decoded.buckets().entrySet()) {
                String bName = entry.getKey();
                if (bName == null || bName.isBlank()) continue;
                String eng = engineByBucket.getOrDefault(bName, "DOCUMENT");
                if (!engineByBucket.containsKey(bName)) {
                    try {
                        if (client != null) {
                            client.createBucket(dbName, eng, bName, JettraBucketSchema.StructureType.NONE, List.of());
                        } else {
                            targetDatabase.createBucket(eng, bName, JettraBucketSchema.StructureType.NONE, List.of());
                        }
                    } catch (Exception ignored) {}
                    bucketsRestored++;
                }

                List<Map<String, Object>> docs = entry.getValue();
                if (docs == null) continue;
                for (Map<String, Object> doc : docs) {
                    if (doc == null || doc.isEmpty()) continue;
                    Map<String, Object> copy = new LinkedHashMap<>(doc);
                    String recId = copy.get("_id") != null ? String.valueOf(copy.get("_id"))
                            : (copy.get("jettraId") != null ? String.valueOf(copy.get("jettraId"))
                            : (copy.get("id") != null ? String.valueOf(copy.get("id"))
                            : UUID.randomUUID().toString()));
                    copy.put("_id", recId);
                    try {
                        if (client != null) {
                            client.upsertBucketRecord(dbName, eng, bName, recId, copy);
                        } else {
                            targetDatabase.getDocumentEngine(bName).insert(recId, copy);
                            if (targetDatabase.getIndexManager() != null) {
                                targetDatabase.getIndexManager().onDocumentInsert(bName, recId, copy);
                            }
                        }
                        recordsRestored++;
                    } catch (Exception ignored) {}
                }
            }
        }

        try {
            targetDatabase.flushMemTable();
        } catch (Exception ignored) {}

        return new RestoreStats(bucketsRestored, recordsRestored);
    }

    private static Path resolveTargetFile(Path targetPath, String databaseName, boolean enforceExtension) {
        if (targetPath == null) {
            return Path.of(JettrabackCodec.buildFileName(databaseName));
        }
        if (Files.isDirectory(targetPath)) {
            return targetPath.resolve(JettrabackCodec.buildFileName(databaseName));
        }
        if (enforceExtension) {
            return JettrabackCodec.ensureJettrabackExtension(targetPath, databaseName);
        }
        String fn = targetPath.getFileName() != null ? targetPath.getFileName().toString() : "";
        if (!fn.contains(".")) {
            return targetPath.resolveSibling(fn + JettrabackCodec.EXTENSION);
        }
        return targetPath;
    }

    private static boolean isLegacyPhysicalSnapshot(byte[] raw) {
        if (raw == null || raw.length == 0) return false;
        if (raw.length >= 8) {
            String magic = new String(raw, 0, 8, StandardCharsets.US_ASCII);
            if ("JETTRAST".equals(magic)) return true;
        }
        String txt = new String(raw, StandardCharsets.UTF_8).trim();
        return "JETTRA_EMPTY_SNAPSHOT".equals(txt) || (txt.startsWith("{") && txt.contains("documentEngines"));
    }

    private String resolveAuthor() {
        if (client != null && client.getConfig() != null
                && client.getConfig().getUsername() != null
                && !client.getConfig().getUsername().isBlank()) {
            return client.getConfig().getUsername().trim();
        }
        return "driver";
    }

    private JettraDatabase resolveDatabase(String databaseName) {
        if (client != null) {
            return client.getDatabase(databaseName);
        }
        return new JettraDatabase(databaseName, io.jettra.store.core.JettraStoreConfig.load());
    }

    public String getSessionToken() {
        return sessionToken;
    }
}
