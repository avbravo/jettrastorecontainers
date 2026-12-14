package io.jettra.driver.admin;

import io.jettra.json.JettraJson;
import io.jettra.json.JsonArray;
import io.jettra.json.JsonObject;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

/**
 * Codificador/Decodificador oficial del formato compacto {@code .jettraback}
 * compartido por JettraStoreDriver, JettraStoreShell, JettraStoreExplorer y aplicaciones JettraServer.
 * <p>
 * Estructura binaria ({@code JETTRABACK_V1}):
 * <ol>
 *   <li>Cabecera mágica fija de 8 bytes ASCII: {@code JTBK0001}</li>
 *   <li>Flujo GZIP de una carga tabular columnar simplificada:
 *       {@code {"f":"JTBK","v":1,"db":...,"ts":...,"by":...,"sm":...,"n":...,"m":[...],"b":{"<bucket>":{"k":[claves],"r":[[valores],...]}}}}
 *       donde los nombres de los campos se declaran una sola vez por bucket ({@code k}) y las filas ({@code r})
 *       contienen únicamente los valores ordenados para reducir drásticamente el espacio de almacenamiento.</li>
 * </ol>
 */
public final class JettrabackCodec {

    public static final String EXTENSION = ".jettraback";
    public static final String CONTENT_TYPE = "application/x-jettraback";
    public static final String FORMAT_CODE = "JTBK";
    public static final String FORMAT_NAME = "JETTRABACK_V1";
    public static final int FORMAT_VERSION = 1;
    public static final byte[] MAGIC = "JTBK0001".getBytes(StandardCharsets.US_ASCII);

    private static final DateTimeFormatter FILENAME_TS = DateTimeFormatter.ofPattern("yyyyMMddHHmmss");
    private static final JettraJson JSON = new JettraJson();

    private JettrabackCodec() {
    }

    /**
     * Resultado binario de la codificación {@code .jettraback} junto con métricas de compresión.
     */
    public record EncodedBackup(
            byte[] bytes,
            int rawJsonBytes,
            int compactJsonBytes,
            double spaceSavedPercent,
            int bucketCount,
            long totalRecords
    ) {
        public float compressionRatio() {
            if (bytes == null || bytes.length == 0) return 1.0f;
            return Math.max(1.0f, (float) rawJsonBytes / bytes.length);
        }
    }

    /**
     * Representación decodificada de un archivo {@code .jettraback}.
     */
    public record DecodedBackup(
            String format,
            int version,
            String id,
            String databaseName,
            String exportedAt,
            String exportedBy,
            String storageMode,
            String compressionAlgo,
            int bucketCount,
            long totalRecords,
            List<Map<String, Object>> bucketMetadata,
            Map<String, List<Map<String, Object>>> buckets
    ) {
    }

    /**
     * Genera el nombre estándar de archivo: {@code <base-de-dato><yyyyMMddHHmmss>.jettraback}.
     */
    public static String buildFileName(String databaseName) {
        String safeDb = (databaseName == null || databaseName.isBlank())
                ? "jettra_db"
                : databaseName.trim().replaceAll("[^a-zA-Z0-9._-]", "_");
        return safeDb + LocalDateTime.now().format(FILENAME_TS) + EXTENSION;
    }

    /**
     * Verifica si el nombre de archivo tiene extensión {@code .jettraback}.
     */
    public static boolean isJettrabackFileName(String fileName) {
        return fileName != null && fileName.trim().toLowerCase(Locale.ROOT).endsWith(EXTENSION);
    }

    /**
     * Asegura que una ruta de destino tenga la extensión {@code .jettraback}.
     */
    public static Path ensureJettrabackExtension(Path targetPath, String databaseName) {
        if (targetPath == null) {
            return Path.of(buildFileName(databaseName));
        }
        String fileName = targetPath.getFileName() != null ? targetPath.getFileName().toString() : "";
        if (fileName.isBlank()) {
            return targetPath.resolve(buildFileName(databaseName));
        }
        if (isJettrabackFileName(fileName)) {
            return targetPath;
        }
        int dot = fileName.lastIndexOf('.');
        String base = dot > 0 ? fileName.substring(0, dot) : fileName;
        return targetPath.resolveSibling(base + EXTENSION);
    }

    /**
     * Verifica si el arreglo binario comienza con la firma mágica {@code JTBK0001}.
     */
    public static boolean hasValidMagic(byte[] data) {
        if (data == null || data.length < MAGIC.length + 2) {
            return false;
        }
        for (int i = 0; i < MAGIC.length; i++) {
            if (data[i] != MAGIC[i]) {
                return false;
            }
        }
        return true;
    }

    /**
     * Expande prefijos de usuario {@code ~} y {@code $HOME} en rutas de disco.
     */
    public static Path resolveUserPath(String rawPath) {
        if (rawPath == null || rawPath.isBlank()) {
            return Path.of("").toAbsolutePath().normalize();
        }
        String trimmed = rawPath.trim();
        String home = System.getProperty("user.home");
        if (trimmed.equals("~") || trimmed.equals("$HOME") || trimmed.equals("${HOME}")) {
            return Path.of(home).toAbsolutePath().normalize();
        }
        if (trimmed.startsWith("~/") || trimmed.startsWith("~\\")) {
            return Path.of(home, trimmed.substring(2)).toAbsolutePath().normalize();
        }
        if (trimmed.startsWith("$HOME/") || trimmed.startsWith("$HOME\\")) {
            return Path.of(home, trimmed.substring(6)).toAbsolutePath().normalize();
        }
        if (trimmed.startsWith("${HOME}/") || trimmed.startsWith("${HOME}\\")) {
            return Path.of(home, trimmed.substring(8)).toAbsolutePath().normalize();
        }
        return Path.of(trimmed).toAbsolutePath().normalize();
    }

    /**
     * Codifica un mapa de buckets y registros (más metadatos opcionales) en formato binario {@code .jettraback}.
     */
    public static EncodedBackup encode(
            String databaseName,
            String exportedBy,
            String storageMode,
            List<Map<String, Object>> bucketMetadata,
            Map<String, List<Map<String, Object>>> buckets
    ) throws IOException {
        return encode(null, databaseName, Instant.now().toString(), exportedBy, storageMode, "JETTRABACK_GZIP",
                bucketMetadata, buckets);
    }

    /**
     * Codifica un respaldo completo con metadatos extendidos opcionales en formato binario {@code .jettraback}.
     */
    public static EncodedBackup encode(
            String snapshotId,
            String databaseName,
            String exportedAt,
            String exportedBy,
            String storageMode,
            String compressionAlgo,
            List<Map<String, Object>> bucketMetadata,
            Map<String, List<Map<String, Object>>> buckets
    ) throws IOException {
        String cleanDb = (databaseName == null || databaseName.isBlank()) ? "default_db" : databaseName.trim();
        String cleanTs = (exportedAt == null || exportedAt.isBlank()) ? Instant.now().toString() : exportedAt.trim();
        String cleanBy = (exportedBy == null || exportedBy.isBlank()) ? "system" : exportedBy.trim();

        Map<String, Object> rawPreview = new LinkedHashMap<>();
        rawPreview.put("database", cleanDb);
        rawPreview.put("exportedAt", cleanTs);
        rawPreview.put("exportedBy", cleanBy);
        if (storageMode != null && !storageMode.isBlank()) {
            rawPreview.put("storageMode", storageMode);
        }
        if (bucketMetadata != null && !bucketMetadata.isEmpty()) {
            rawPreview.put("bucketMetadata", bucketMetadata);
        }
        rawPreview.put("buckets", buckets != null ? buckets : Collections.emptyMap());
        int rawJsonBytes = JSON.toJson(rawPreview).getBytes(StandardCharsets.UTF_8).length;

        Map<String, Object> compactBuckets = new LinkedHashMap<>();
        long totalRecords = 0L;

        if (buckets != null) {
            for (Map.Entry<String, List<Map<String, Object>>> entry : buckets.entrySet()) {
                String bucketName = entry.getKey();
                List<Map<String, Object>> records = entry.getValue();
                if (bucketName == null || bucketName.isBlank() || records == null || records.isEmpty()) {
                    continue;
                }
                Set<String> keySet = new LinkedHashSet<>();
                List<Map<String, Object>> normalizedRows = new ArrayList<>();
                for (Map<String, Object> rec : records) {
                    if (rec == null || rec.isEmpty()) continue;
                    Map<String, Object> clean = new LinkedHashMap<>();
                    for (Map.Entry<String, Object> kv : rec.entrySet()) {
                        String k = kv.getKey();
                        Object v = kv.getValue();
                        if (k != null && !"_version".equals(k) && v != null) {
                            clean.put(k, unwrap(v));
                            keySet.add(k);
                        }
                    }
                    if (!clean.isEmpty()) {
                        normalizedRows.add(clean);
                    }
                }
                if (normalizedRows.isEmpty()) {
                    continue;
                }

                List<String> keys = new ArrayList<>(keySet);
                List<List<Object>> rows = new ArrayList<>(normalizedRows.size());
                for (Map<String, Object> rowMap : normalizedRows) {
                    List<Object> values = new ArrayList<>(keys.size());
                    for (String k : keys) {
                        values.add(rowMap.get(k));
                    }
                    rows.add(values);
                }
                Map<String, Object> compactBucket = new LinkedHashMap<>();
                compactBucket.put("k", keys);
                compactBucket.put("r", rows);
                compactBuckets.put(bucketName, compactBucket);
                totalRecords += rows.size();
            }
        }

        Map<String, Object> compactPayload = new LinkedHashMap<>();
        compactPayload.put("f", FORMAT_CODE);
        compactPayload.put("v", FORMAT_VERSION);
        if (snapshotId != null && !snapshotId.isBlank()) {
            compactPayload.put("id", snapshotId.trim());
        }
        compactPayload.put("db", cleanDb);
        compactPayload.put("ts", cleanTs);
        compactPayload.put("by", cleanBy);
        if (storageMode != null && !storageMode.isBlank()) {
            compactPayload.put("sm", storageMode.trim());
        }
        if (compressionAlgo != null && !compressionAlgo.isBlank()) {
            compactPayload.put("a", compressionAlgo.trim());
        }
        compactPayload.put("n", totalRecords);
        if (bucketMetadata != null && !bucketMetadata.isEmpty()) {
            compactPayload.put("m", unwrap(bucketMetadata));
        }
        compactPayload.put("b", compactBuckets);

        byte[] compactJsonBytes = JSON.toJson(compactPayload).getBytes(StandardCharsets.UTF_8);

        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        baos.write(MAGIC);
        try (GZIPOutputStream gzip = new GZIPOutputStream(baos)) {
            gzip.write(compactJsonBytes);
        }
        byte[] encoded = baos.toByteArray();
        double savedPct = rawJsonBytes > 0
                ? Math.max(0.0, Math.round(((rawJsonBytes - encoded.length) * 1000.0) / rawJsonBytes) / 10.0)
                : 0.0;
        int effectiveBuckets = Math.max(compactBuckets.size(), bucketMetadata != null ? bucketMetadata.size() : 0);
        return new EncodedBackup(encoded, rawJsonBytes, compactJsonBytes.length, savedPct, effectiveBuckets, totalRecords);
    }

    /**
     * Decodifica un arreglo binario {@code .jettraback} (validando cabecera {@code JTBK0001} y flujo GZIP).
     */
    @SuppressWarnings("unchecked")
    public static DecodedBackup decode(byte[] rawBytes) throws IOException {
        if (!hasValidMagic(rawBytes)) {
            throw new IllegalArgumentException(
                    "Archivo inválido: se requiere un respaldo en formato .jettraback válido (cabecera JTBK0001).");
        }
        byte[] gzData = Arrays.copyOfRange(rawBytes, MAGIC.length, rawBytes.length);
        byte[] uncompressed;
        try (GZIPInputStream gis = new GZIPInputStream(new ByteArrayInputStream(gzData));
             ByteArrayOutputStream out = new ByteArrayOutputStream()) {
            byte[] buf = new byte[4096];
            int n;
            while ((n = gis.read(buf)) >= 0) {
                out.write(buf, 0, n);
            }
            uncompressed = out.toByteArray();
        } catch (IOException e) {
            throw new IllegalArgumentException(
                    "El archivo .jettraback está dañado o no contiene compresión GZIP válida: " + e.getMessage(), e);
        }

        String compactJson = new String(uncompressed, StandardCharsets.UTF_8);
        Map<?, ?> root = JSON.fromJson(compactJson, Map.class);
        if (root == null || !FORMAT_CODE.equals(String.valueOf(root.get("f")))) {
            throw new IllegalArgumentException("El contenido del archivo .jettraback no corresponde al formato JTBK.");
        }

        String id = root.get("id") != null ? String.valueOf(root.get("id")) : "";
        String dbName = root.get("db") != null ? String.valueOf(root.get("db")) : "restored_db";
        String ts = root.get("ts") != null ? String.valueOf(root.get("ts")) : "";
        String by = root.get("by") != null ? String.valueOf(root.get("by")) : "system";
        String storageMode = root.get("sm") != null ? String.valueOf(root.get("sm")) : "OFF-HEAP";
        String algo = root.get("a") != null ? String.valueOf(root.get("a")) : "JETTRABACK_GZIP";
        int version = root.get("v") instanceof Number num ? num.intValue() : FORMAT_VERSION;

        List<Map<String, Object>> bucketMetadata = new ArrayList<>();
        Object rawMeta = unwrap(root.get("m"));
        if (rawMeta instanceof List<?> list) {
            for (Object item : list) {
                if (item instanceof Map<?, ?> map) {
                    Map<String, Object> m = new LinkedHashMap<>();
                    map.forEach((k, v) -> m.put(String.valueOf(k), v));
                    bucketMetadata.add(m);
                }
            }
        }

        Map<String, List<Map<String, Object>>> expandedBuckets = new LinkedHashMap<>();
        long totalRecords = 0L;
        Object rawBucketsObj = unwrap(root.get("b"));
        if (rawBucketsObj instanceof Map<?, ?> compactBuckets) {
            for (Map.Entry<?, ?> entry : compactBuckets.entrySet()) {
                String bucketName = String.valueOf(entry.getKey());
                if (!(entry.getValue() instanceof Map<?, ?> bObj)) continue;

                List<String> keys = new ArrayList<>();
                if (bObj.get("k") instanceof List<?> rawKeys) {
                    for (Object k : rawKeys) {
                        keys.add(String.valueOf(k));
                    }
                }
                List<Map<String, Object>> docs = new ArrayList<>();
                if (bObj.get("r") instanceof List<?> rawRows) {
                    for (Object rowObj : rawRows) {
                        if (!(rowObj instanceof List<?> vals)) continue;
                        Map<String, Object> doc = new LinkedHashMap<>();
                        for (int i = 0; i < keys.size() && i < vals.size(); i++) {
                            Object val = vals.get(i);
                            if (val != null) {
                                doc.put(keys.get(i), val);
                            }
                        }
                        if (!doc.isEmpty()) {
                            docs.add(doc);
                        }
                    }
                }
                expandedBuckets.put(bucketName, docs);
                totalRecords += docs.size();
            }
        }

        int bucketCount = Math.max(expandedBuckets.size(), bucketMetadata.size());
        return new DecodedBackup(
                FORMAT_NAME,
                version,
                id,
                dbName,
                ts,
                by,
                storageMode,
                algo,
                bucketCount,
                totalRecords,
                bucketMetadata,
                expandedBuckets
        );
    }

    public static String encodeToBase64(byte[] bytes) {
        return Base64.getEncoder().encodeToString(bytes);
    }

    public static byte[] decodeFromBase64(String b64) {
        if (b64 == null || b64.isBlank()) {
            throw new IllegalArgumentException("El contenido codificado del archivo .jettraback está vacío.");
        }
        String clean = b64.trim();
        int comma = clean.indexOf(',');
        if (clean.startsWith("data:") && comma > 0) {
            clean = clean.substring(comma + 1);
        }
        return Base64.getDecoder().decode(clean);
    }

    private static Object unwrap(Object v) {
        if (v == null) return null;
        if (v instanceof JsonObject jo) {
            Map<String, Object> m = new LinkedHashMap<>();
            jo.getMap().forEach((k, val) -> m.put(String.valueOf(k), unwrap(val)));
            return m;
        }
        if (v instanceof JsonArray ja) {
            List<Object> l = new ArrayList<>();
            for (Object it : ja.getList()) {
                l.add(unwrap(it));
            }
            return l;
        }
        if (v instanceof Map<?, ?> map) {
            Map<String, Object> m = new LinkedHashMap<>();
            map.forEach((k, val) -> m.put(String.valueOf(k), unwrap(val)));
            return m;
        }
        if (v instanceof List<?> list) {
            List<Object> l = new ArrayList<>();
            for (Object it : list) {
                l.add(unwrap(it));
            }
            return l;
        }
        return v;
    }
}
