package io.jettra.store.core;

import io.jettra.json.JettraJson;
import io.jettra.store.engine.index.JettraIndexManager;
import io.jettra.store.engine.models.*;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.*;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.zip.CRC32;

/**
 * Gestor binario de almacenamiento por directorios de bucket y páginas {@code .jettra}
 * con validación de integridad CRC32 y persistencia de índices por bucket ({@code .idx.jettra}).
 */
public final class JettraBucketPageStore {

    public static final int MAGIC_DATA_PAGE = 0x4A545250; // "JTRP"
    public static final int MAGIC_INDEX_FILE = 0x4A545249; // "JTRI"
    public static final short FORMAT_VERSION = 1;
    public static final int DEFAULT_MAX_RECORDS_PER_PAGE = 64;
    public static final int DEFAULT_MAX_PAGE_BYTES = 256 * 1024;
    private static final Pattern PAGE_FILE_PATTERN = Pattern.compile("^page_(\\d+)\\.jettra$");

    public record PageEntry(String key, byte[] payload) {}

    public record PersistedIndexSnapshot(
            String name,
            String bucket,
            String field,
            String type,
            boolean unique,
            long entriesCount,
            long createdAt,
            long sequenceValue
    ) {}

    public record BucketPageStats(
            String bucketName,
            String engineType,
            String directoryPath,
            int pageCount,
            long recordCount,
            long totalPageBytes,
            boolean checksumVerified,
            List<String> pageFiles
    ) {
        public String getFormattedSize() {
            if (totalPageBytes < 1024L) return totalPageBytes + " B";
            if (totalPageBytes < 1024L * 1024L) return String.format(Locale.US, "%.1f KB", totalPageBytes / 1024.0);
            if (totalPageBytes < 1024L * 1024L * 1024L) {
                return String.format(Locale.US, "%.1f MB", totalPageBytes / (1024.0 * 1024.0));
            }
            return String.format(Locale.US, "%.2f GB", totalPageBytes / (1024.0 * 1024.0 * 1024.0));
        }
    }

    private JettraBucketPageStore() {}

    public static String sanitizeBucketSegment(String bucketName) {
        if (bucketName == null || bucketName.isBlank()) {
            return "default";
        }
        return bucketName.trim().replaceAll("[^a-zA-Z0-9._-]", "_");
    }

    public static Path resolveBucketsRoot(Path dbDir) {
        return dbDir.resolve("buckets");
    }

    public static Path resolveBucketDirectory(Path dbDir, String bucketName) {
        return resolveBucketsRoot(dbDir).resolve(sanitizeBucketSegment(bucketName));
    }

    public static Path resolveBucketIndexFile(Path dbDir, String bucketName) {
        String safe = sanitizeBucketSegment(bucketName);
        return resolveBucketDirectory(dbDir, safe).resolve(safe + ".idx.jettra");
    }

    public static BucketPageStats writeBucketPages(
            Path dbDir,
            String bucketName,
            String engineType,
            List<PageEntry> entries) throws IOException {
        return writeBucketPages(dbDir, bucketName, engineType, entries,
                DEFAULT_MAX_RECORDS_PER_PAGE, DEFAULT_MAX_PAGE_BYTES);
    }

    public static BucketPageStats writeBucketPages(
            Path dbDir,
            String bucketName,
            String engineType,
            List<PageEntry> entries,
            int maxRecordsPerPage,
            int maxPageBytes) throws IOException {
        if (dbDir == null || bucketName == null || bucketName.isBlank()) {
            throw new IllegalArgumentException("dbDir y bucketName son obligatorios para persistir páginas .jettra.");
        }
        String normalizedEngine = JettraBucketSchema.normalizeEngineType(engineType);
        Path bucketDir = resolveBucketDirectory(dbDir, bucketName);
        Files.createDirectories(bucketDir);

        int safeMaxRecords = Math.max(1, maxRecordsPerPage);
        int safeMaxBytes = Math.max(1024, maxPageBytes);
        List<PageEntry> safeEntries = (entries != null) ? entries : List.of();

        List<List<PageEntry>> chunks = partitionEntries(safeEntries, safeMaxRecords, safeMaxBytes);
        List<String> writtenFiles = new ArrayList<>();
        long totalBytes = 0L;
        int pageNum = 1;

        for (List<PageEntry> chunk : chunks) {
            String fileName = String.format(Locale.US, "page_%06d.jettra", pageNum);
            Path pageFile = bucketDir.resolve(fileName);
            long written = writeSinglePageFile(pageFile, pageNum, bucketName.trim(), normalizedEngine, chunk);
            writtenFiles.add(fileName);
            totalBytes += written;
            pageNum++;
        }

        // Eliminar páginas sobrantes si el bucket redujo su tamaño tras borrados
        deleteObsoletePageFiles(bucketDir, chunks.size());

        return new BucketPageStats(
                bucketName.trim(),
                normalizedEngine,
                bucketDir.toAbsolutePath().normalize().toString(),
                writtenFiles.size(),
                safeEntries.size(),
                totalBytes,
                true,
                Collections.unmodifiableList(writtenFiles)
        );
    }

    public static void ensureBucketDirectory(Path dbDir, String bucketName) throws IOException {
        if (dbDir == null || bucketName == null || bucketName.isBlank()) return;
        Files.createDirectories(resolveBucketDirectory(dbDir, bucketName));
    }

    public static void deleteBucketDirectory(Path dbDir, String bucketName) {
        if (dbDir == null || bucketName == null || bucketName.isBlank()) return;
        String safe = sanitizeBucketSegment(bucketName);
        Path bucketsRoot = resolveBucketsRoot(dbDir);
        Path bucketDir = bucketsRoot.resolve(safe);
        try {
            if (Files.isDirectory(bucketDir)) {
                try (var walk = Files.walk(bucketDir)) {
                    walk.sorted(Comparator.reverseOrder()).forEach(p -> {
                        try { Files.deleteIfExists(p); } catch (IOException ignored) {}
                    });
                }
            }
            Files.deleteIfExists(bucketsRoot.resolve(safe + ".json"));
            Files.deleteIfExists(bucketsRoot.resolve(safe + "_kv.json"));
        } catch (IOException ignored) {}
    }

    public static List<PageEntry> readBucketPages(Path bucketDir, String expectedEngineType) throws IOException {
        List<Path> pageFiles = listSortedPageFiles(bucketDir);
        List<PageEntry> result = new ArrayList<>();
        for (Path pageFile : pageFiles) {
            result.addAll(readSinglePageFile(pageFile, expectedEngineType).entries());
        }
        return result;
    }

    public static record PageReadResult(
            String bucketName,
            String engineType,
            int pageNumber,
            List<PageEntry> entries
    ) {}

    public static PageReadResult readSinglePageFile(Path pageFile, String expectedEngineType) throws IOException {
        byte[] allBytes = Files.readAllBytes(pageFile);
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(allBytes))) {
            int magic = in.readInt();
            if (magic != MAGIC_DATA_PAGE) {
                throw new IOException("Encabezado mágico inválido en página .jettra: " + pageFile);
            }
            short version = in.readShort();
            if (version != FORMAT_VERSION) {
                throw new IOException("Versión no soportada (" + version + ") en página .jettra: " + pageFile);
            }
            int pageNumber = in.readInt();
            String engineType = readUtf(in);
            String bucketName = readUtf(in);
            int recordCount = in.readInt();
            int payloadLen = in.readInt();
            long expectedCrc = in.readLong();

            if (payloadLen < 0 || recordCount < 0) {
                throw new IOException("Longitud de payload o conteo inválido en página .jettra: " + pageFile);
            }
            byte[] payload = in.readNBytes(payloadLen);
            if (payload.length != payloadLen) {
                throw new IOException("Página .jettra truncada: " + pageFile);
            }
            CRC32 crc = new CRC32();
            crc.update(payload);
            if (crc.getValue() != expectedCrc) {
                throw new IOException("Fallo de checksum CRC32 en página .jettra: " + pageFile);
            }

            List<PageEntry> entries = new ArrayList<>(recordCount);
            try (DataInputStream pIn = new DataInputStream(new ByteArrayInputStream(payload))) {
                for (int i = 0; i < recordCount; i++) {
                    int kLen = pIn.readInt();
                    byte[] kBytes = pIn.readNBytes(kLen);
                    int vLen = pIn.readInt();
                    byte[] vBytes = pIn.readNBytes(vLen);
                    if (kBytes.length != kLen || vBytes.length != vLen) {
                        throw new IOException("Registro truncado dentro de página .jettra: " + pageFile);
                    }
                    entries.add(new PageEntry(new String(kBytes, StandardCharsets.UTF_8), vBytes));
                }
            }
            String resolvedEngine = (engineType != null && !engineType.isBlank())
                    ? engineType
                    : expectedEngineType;
            return new PageReadResult(bucketName, resolvedEngine, pageNumber, entries);
        }
    }

    public static BucketPageStats inspectBucket(Path dbDir, String bucketName, String engineType) {
        String normalizedEngine = JettraBucketSchema.normalizeEngineType(engineType);
        if (dbDir == null || bucketName == null || bucketName.isBlank()) {
            return new BucketPageStats(bucketName, normalizedEngine, "", 0, 0L, 0L, true, List.of());
        }
        Path bucketDir = resolveBucketDirectory(dbDir, bucketName);
        String absPath = bucketDir.toAbsolutePath().normalize().toString();
        if (!Files.isDirectory(bucketDir)) {
            return new BucketPageStats(bucketName.trim(), normalizedEngine, absPath, 0, 0L, 0L, true, List.of());
        }
        try {
            List<Path> pages = listSortedPageFiles(bucketDir);
            List<String> fileNames = new ArrayList<>(pages.size());
            long recordCount = 0L;
            long totalBytes = 0L;
            boolean verified = true;
            String detectedEngine = normalizedEngine;

            for (Path pageFile : pages) {
                fileNames.add(pageFile.getFileName().toString());
                totalBytes += Files.size(pageFile);
                try {
                    PageReadResult headerAndPayload = readSinglePageFile(pageFile, normalizedEngine);
                    recordCount += headerAndPayload.entries().size();
                    if (headerAndPayload.engineType() != null && !headerAndPayload.engineType().isBlank()) {
                        detectedEngine = headerAndPayload.engineType();
                    }
                } catch (IOException ex) {
                    verified = false;
                }
            }
            Path idxFile = resolveBucketIndexFile(dbDir, bucketName);
            if (Files.isRegularFile(idxFile)) {
                totalBytes += Files.size(idxFile);
            }
            return new BucketPageStats(
                    bucketName.trim(),
                    detectedEngine,
                    absPath,
                    fileNames.size(),
                    recordCount,
                    totalBytes,
                    verified,
                    Collections.unmodifiableList(fileNames)
            );
        } catch (IOException e) {
            return new BucketPageStats(bucketName.trim(), normalizedEngine, absPath, 0, 0L, 0L, false, List.of());
        }
    }

    public static void writeBucketIndexes(
            Path dbDir,
            String bucketName,
            List<JettraIndexManager.IndexInfo> indexes,
            JettraIndexManager indexManager) throws IOException {
        if (dbDir == null || bucketName == null || bucketName.isBlank()) return;
        Path bucketDir = resolveBucketDirectory(dbDir, bucketName);
        Files.createDirectories(bucketDir);
        Path idxFile = resolveBucketIndexFile(dbDir, bucketName);

        List<JettraIndexManager.IndexInfo> safeIndexes = (indexes != null) ? indexes : List.of();
        ByteArrayOutputStream payloadBuf = new ByteArrayOutputStream();
        try (DataOutputStream pOut = new DataOutputStream(payloadBuf)) {
            pOut.writeInt(safeIndexes.size());
            for (JettraIndexManager.IndexInfo info : safeIndexes) {
                writeUtf(pOut, info.name());
                writeUtf(pOut, info.bucket());
                writeUtf(pOut, info.field());
                writeUtf(pOut, info.type());
                pOut.writeBoolean(info.unique());
                pOut.writeLong(info.entriesCount());
                pOut.writeLong(info.createdAt());
                long seq = (indexManager != null && JettraIndexManager.isAutoIncrementType(info.type()))
                        ? indexManager.getAutoIncrementCurrentValue(info.bucket(), info.field())
                        : 0L;
                pOut.writeLong(seq);
            }
        }
        byte[] payload = payloadBuf.toByteArray();
        CRC32 crc = new CRC32();
        crc.update(payload);

        ByteArrayOutputStream fileBuf = new ByteArrayOutputStream(64 + payload.length);
        try (DataOutputStream out = new DataOutputStream(fileBuf)) {
            out.writeInt(MAGIC_INDEX_FILE);
            out.writeShort(FORMAT_VERSION);
            writeUtf(out, bucketName.trim());
            out.writeInt(payload.length);
            out.writeLong(crc.getValue());
            out.write(payload);
        }
        atomicWrite(idxFile, fileBuf.toByteArray());
    }

    public static List<PersistedIndexSnapshot> readBucketIndexes(Path bucketDir) throws IOException {
        if (bucketDir == null || !Files.isDirectory(bucketDir)) {
            return List.of();
        }
        Path idxFile = null;
        try (var stream = Files.list(bucketDir)) {
            for (Path p : stream.toList()) {
                if (Files.isRegularFile(p) && p.getFileName().toString().endsWith(".idx.jettra")) {
                    idxFile = p;
                    break;
                }
            }
        }
        if (idxFile == null || !Files.exists(idxFile)) {
            return List.of();
        }
        byte[] allBytes = Files.readAllBytes(idxFile);
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(allBytes))) {
            int magic = in.readInt();
            if (magic != MAGIC_INDEX_FILE) {
                throw new IOException("Encabezado inválido en índice .idx.jettra: " + idxFile);
            }
            short version = in.readShort();
            if (version != FORMAT_VERSION) {
                throw new IOException("Versión no soportada en índice .idx.jettra: " + idxFile);
            }
            readUtf(in); // bucket
            int payloadLen = in.readInt();
            long expectedCrc = in.readLong();
            byte[] payload = in.readNBytes(payloadLen);
            if (payload.length != payloadLen) {
                throw new IOException("Archivo .idx.jettra truncado: " + idxFile);
            }
            CRC32 crc = new CRC32();
            crc.update(payload);
            if (crc.getValue() != expectedCrc) {
                throw new IOException("Fallo de checksum CRC32 en archivo .idx.jettra: " + idxFile);
            }
            List<PersistedIndexSnapshot> out = new ArrayList<>();
            try (DataInputStream pIn = new DataInputStream(new ByteArrayInputStream(payload))) {
                int count = pIn.readInt();
                for (int i = 0; i < count; i++) {
                    String name = readUtf(pIn);
                    String bucket = readUtf(pIn);
                    String field = readUtf(pIn);
                    String type = readUtf(pIn);
                    boolean unique = pIn.readBoolean();
                    long entriesCount = pIn.readLong();
                    long createdAt = pIn.readLong();
                    long seqVal = pIn.readLong();
                    out.add(new PersistedIndexSnapshot(name, bucket, field, type, unique, entriesCount, createdAt, seqVal));
                }
            }
            return out;
        }
    }

    public static List<PageEntry> encodeDocumentEntries(DocumentEngine engine, JettraJson json) {
        if (engine == null) return List.of();
        List<PageEntry> entries = new ArrayList<>();
        for (Map<String, Object> doc : engine.findAll()) {
            if (doc == null) continue;
            Object rawId = doc.get("_id");
            String id = rawId != null ? String.valueOf(rawId) : UUID.randomUUID().toString();
            entries.add(new PageEntry(id, json.toJson(doc).getBytes(StandardCharsets.UTF_8)));
        }
        return entries;
    }

    public static List<PageEntry> encodeKeyValueEntries(KeyValueEngine engine) {
        if (engine == null) return List.of();
        List<PageEntry> entries = new ArrayList<>();
        for (var e : engine.getAll().entrySet()) {
            if (e.getKey() == null) continue;
            entries.add(new PageEntry(e.getKey(), e.getValue() != null ? e.getValue() : new byte[0]));
        }
        return entries;
    }

    public static List<PageEntry> encodeVectorEntries(VectorEngine engine) {
        if (engine == null) return List.of();
        List<PageEntry> entries = new ArrayList<>();
        int dims = engine.getDimensions();
        for (var e : engine.getAllVectors().entrySet()) {
            float[] arr = e.getValue();
            StringBuilder sb = new StringBuilder();
            sb.append("{\"dimensions\":").append(dims).append(",\"vector\":[");
            if (arr != null) {
                for (int i = 0; i < arr.length; i++) {
                    if (i > 0) sb.append(',');
                    sb.append(arr[i]);
                }
            }
            sb.append("]}");
            entries.add(new PageEntry(e.getKey(), sb.toString().getBytes(StandardCharsets.UTF_8)));
        }
        return entries;
    }

    public static List<PageEntry> encodeGraphEntries(GraphEngine engine, JettraJson json) {
        if (engine == null) return List.of();
        List<PageEntry> entries = new ArrayList<>();
        for (String v : engine.getVertices()) {
            List<GraphEngine.Edge> edges = engine.getOutboundEdges(v);
            StringBuilder sb = new StringBuilder("{\"edges\":[");
            for (int i = 0; i < edges.size(); i++) {
                if (i > 0) sb.append(',');
                GraphEngine.Edge edge = edges.get(i);
                sb.append("{\"target\":\"").append(JettraJson.escapeString(edge.targetVertex()))
                        .append("\",\"label\":\"").append(JettraJson.escapeString(edge.label()))
                        .append("\"");
                if (edge.properties() != null && !edge.properties().isEmpty()) {
                    sb.append(",\"props\":").append(json.toJson(edge.properties()));
                }
                sb.append('}');
            }
            sb.append("]}");
            entries.add(new PageEntry(v, sb.toString().getBytes(StandardCharsets.UTF_8)));
        }
        return entries;
    }

    public static List<PageEntry> encodeTimeSeriesEntries(TimeSeriesEngine engine) {
        if (engine == null) return List.of();
        List<PageEntry> entries = new ArrayList<>();
        for (var e : engine.getAll().entrySet()) {
            entries.add(new PageEntry(String.valueOf(e.getKey()),
                    String.valueOf(e.getValue()).getBytes(StandardCharsets.UTF_8)));
        }
        return entries;
    }

    public static List<PageEntry> encodeGeospatialEntries(GeospatialEngine engine) {
        if (engine == null) return List.of();
        List<PageEntry> entries = new ArrayList<>();
        for (var p : engine.getAllPoints().values()) {
            String jsonStr = String.format(Locale.US,
                    "{\"id\":\"%s\",\"lat\":%s,\"lon\":%s}",
                    JettraJson.escapeString(p.id()), p.latitude(), p.longitude());
            entries.add(new PageEntry(p.id(), jsonStr.getBytes(StandardCharsets.UTF_8)));
        }
        return entries;
    }

    public static List<PageEntry> encodeColumnarEntries(ColumnarEngine engine) {
        if (engine == null || engine.getRowCount() == 0) return List.of();
        StringBuilder sb = new StringBuilder("{\"rowCount\":").append(engine.getRowCount()).append(",\"numericColumns\":{");
        boolean firstNum = true;
        for (var nc : engine.getNumericColumns().entrySet()) {
            if (!firstNum) sb.append(',');
            firstNum = false;
            sb.append('"').append(JettraJson.escapeString(nc.getKey())).append("\":[");
            var vals = nc.getValue();
            for (int i = 0; i < vals.size(); i++) {
                if (i > 0) sb.append(',');
                sb.append(vals.get(i));
            }
            sb.append(']');
        }
        sb.append("},\"textColumns\":{");
        boolean firstTxt = true;
        for (var tc : engine.getTextColumns().entrySet()) {
            if (!firstTxt) sb.append(',');
            firstTxt = false;
            sb.append('"').append(JettraJson.escapeString(tc.getKey())).append("\":[");
            var vals = tc.getValue();
            for (int i = 0; i < vals.size(); i++) {
                if (i > 0) sb.append(',');
                sb.append('"').append(JettraJson.escapeString(vals.get(i))).append('"');
            }
            sb.append(']');
        }
        sb.append("}}");
        return List.of(new PageEntry("__columnar__", sb.toString().getBytes(StandardCharsets.UTF_8)));
    }

    public static List<PageEntry> encodeRecordsEntries(RecordsEngine<?> engine, JettraJson json) {
        if (engine == null) return List.of();
        List<PageEntry> entries = new ArrayList<>();
        String clsName = engine.getRecordClass() != null ? engine.getRecordClass().getName() : "";
        for (var e : engine.getAll().entrySet()) {
            String recJson = json.toJson(e.getValue());
            String wrapper = "{\"recordClass\":\"" + JettraJson.escapeString(clsName) + "\",\"data\":" + recJson + "}";
            entries.add(new PageEntry(e.getKey(), wrapper.getBytes(StandardCharsets.UTF_8)));
        }
        return entries;
    }

    public static List<Path> listSortedPageFiles(Path bucketDir) throws IOException {
        if (bucketDir == null || !Files.isDirectory(bucketDir)) {
            return List.of();
        }
        record NumberedPage(int num, Path path) {}
        List<NumberedPage> numbered = new ArrayList<>();
        try (var stream = Files.list(bucketDir)) {
            for (Path p : stream.toList()) {
                if (!Files.isRegularFile(p)) continue;
                String name = p.getFileName().toString();
                Matcher m = PAGE_FILE_PATTERN.matcher(name);
                if (m.matches()) {
                    numbered.add(new NumberedPage(Integer.parseInt(m.group(1)), p));
                }
            }
        }
        numbered.sort(Comparator.comparingInt(NumberedPage::num));
        List<Path> out = new ArrayList<>(numbered.size());
        for (NumberedPage np : numbered) {
            out.add(np.path());
        }
        return out;
    }

    private static List<List<PageEntry>> partitionEntries(
            List<PageEntry> entries, int maxRecordsPerPage, int maxPageBytes) {
        if (entries.isEmpty()) {
            return List.of();
        }
        List<List<PageEntry>> chunks = new ArrayList<>();
        List<PageEntry> current = new ArrayList<>();
        int currentBytes = 0;

        for (PageEntry entry : entries) {
            int entryBytes = 8 + entry.key().getBytes(StandardCharsets.UTF_8).length + entry.payload().length;
            if (!current.isEmpty() && (current.size() >= maxRecordsPerPage || currentBytes + entryBytes > maxPageBytes)) {
                chunks.add(current);
                current = new ArrayList<>();
                currentBytes = 0;
            }
            current.add(entry);
            currentBytes += entryBytes;
        }
        if (!current.isEmpty()) {
            chunks.add(current);
        }
        return chunks;
    }

    private static long writeSinglePageFile(
            Path pageFile,
            int pageNumber,
            String bucketName,
            String engineType,
            List<PageEntry> chunk) throws IOException {
        ByteArrayOutputStream payloadBuf = new ByteArrayOutputStream();
        try (DataOutputStream pOut = new DataOutputStream(payloadBuf)) {
            for (PageEntry entry : chunk) {
                byte[] kBytes = entry.key().getBytes(StandardCharsets.UTF_8);
                byte[] vBytes = entry.payload() != null ? entry.payload() : new byte[0];
                pOut.writeInt(kBytes.length);
                pOut.write(kBytes);
                pOut.writeInt(vBytes.length);
                pOut.write(vBytes);
            }
        }
        byte[] payload = payloadBuf.toByteArray();
        CRC32 crc = new CRC32();
        crc.update(payload);

        ByteArrayOutputStream fileBuf = new ByteArrayOutputStream(64 + payload.length);
        try (DataOutputStream out = new DataOutputStream(fileBuf)) {
            out.writeInt(MAGIC_DATA_PAGE);
            out.writeShort(FORMAT_VERSION);
            out.writeInt(pageNumber);
            writeUtf(out, engineType);
            writeUtf(out, bucketName);
            out.writeInt(chunk.size());
            out.writeInt(payload.length);
            out.writeLong(crc.getValue());
            out.write(payload);
        }
        byte[] fileBytes = fileBuf.toByteArray();
        atomicWrite(pageFile, fileBytes);
        return fileBytes.length;
    }

    private static void deleteObsoletePageFiles(Path bucketDir, int activePageCount) throws IOException {
        try (var stream = Files.list(bucketDir)) {
            for (Path p : stream.toList()) {
                String name = p.getFileName().toString();
                Matcher m = PAGE_FILE_PATTERN.matcher(name);
                if (m.matches()) {
                    int num = Integer.parseInt(m.group(1));
                    if (num > activePageCount) {
                        Files.deleteIfExists(p);
                    }
                }
            }
        }
    }

    private static void atomicWrite(Path target, byte[] bytes) throws IOException {
        if (target.getParent() != null) {
            Files.createDirectories(target.getParent());
        }
        Path tmp = target.resolveSibling(target.getFileName().toString() + ".tmp");
        Files.write(tmp, bytes);
        try {
            Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException atomicUnsupported) {
            Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING);
        }
    }

    private static void writeUtf(DataOutputStream out, String text) throws IOException {
        byte[] bytes = (text != null ? text : "").getBytes(StandardCharsets.UTF_8);
        out.writeInt(bytes.length);
        out.write(bytes);
    }

    private static String readUtf(DataInputStream in) throws IOException {
        int len = in.readInt();
        if (len < 0) {
            throw new IOException("Longitud UTF inválida en archivo .jettra: " + len);
        }
        if (len == 0) return "";
        byte[] bytes = in.readNBytes(len);
        if (bytes.length != len) {
            throw new IOException("Cadena UTF truncada en archivo .jettra");
        }
        return new String(bytes, StandardCharsets.UTF_8);
    }
}
