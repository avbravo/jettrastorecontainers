package io.jettra.store.core;

import io.jettra.store.engine.index.JettraIndexManager;
import io.jettra.test.annotation.DisplayName;
import io.jettra.test.annotation.Test;
import io.jettra.test.core.JettraAssert;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;

/**
 * Pruebas JettraTest para RF-59 en JettraStore:
 * - Almacenamiento por directorio de bucket y páginas binarias .jettra con validación CRC32.
 * - Persistencia y sincronización de índices (AUTO_INCREMENT, NUMERIC, BTREE) tras reinicios.
 * - Garantía de cero archivos en disco para JVM-RAM.
 */
public class BucketDirectoryPageAndIndexTest {

    private static Properties isolatedProps(Path storagePath, Path stateDir, StorageMode mode) {
        Properties props = new Properties();
        props.setProperty("jettra.storage.path", storagePath.toAbsolutePath().toString());
        props.setProperty("jettra.storage.mode", mode.getCode());
        props.setProperty("jettra.cluster_state_config_dir", stateDir.toAbsolutePath().toString());
        props.setProperty("cluster.multinode.active", "off");
        props.setProperty("cluster.node.id", "node-01");
        props.setProperty("cluster.node.role", "PRIMARY");
        props.setProperty("jettra.samples.autoload", "false");
        return props;
    }

    private static void deleteDir(Path dir) throws IOException {
        if (dir == null || !Files.exists(dir)) return;
        try (var s = Files.walk(dir)) {
            s.sorted(Comparator.reverseOrder()).forEach(p -> {
                try { Files.deleteIfExists(p); } catch (Exception ignored) {}
            });
        }
    }

    @Test
    @DisplayName("RF-59: Bucket como directorio, múltiples páginas .jettra con CRC32 y recuperación de índices tras reinicio")
    public void testBucketDirectoryMultiPageJettraAndRestartRecovery() throws Exception {
        for (StorageMode mode : List.of(StorageMode.OFF_HEAP, StorageMode.DISK_MEMORY)) {
            Path tempRoot = Files.createTempDirectory("jettra-rf59-store-" + mode.name() + "-");
            Path storagePath = Files.createDirectories(tempRoot.resolve("data"));
            Path stateDir = Files.createDirectories(tempRoot.resolve("state"));
            try {
                JettraStoreConfig cfg = new JettraStoreConfig(isolatedProps(storagePath, stateDir, mode));
                try (JettraDatabase db = new JettraDatabase("inventario_rf59_db", cfg)) {
                    db.setBucketPageLayout(10, 64 * 1024);
                    db.createBucket("DOCUMENT", "Articulos", JettraBucketSchema.StructureType.NONE, null);
                    db.createBucket("KEY_VALUE", "StockKV", JettraBucketSchema.StructureType.NONE, null);

                    JettraIndexManager idxMgr = db.getIndexManager();
                    idxMgr.createIndex("Articulos", "idx_art_seq", "seq", "AUTO_INCREMENT", true, db.getDocumentEngine("Articulos"));
                    idxMgr.createIndex("Articulos", "idx_art_precio", "precio", "NUMERIC", false, db.getDocumentEngine("Articulos"));
                    idxMgr.createIndex("Articulos", "idx_art_cat", "categoria", "BTREE", false, db.getDocumentEngine("Articulos"));

                    for (int i = 1; i <= 25; i++) {
                        Map<String, Object> doc = new LinkedHashMap<>();
                        doc.put("sku", "SKU-" + i);
                        doc.put("precio", i * 10.0);
                        doc.put("categoria", (i % 2 == 0) ? "HARDWARE" : "REDES");
                        db.insertBucketRecord("DOCUMENT", "Articulos", "ART-" + i, doc);
                    }
                    db.getKeyValueEngine("StockKV").put("warehouse", "PANAMA-1".getBytes(StandardCharsets.UTF_8));
                    db.saveToDisk();

                    Path dbDir = storagePath.resolve("inventario_rf59_db");
                    Path artDir = dbDir.resolve("buckets").resolve("Articulos");
                    Path kvDir = dbDir.resolve("buckets").resolve("StockKV");
                    JettraAssert.assertTrue(Files.isDirectory(artDir), "Bucket debe persistirse como directorio");
                    JettraAssert.assertTrue(Files.isDirectory(kvDir), "Bucket KV debe persistirse como directorio");
                    JettraAssert.assertTrue(Files.exists(artDir.resolve("page_000001.jettra")));
                    JettraAssert.assertTrue(Files.exists(artDir.resolve("page_000002.jettra")));
                    JettraAssert.assertTrue(Files.exists(artDir.resolve("page_000003.jettra")));
                    JettraAssert.assertTrue(Files.exists(artDir.resolve("Articulos.idx.jettra")));
                    JettraAssert.assertTrue(Files.exists(kvDir.resolve("page_000001.jettra")));

                    var pageStats = db.getBucketPageStats("Articulos");
                    JettraAssert.assertEquals(3, pageStats.pageCount());
                    JettraAssert.assertEquals(25L, pageStats.recordCount());
                    JettraAssert.assertTrue(pageStats.totalPageBytes() > 0L);
                    JettraAssert.assertTrue(pageStats.checksumVerified());

                    // Verificar conteo vivo de entradas en índice antes del reinicio
                    JettraAssert.assertEquals(25L, idxMgr.getIndex("idx_art_cat").entriesCount());
                    JettraAssert.assertEquals(25L, idxMgr.getAutoIncrementCurrentValue("Articulos", "seq"));

                    // Simular recuperación pura desde directorios de bucket (.jettra + .idx.jettra) eliminando JSONs
                    Files.deleteIfExists(storagePath.resolve("inventario_rf59_db_meta.json"));
                    Files.deleteIfExists(dbDir.resolve("inventario_rf59_db_meta.json"));
                    Files.deleteIfExists(storagePath.resolve("inventario_rf59_db_buckets.json"));
                    Files.deleteIfExists(dbDir.resolve("inventario_rf59_db_buckets.json"));
                    Files.deleteIfExists(storagePath.resolve("inventario_rf59_db_indexes.json"));
                    Files.deleteIfExists(storagePath.resolve("inventario_rf59_db_sequences.json"));
                    Files.deleteIfExists(dbDir.resolve("buckets").resolve("Articulos.json"));
                    Files.deleteIfExists(dbDir.resolve("buckets").resolve("StockKV_kv.json"));
                }

                try (JettraDatabase reopened = new JettraDatabase("inventario_rf59_db", cfg)) {
                    reopened.setBucketPageLayout(10, 64 * 1024);
                    var docEngine = reopened.getDocumentEngineIfPresent("Articulos");
                    JettraAssert.assertNotNull(docEngine);
                    JettraAssert.assertEquals(25L, docEngine.count(),
                            "Todos los registros deben recuperarse desde las páginas .jettra");

                    byte[] kv = reopened.getKeyValueEngine("StockKV").get("warehouse");
                    JettraAssert.assertEquals("PANAMA-1", new String(kv, StandardCharsets.UTF_8));

                    var reopenedIdx = reopened.getIndexManager();
                    Set<String> hardwareIds = reopenedIdx.findDocIds("Articulos", "categoria", "HARDWARE");
                    JettraAssert.assertEquals(12, hardwareIds.size());

                    Set<String> rangeIds = reopenedIdx.findDocIdsByNumericRange("Articulos", "precio", 50.0, 100.0);
                    JettraAssert.assertEquals(6, rangeIds.size());

                    JettraAssert.assertEquals(25L, reopenedIdx.getAutoIncrementCurrentValue("Articulos", "seq"));
                    Map<String, Object> nextDoc = new LinkedHashMap<>();
                    nextDoc.put("sku", "SKU-26");
                    nextDoc.put("precio", 260.0);
                    nextDoc.put("categoria", "HARDWARE");
                    reopened.insertBucketRecord("DOCUMENT", "Articulos", "ART-26", nextDoc);
                    JettraAssert.assertEquals(26L, ((Number) reopened.getDocumentEngine("Articulos").findById("ART-26").get("seq")).longValue());

                    // Validar detección de corrupción CRC32
                    Path page2 = storagePath.resolve("inventario_rf59_db/buckets/Articulos/page_000002.jettra");
                    byte[] bytes = Files.readAllBytes(page2);
                    bytes[bytes.length - 1] ^= 0x55;
                    Path corruptCopy = tempRoot.resolve("corrupt_page.jettra");
                    Files.write(corruptCopy, bytes);
                    boolean failedCrc = false;
                    try {
                        JettraBucketPageStore.readSinglePageFile(corruptCopy, "DOCUMENT");
                    } catch (IOException expected) {
                        failedCrc = expected.getMessage() != null && expected.getMessage().contains("CRC32");
                    }
                    JettraAssert.assertTrue(failedCrc, "Debe detectarse corrupción de checksum CRC32");

                    // Validar eliminación de directorio de bucket al ejecutar dropBucket
                    JettraAssert.assertTrue(reopened.dropBucket("DOCUMENT", "Articulos"));
                    JettraAssert.assertFalse(Files.exists(storagePath.resolve("inventario_rf59_db/buckets/Articulos")));
                }
            } finally {
                deleteDir(tempRoot);
            }
        }
    }

    @Test
    @DisplayName("RF-59: JVM-RAM mantiene buckets e índices exclusivamente en memoria sin crear archivos .jettra")
    public void testJvmRamCreatesZeroBucketDirectoriesOrJettraFiles() throws Exception {
        Path tempRoot = Files.createTempDirectory("jettra-rf59-jvmram-");
        Path storagePath = Files.createDirectories(tempRoot.resolve("data"));
        Path stateDir = Files.createDirectories(tempRoot.resolve("state"));
        try {
            JettraStoreConfig cfg = new JettraStoreConfig(isolatedProps(storagePath, stateDir, StorageMode.JVM_RAM));
            try (JettraDatabase db = new JettraDatabase("ram_only_db", cfg)) {
                db.createBucket("DOCUMENT", "Ephemeral", JettraBucketSchema.StructureType.NONE, null);
                db.getIndexManager().createIndex("Ephemeral", "idx_eph_tag", "tag", "HASH", false, db.getDocumentEngine("Ephemeral"));
                db.insertBucketRecord("DOCUMENT", "Ephemeral", "R1", Map.of("tag", "mem"));
                db.saveToDisk();

                JettraAssert.assertEquals(1, db.getIndexManager().findDocIds("Ephemeral", "tag", "mem").size());
                var stats = db.getBucketPageStats("Ephemeral");
                JettraAssert.assertEquals(0, stats.pageCount());
            }

            JettraAssert.assertFalse(Files.exists(storagePath.resolve("ram_only_db")));
            JettraAssert.assertFalse(Files.exists(storagePath.resolve("ram_only_db_indexes.json")));
            JettraAssert.assertFalse(Files.exists(storagePath.resolve("ram_only_db_sequences.json")));
        } finally {
            deleteDir(tempRoot);
        }
    }
}
