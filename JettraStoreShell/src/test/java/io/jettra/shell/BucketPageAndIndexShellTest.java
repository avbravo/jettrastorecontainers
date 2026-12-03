package io.jettra.shell;

import io.jettra.driver.JettraClient;
import io.jettra.driver.config.JettraClientConfig;
import io.jettra.store.JettraStoreServer;
import io.jettra.store.core.JettraClusterStateBackupManager;
import io.jettra.store.core.JettraStoreConfig;
import io.jettra.store.core.StorageMode;
import io.jettra.test.annotation.AfterAll;
import io.jettra.test.annotation.BeforeAll;
import io.jettra.test.annotation.DisplayName;
import io.jettra.test.annotation.Test;
import io.jettra.test.core.JettraAssert;

import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.Map;
import java.util.Properties;

/**
 * Pruebas JettraTest para RF-59 en JettraStoreShell:
 * - STATS muestra modo de almacenamiento y conteo real de páginas .jettra.
 * - SHOW BUCKETS y DESCRIBE BUCKET muestran directorio y páginas .jettra junto a índices persistidos.
 */
public class BucketPageAndIndexShellTest {

    private static JettraClusterStateBackupManager.BackupHandle suiteStateBackup;

    @BeforeAll
    public static void backupConfiguredState() {
        suiteStateBackup = JettraClusterStateBackupManager.protectConfigured();
    }

    @AfterAll
    public static void restoreConfiguredState() {
        try {
            JettraStoreServer.stopAllActiveServers();
            JettraAssert.assertEquals(0, JettraStoreServer.getActiveServerCount());
            JettraAssert.assertEquals(0, io.jettra.store.cluster.JettraClusterTransportServer.getActiveTransportCount());
        } finally {
            if (suiteStateBackup != null) {
                suiteStateBackup.close();
                suiteStateBackup = null;
            }
        }
    }

    private static int findFreePort() throws Exception {
        try (ServerSocket s = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            return s.getLocalPort();
        }
    }

    private static void deleteDir(Path dir) {
        if (dir == null || !Files.exists(dir)) return;
        try (var walk = Files.walk(dir)) {
            walk.sorted(Comparator.reverseOrder()).forEach(p -> {
                try { Files.deleteIfExists(p); } catch (Exception ignored) {}
            });
        } catch (Exception ignored) {}
    }

    @Test
    @DisplayName("RF-59: STATS, SHOW BUCKETS, DESCRIBE BUCKET y SHOW INDEXES muestran páginas .jettra e índices reales")
    public void testShellDisplaysJettraPagesAndPersistedIndexes() throws Exception {
        Path tempRoot = Files.createTempDirectory("jettra-rf59-shell-");
        Path storageDir = Files.createDirectories(tempRoot.resolve("data"));
        Path stateDir = Files.createDirectories(tempRoot.resolve("state"));
        String prevStorage = System.getProperty("jettra.storage.path");
        try {
            System.setProperty("jettra.storage.path", storageDir.toAbsolutePath().toString());
            int grpcPort = findFreePort();
            int restPort = findFreePort();

            Properties sProps = new Properties();
            sProps.setProperty("jettra.storage.path", storageDir.toAbsolutePath().toString());
            sProps.setProperty("jettra.storage.mode", StorageMode.OFF_HEAP.getCode());
            sProps.setProperty("jettra.cluster_state_config_dir", stateDir.toAbsolutePath().toString());
            sProps.setProperty("cluster.multinode.active", "off");
            sProps.setProperty("cluster.node.id", "node-shell-rf59");
            sProps.setProperty("cluster.node.role", "PRIMARY");
            sProps.setProperty("cluster.node.grpc.port", String.valueOf(grpcPort));
            sProps.setProperty("cluster.node.rest.port", String.valueOf(restPort));
            sProps.setProperty("cluster.node.ip", "127.0.0.1");
            sProps.setProperty("jettra.security.enabled", "false");
            sProps.setProperty("jettra.samples.autoload", "false");

            JettraStoreServer server = new JettraStoreServer(new JettraStoreConfig(sProps, new Properties(), sProps));
            server.start();
            try {
                JettraClient client = JettraClient.connect(JettraClientConfig.builder()
                        .defaultDatabase("pos_rf59_db")
                        .addClusterNode("127.0.0.1", grpcPort)
                        .credentials("admin", "admin-jettra")
                        .build());
                try (client) {
                    var db = server.getOrCreateDatabase("pos_rf59_db");
                    db.createBucket("DOCUMENT", "Tickets", io.jettra.store.core.JettraBucketSchema.StructureType.NONE, java.util.List.of());
                    client.createIndex("pos_rf59_db", "Tickets", "idx_tkt_num", "numero", "AUTO_INCREMENT", true);
                    client.insertDocument("pos_rf59_db", "Tickets", "T-1", Map.of("cajero", "Ana"));
                    client.insertDocument("pos_rf59_db", "Tickets", "T-2", Map.of("cajero", "Luis"));

                    try (JettraStoreShellApp shell = new JettraStoreShellApp(client)) {
                        shell.executeCommand("USE pos_rf59_db");

                        String statsOut = shell.executeCommand("STATS");
                        JettraAssert.assertTrue(statsOut.contains("Modo Almacenamiento: OFF-HEAP"), statsOut);
                        JettraAssert.assertTrue(statsOut.contains("Páginas .jettra:"), statsOut);
                        JettraAssert.assertTrue(statsOut.contains("Tickets (2)"), statsOut);

                        String bucketsOut = shell.executeCommand("SHOW BUCKETS");
                        JettraAssert.assertTrue(bucketsOut.contains("Páginas (.jettra)"), bucketsOut);
                        JettraAssert.assertTrue(bucketsOut.contains("1 pág"), bucketsOut);

                        String descOut = shell.executeCommand("DESCRIBE BUCKET Tickets");
                        JettraAssert.assertTrue(descOut.contains("Páginas .jettra: 1"), descOut);
                        JettraAssert.assertTrue(descOut.contains("Directorio:"), descOut);

                        String idxOut = shell.executeCommand("SHOW INDEXES");
                        JettraAssert.assertTrue(idxOut.contains("idx_tkt_num"), idxOut);
                        JettraAssert.assertTrue(idxOut.contains("AUTO_INCREMENT") || idxOut.contains("2"), idxOut);
                    }
                }
            } finally {
                server.stop();
            }
        } finally {
            if (prevStorage != null) System.setProperty("jettra.storage.path", prevStorage);
            else System.clearProperty("jettra.storage.path");
            deleteDir(tempRoot);
        }
    }
}
