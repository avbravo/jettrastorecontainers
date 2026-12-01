package io.jettra.driver;

import io.jettra.driver.config.JettraClientConfig;
import io.jettra.store.JettraStoreServer;
import io.jettra.store.core.JettraBucketSchema;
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
import java.util.*;

/**
 * Pruebas JettraTest para RF-59 en JettraStoreDriver:
 * - Exposición de métricas reales de directorio y páginas .jettra vía JettraClient.
 * - Persistencia y sincronización de índices tras reinicio completo del servidor JettraStore.
 */
public class BucketPageAndIndexDriverTest {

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

    private static JettraStoreConfig createServerConfig(Path storageDir, Path stateDir, int grpcPort, int restPort) {
        Properties props = new Properties();
        props.setProperty("jettra.storage.path", storageDir.toAbsolutePath().toString());
        props.setProperty("jettra.storage.mode", StorageMode.OFF_HEAP.getCode());
        props.setProperty("jettra.cluster_state_config_dir", stateDir.toAbsolutePath().toString());
        props.setProperty("cluster.multinode.active", "off");
        props.setProperty("cluster.node.id", "node-driver-rf59");
        props.setProperty("cluster.node.role", "PRIMARY");
        props.setProperty("cluster.node.grpc.port", String.valueOf(grpcPort));
        props.setProperty("cluster.node.rest.port", String.valueOf(restPort));
        props.setProperty("cluster.node.ip", "127.0.0.1");
        props.setProperty("jettra.security.enabled", "false");
        props.setProperty("jettra.samples.autoload", "false");
        return new JettraStoreConfig(props, new Properties(), props);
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
    @DisplayName("RF-59: JettraClient expone BucketPageStats (.jettra) y sincroniza índices reales tras reinicio")
    public void testDriverBucketPageStatsAndRestartSync() throws Exception {
        Path tempRoot = Files.createTempDirectory("jettra-rf59-driver-");
        Path storageDir = Files.createDirectories(tempRoot.resolve("data"));
        Path stateDir = Files.createDirectories(tempRoot.resolve("state"));
        String prevStorage = System.getProperty("jettra.storage.path");
        try {
            System.setProperty("jettra.storage.path", storageDir.toAbsolutePath().toString());
            int grpcPort = findFreePort();
            int restPort = findFreePort();
            JettraStoreServer server1 = new JettraStoreServer(createServerConfig(storageDir, stateDir, grpcPort, restPort));
            server1.start();
            try {
                var clientCfg = JettraClientConfig.builder()
                        .defaultDatabase("erp_rf59_db")
                        .addClusterNode("127.0.0.1", grpcPort)
                        .credentials("admin", "admin-jettra")
                        .build();
                try (JettraClient client = JettraClient.connect(clientCfg)) {
                    var db = server1.getOrCreateDatabase("erp_rf59_db");
                    db.createBucket("DOCUMENT", "Facturas", JettraBucketSchema.StructureType.NONE, List.of());
                    client.createIndex("erp_rf59_db", "Facturas", "idx_fac_monto", "monto", "NUMERIC", false);
                    client.createIndex("erp_rf59_db", "Facturas", "idx_fac_cliente", "cliente", "BTREE", false);

                    client.insertDocument("erp_rf59_db", "Facturas", "F-1",
                            Map.of("cliente", "ACME", "monto", 150.0));
                    client.insertDocument("erp_rf59_db", "Facturas", "F-2",
                            Map.of("cliente", "BETA", "monto", 320.0));

                    var stats = client.getBucketPageStats("erp_rf59_db", "Facturas");
                    JettraAssert.assertTrue(stats.pageCount() >= 1, "Debe reportar páginas .jettra en disco");
                    JettraAssert.assertTrue(stats.totalPageBytes() > 0L);
                    JettraAssert.assertTrue(stats.directoryPath().contains("buckets"));
                    JettraAssert.assertTrue(stats.pageFiles().contains("page_000001.jettra"));
                }
            } finally {
                server1.stop();
            }

            // Reiniciar servidor en nueva instancia y validar recuperación en JettraClient
            int grpcPort2 = findFreePort();
            int restPort2 = findFreePort();
            JettraStoreServer server2 = new JettraStoreServer(createServerConfig(storageDir, stateDir, grpcPort2, restPort2));
            server2.start();
            try {
                var clientCfg2 = JettraClientConfig.builder()
                        .defaultDatabase("erp_rf59_db")
                        .addClusterNode("127.0.0.1", grpcPort2)
                        .credentials("admin", "admin-jettra")
                        .build();
                try (JettraClient client2 = JettraClient.connect(clientCfg2)) {
                    client2.syncDatabaseFromPrimary("127.0.0.1", grpcPort2, "erp_rf59_db");
                    var pageStats = client2.getBucketPageStats("erp_rf59_db", "Facturas");
                    JettraAssert.assertTrue(pageStats.pageCount() >= 1);
                    JettraAssert.assertEquals(2L, client2.count("erp_rf59_db", "Facturas"));
                    JettraAssert.assertEquals(1, client2.findIdsByBucketIndex("erp_rf59_db", "Facturas", "cliente", "ACME").size());
                    JettraAssert.assertEquals(1, client2.findIdsByNumericRange("erp_rf59_db", "Facturas", "monto", 200.0, 400.0).size());
                }
            } finally {
                server2.stop();
            }
        } finally {
            if (prevStorage != null) System.setProperty("jettra.storage.path", prevStorage);
            else System.clearProperty("jettra.storage.path");
            deleteDir(tempRoot);
        }
    }
}
