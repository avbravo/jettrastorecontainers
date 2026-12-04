package io.jettra.shell;

import io.jettra.store.JettraStoreServer;
import io.jettra.store.core.JettraClusterStateBackupManager;
import io.jettra.store.core.JettraConfigValidator;
import io.jettra.store.core.JettraDatabase;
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
import java.util.List;
import java.util.Map;
import java.util.Properties;

/**
 * Pruebas RF-84 en JettraStoreShell:
 * Visualización en tiempo real de sincronización por nodo (show nodes / show sync / cluster live)
 * y propagación real de usuarios y roles asignados desde Shell hacia PRIMARY y SECONDARY.
 */
public class RealTimeSyncAndUsersRf84ShellTest {

    private static JettraClusterStateBackupManager.BackupHandle backupHandle;

    @BeforeAll
    static void protectState() {
        backupHandle = JettraClusterStateBackupManager.protectConfigured();
    }

    @AfterAll
    static void restoreState() {
        try {
            JettraStoreServer.stopAllActiveServers();
        } finally {
            if (backupHandle != null) {
                backupHandle.close();
                backupHandle = null;
            }
        }
    }

    private static int freePort() throws Exception {
        try (ServerSocket ss = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            return ss.getLocalPort();
        }
    }

    private static Properties nodeProps(String id, String role, int grpc, int rest, Path dataDir, Path stateDir) {
        Properties p = new Properties();
        p.setProperty("cluster.node.id", id);
        p.setProperty("cluster.node.role", role);
        p.setProperty("jettra.node.ip", "127.0.0.1");
        p.setProperty("jettra.network.grpc.port", String.valueOf(grpc));
        p.setProperty("jettra.network.rest.port", String.valueOf(rest));
        p.setProperty("jettra.storage.path", dataDir.toAbsolutePath().toString());
        p.setProperty("jettra.cluster_state_config_dir", stateDir.toAbsolutePath().toString());
        p.setProperty("jettra.storage.mode", "OFF_HEAP");
        p.setProperty("cluster.multinode.active", "on");
        p.setProperty("jettrapolice.active", "false");
        return p;
    }

    @Test
    @DisplayName("RF-84: Shell muestra estado de sincronización en vivo en show nodes / show sync y sincroniza usuarios hacia el clúster")
    public void testShellRealtimeSyncViewAndClusterUserSync() throws Exception {
        Path tmp = Files.createTempDirectory("jettra_rf84_shell_");
        int g1 = freePort(), r1 = freePort();
        int g2 = freePort(), r2 = freePort();

        String prevCluster = System.getProperty("cluster.config.path");
        String prevState = System.getProperty("jettra.cluster_state_config_dir");

        JettraStoreServer n1 = null, n2 = null;
        JettraStoreShellApp shell = null;
        try {
            var topo = List.of(
                    new JettraConfigValidator.ClusterNodeInfo("node-01", "PRIMARY", "127.0.0.1", g1, r1, tmp.resolve("n1").toString()),
                    new JettraConfigValidator.ClusterNodeInfo("node-02", "SECONDARY", "127.0.0.1", g2, r2, tmp.resolve("n2").toString())
            );
            byte[] stateBytes = JettraConfigValidator.buildCanonicalClusterStateBytes(
                    topo, Map.of("node-01", "RUNNING", "node-02", "RUNNING"), null, 1L, "rf84-shell");

            Path d1 = tmp.resolve("d1"), d2 = tmp.resolve("d2");
            Files.createDirectories(d1); Files.createDirectories(d2);
            Path s1File = d1.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME);
            Path s2File = d2.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME);
            JettraConfigValidator.writeClusterConfigAtomically(s1File, stateBytes);
            JettraConfigValidator.writeClusterConfigAtomically(s2File, stateBytes);

            n1 = new JettraStoreServer(new JettraStoreConfig(nodeProps("node-01", "PRIMARY", g1, r1, tmp.resolve("n1"), d1),
                    JettraConfigValidator.loadProperties(s1File)));
            n1.start();
            n2 = new JettraStoreServer(new JettraStoreConfig(nodeProps("node-02", "SECONDARY", g2, r2, tmp.resolve("n2"), d2),
                    JettraConfigValidator.loadProperties(s2File)));
            n2.start();

            JettraDatabase db1 = n1.getOrCreateDatabase("rf84_cli_db", StorageMode.OFF_HEAP);
            var orders = db1.getDocumentEngine("orders");
            orders.insert("o-1", Map.of("_id", "o-1", "code", "X1"));
            db1.getIndexManager().createIndex("orders", "idx_cli_code", "code", "HASH", false, orders);
            n1.replicateCreateIndex("rf84_cli_db", "orders", "idx_cli_code", "code", "HASH", false);

            System.setProperty("jettra.cluster_state_config_dir", d1.toAbsolutePath().toString());
            System.setProperty("cluster.config.path", s1File.toAbsolutePath().toString());

            shell = new JettraStoreShellApp(false);
            shell.connectAndLogin("127.0.0.1", g1, "admin", "admin-jettra");

            String createUsrOut = shell.executeCommand("CREATE USER mateo PASSWORD pass123 ROLE DEVELOPER");
            JettraAssert.assertTrue(createUsrOut.contains("[SUCCESS]"), createUsrOut);
            String grantOut = shell.executeCommand("GRANT DB_OWNER ON rf84_cli_db TO mateo");
            JettraAssert.assertTrue(grantOut.contains("[SUCCESS]"), grantOut);

            long dl = System.currentTimeMillis() + 3000;
            while (System.currentTimeMillis() < dl && n2.getSecurityManager().getUser("mateo") == null) {
                Thread.sleep(100);
            }
            JettraAssert.assertNotNull(n1.getSecurityManager().getUser("mateo"), "PRIMARY debe almacenar usuario mateo");
            JettraAssert.assertNotNull(n2.getSecurityManager().getUser("mateo"), "SECONDARY debe replicar usuario mateo");

            String showUsersOut = shell.executeCommand("show users");
            JettraAssert.assertTrue(showUsersOut.contains("mateo") && showUsersOut.contains("rf84_cli_db:DB_OWNER"),
                    "show users debe mostrar el usuario y rol asignado sincronizados:\n" + showUsersOut);

            String showNodesOut = shell.executeCommand("show nodes");
            JettraAssert.assertTrue(showNodesOut.contains("Sync") && showNodesOut.contains("Datos (BD/Bkt/Reg/Idx/Us)"),
                    "show nodes debe mostrar columnas de sincronización e inventario real:\n" + showNodesOut);
            JettraAssert.assertTrue(showNodesOut.contains("RUNNING") && showNodesOut.contains("node-01") && showNodesOut.contains("node-02"),
                    showNodesOut);

            String showSyncOut = shell.executeCommand("show sync");
            JettraAssert.assertTrue(showSyncOut.contains("JETTRASTORE CLUSTER LIVE EVENT STREAM"),
                    "show sync debe mostrar topología sincronizada y stream de eventos:\n" + showSyncOut);
        } finally {
            if (shell != null) try { shell.close(); } catch (Exception ignored) {}
            if (n2 != null) try { n2.stop(); } catch (Exception ignored) {}
            if (n1 != null) try { n1.stop(); } catch (Exception ignored) {}
            if (prevCluster != null) System.setProperty("cluster.config.path", prevCluster); else System.clearProperty("cluster.config.path");
            if (prevState != null) System.setProperty("jettra.cluster_state_config_dir", prevState); else System.clearProperty("jettra.cluster_state_config_dir");
            try (var walk = Files.walk(tmp)) {
                walk.sorted(java.util.Comparator.reverseOrder()).forEach(p -> {
                    try { Files.deleteIfExists(p); } catch (Exception ignored) {}
                });
            } catch (Exception ignored) {}
        }
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g1, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g2, 2000));
    }
}
