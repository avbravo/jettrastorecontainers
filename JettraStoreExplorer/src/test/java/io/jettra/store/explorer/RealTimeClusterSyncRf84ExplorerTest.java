package io.jettra.store.explorer;

import io.jettra.server.core.JettraServer;
import io.jettra.store.JettraStoreServer;
import io.jettra.store.core.JettraClusterStateBackupManager;
import io.jettra.store.core.JettraConfigValidator;
import io.jettra.store.core.JettraDatabase;
import io.jettra.store.core.JettraStoreConfig;
import io.jettra.store.core.StorageMode;
import io.jettra.store.explorer.model.JettraDatabaseRole;
import io.jettra.store.explorer.model.JettraUser;
import io.jettra.store.explorer.plugin.JettraStorePlugin;
import io.jettra.test.annotation.AfterAll;
import io.jettra.test.annotation.BeforeAll;
import io.jettra.test.annotation.DisplayName;
import io.jettra.test.annotation.Test;
import io.jettra.test.core.JettraAssert;

import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Properties;

/**
 * Pruebas RF-84 en JettraStoreExplorer:
 * Visibilidad en tiempo real (SSE /api/cluster/events y /api/cluster/status)
 * de sincronización por nodo (BD, buckets, registros, índices y usuarios) ante parada y reinicio.
 */
public class RealTimeClusterSyncRf84ExplorerTest {

    private static JettraClusterStateBackupManager.BackupHandle backupHandle;

    @BeforeAll
    static void protectState() {
        backupHandle = JettraClusterStateBackupManager.protectConfigured();
    }

    @AfterAll
    static void restoreState() {
        try {
            App.stopAllApplications();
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
    @DisplayName("RF-84: Explorer refleja en tiempo real métricas de sincronización (SSE/JSON) y propaga usuarios hacia PRIMARY/SECONDARY")
    public void testExplorerRealtimeSyncTelemetryAndUserPropagation() throws Exception {
        Path tmp = Files.createTempDirectory("jettra_rf84_explorer_");
        int g1 = freePort(), r1 = freePort();
        int g2 = freePort(), r2 = freePort();
        int webPort = freePort();

        JettraStoreServer n1 = null, n2 = null;
        JettraServer webServer = null;
        JettraStorePlugin plugin = JettraStorePlugin.getInstance();
        String prevCfg = System.getProperty("cluster.config.path");
        String prevState = System.getProperty("jettra.cluster_state_config_dir");
        String prevStorage = System.getProperty("jettra.storage.path");
        String prevConn = System.getProperty("jettra.connection.config.file");
        String prevConnFile = System.getProperty("jettra.explorer.connections.file");
        String prevNodesFile = System.getProperty("jettra.explorer.cluster.nodes.file");
        String prevConnDir = System.getProperty("jettra.explorer.connections.dir");

        try {
            var topo = List.of(
                    new JettraConfigValidator.ClusterNodeInfo("rf84-n1", "PRIMARY", "127.0.0.1", g1, r1, tmp.resolve("n1").toString()),
                    new JettraConfigValidator.ClusterNodeInfo("rf84-n2", "SECONDARY", "127.0.0.1", g2, r2, tmp.resolve("n2").toString())
            );
            byte[] stateBytes = JettraConfigValidator.buildCanonicalClusterStateBytes(
                    topo, Map.of("rf84-n1", "RUNNING", "rf84-n2", "RUNNING"), null, 1L, "rf84-exp");

            Path clusterCfgFile = tmp.resolve("cluster.config");
            JettraConfigValidator.writeClusterConfigAtomically(clusterCfgFile, stateBytes);
            Path d1 = tmp.resolve("d1"), d2 = tmp.resolve("d2"), expState = tmp.resolve("exp-state");
            Files.createDirectories(d1); Files.createDirectories(d2); Files.createDirectories(expState);
            JettraConfigValidator.writeClusterConfigAtomically(d1.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME), stateBytes);
            JettraConfigValidator.writeClusterConfigAtomically(d2.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME), stateBytes);
            JettraConfigValidator.writeClusterConfigAtomically(expState.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME), stateBytes);

            Files.writeString(tmp.resolve("conecction.config"),
                    "cluster.ip.nodes=127.0.0.1:" + g1 + ",127.0.0.1:" + g2 + "\nusername=admin\nmultinode=true\n");

            System.setProperty("cluster.config.path", clusterCfgFile.toAbsolutePath().toString());
            System.setProperty("jettra.storage.path", tmp.resolve("exp-storage").toAbsolutePath().toString());
            System.setProperty("jettra.connection.config.file", tmp.resolve("conecction.config").toAbsolutePath().toString());
            System.setProperty("jettra.explorer.connections.file", tmp.resolve("connections.json").toAbsolutePath().toString());
            System.setProperty("jettra.explorer.cluster.nodes.file", tmp.resolve("cluster_nodes.json").toAbsolutePath().toString());
            System.setProperty("jettra.explorer.connections.dir", tmp.resolve("conn-profiles").toAbsolutePath().toString());

            System.setProperty("jettra.cluster_state_config_dir", d1.toAbsolutePath().toString());
            n1 = new JettraStoreServer(new JettraStoreConfig(nodeProps("rf84-n1", "PRIMARY", g1, r1, tmp.resolve("n1"), d1),
                    JettraConfigValidator.loadProperties(d1.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME))));
            n1.start();

            System.setProperty("jettra.cluster_state_config_dir", d2.toAbsolutePath().toString());
            n2 = new JettraStoreServer(new JettraStoreConfig(nodeProps("rf84-n2", "SECONDARY", g2, r2, tmp.resolve("n2"), d2),
                    JettraConfigValidator.loadProperties(d2.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME))));
            n2.start();

            System.setProperty("jettra.cluster_state_config_dir", expState.toAbsolutePath().toString());
            plugin.reloadRuntimeConfiguration();

            JettraDatabase db1 = n1.getOrCreateDatabase("rf84_exp_db", StorageMode.OFF_HEAP);
            var col = db1.getDocumentEngine("catalog");
            col.insert("doc-1", Map.of("_id", "doc-1", "name", "Widget"));
            db1.getIndexManager().createIndex("catalog", "idx_cat_name", "name", "BTREE", false, col);
            n1.replicateCreateIndex("rf84_exp_db", "catalog", "idx_cat_name", "name", "BTREE", false);

            var connRes = plugin.applyAndSaveClusterConnection("127.0.0.1:" + g1, "admin", false);
            JettraAssert.assertTrue(connRes.success(), "Debe conectar Explorer con node-01: " + connRes.message());
            plugin.refreshAllNodeStatuses(true);

            webServer = App.startApplication(webPort, io.jettra.server.core.storage.StorageMode.OFF_HEAP);

            HttpClient http = HttpClient.newBuilder().followRedirects(HttpClient.Redirect.NEVER).build();
            HttpResponse<String> loginRes = http.send(HttpRequest.newBuilder()
                    .uri(URI.create("http://127.0.0.1:" + webPort + "/login"))
                    .header("Content-Type", "application/x-www-form-urlencoded")
                    .POST(HttpRequest.BodyPublishers.ofString("username=admin&password=admin123"))
                    .build(), HttpResponse.BodyHandlers.ofString());
            String cookie = loginRes.headers().firstValue("Set-Cookie").orElse("");
            JettraAssert.assertFalse(cookie.isBlank(), "Debe autenticar sesión web en JettraStoreExplorer");
            String sessionCookie = cookie.split(";", 2)[0];

            // Propagar usuario desde Explorer hacia clúster PRIMARY -> SECONDARY
            JettraUser eva = new JettraUser("eva", "eva123", "RF84 User", JettraUser.GlobalRole.DEVELOPER);
            plugin.saveOrUpdateUser(eva);
            plugin.assignUserToDatabase("rf84_exp_db", "eva", JettraDatabaseRole.READ_WRITE);

            long dlEva = System.currentTimeMillis() + 3000;
            while (System.currentTimeMillis() < dlEva && n2.getSecurityManager().getUser("eva") == null) {
                Thread.sleep(100);
            }
            JettraAssert.assertNotNull(n1.getSecurityManager().getUser("eva"), "PRIMARY debe recibir usuario creado en Explorer");
            JettraAssert.assertNotNull(n2.getSecurityManager().getUser("eva"), "SECONDARY debe recibir usuario replicado");

            // Verificar JSON en tiempo real (/api/cluster/status y SSE /api/cluster/events)
            HttpResponse<String> statusRes = http.send(HttpRequest.newBuilder()
                    .uri(URI.create("http://127.0.0.1:" + webPort + "/api/cluster/status"))
                    .header("Cookie", sessionCookie)
                    .GET().build(), HttpResponse.BodyHandlers.ofString());
            JettraAssert.assertEquals(200, statusRes.statusCode());
            String stBody = statusRes.body();
            JettraAssert.assertTrue(stBody.contains("\"catalogSignature\""), "/api/cluster/status debe incluir catalogSignature");
            JettraAssert.assertTrue(stBody.contains("\"totalIndexes\":1"), "/api/cluster/status debe incluir totalIndexes real: " + stBody);
            JettraAssert.assertTrue(stBody.contains("\"totalUsers\":2"), "/api/cluster/status debe incluir totalUsers replicado: " + stBody);

            HttpResponse<String> sseRes = http.send(HttpRequest.newBuilder()
                    .uri(URI.create("http://127.0.0.1:" + webPort + "/api/cluster/events"))
                    .header("Cookie", sessionCookie)
                    .GET().build(), HttpResponse.BodyHandlers.ofString());
            JettraAssert.assertEquals(200, sseRes.statusCode());
            JettraAssert.assertTrue(sseRes.body().contains("event: cluster_status") && sseRes.body().contains("\"syncState\""),
                    "Canal SSE /api/cluster/events debe emitir syncState en vivo");

            // Detener rf84-n2 -> Explorer refleja inmediatamente estado OFFLINE en /api/cluster/status
            n2.stop();
            n2 = null;
            plugin.refreshAllNodeStatuses(true);
            HttpResponse<String> downRes = http.send(HttpRequest.newBuilder()
                    .uri(URI.create("http://127.0.0.1:" + webPort + "/api/cluster/status"))
                    .header("Cookie", sessionCookie)
                    .GET().build(), HttpResponse.BodyHandlers.ofString());
            JettraAssert.assertTrue(downRes.body().contains("\"inactiveCount\":1") || downRes.body().contains("\"offlineOthers\":1"),
                    "Explorer debe reflejar rf84-n2 OFFLINE tras stop");
        } finally {
            try { plugin.deleteUser("eva"); } catch (Exception ignored) {}
            if (webServer != null) try { App.stopApplication(webServer); } catch (Exception ignored) {}
            if (n2 != null) try { n2.stop(); } catch (Exception ignored) {}
            if (n1 != null) try { n1.stop(); } catch (Exception ignored) {}
            if (prevCfg != null) System.setProperty("cluster.config.path", prevCfg); else System.clearProperty("cluster.config.path");
            if (prevState != null) System.setProperty("jettra.cluster_state_config_dir", prevState); else System.clearProperty("jettra.cluster_state_config_dir");
            if (prevStorage != null) System.setProperty("jettra.storage.path", prevStorage); else System.clearProperty("jettra.storage.path");
            if (prevConn != null) System.setProperty("jettra.connection.config.file", prevConn); else System.clearProperty("jettra.connection.config.file");
            if (prevConnFile != null) System.setProperty("jettra.explorer.connections.file", prevConnFile); else System.clearProperty("jettra.explorer.connections.file");
            if (prevNodesFile != null) System.setProperty("jettra.explorer.cluster.nodes.file", prevNodesFile); else System.clearProperty("jettra.explorer.cluster.nodes.file");
            if (prevConnDir != null) System.setProperty("jettra.explorer.connections.dir", prevConnDir); else System.clearProperty("jettra.explorer.connections.dir");
            try { plugin.reloadRuntimeConfiguration(); } catch (Exception ignored) {}
            JettraExplorerTestCleanup.deleteRecursively(tmp);
        }
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g1, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g2, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", webPort, 2000));
    }
}
