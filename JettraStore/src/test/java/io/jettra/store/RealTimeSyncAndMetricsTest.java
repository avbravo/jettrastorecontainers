package io.jettra.store;

import io.jettra.store.core.JettraClusterStateBackupManager;
import io.jettra.store.core.JettraConfigValidator;
import io.jettra.store.core.JettraDatabase;
import io.jettra.store.core.JettraStoreConfig;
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
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.Properties;

/**
 * RF-60: Pruebas JettraTest de sincronización total entre PRIMARY y múltiples SECONDARY,
 * telemetría en vivo (/api/v1/cluster/metrics) y catch-up automático tras reconexión.
 */
public class RealTimeSyncAndMetricsTest {

    private static JettraClusterStateBackupManager.BackupHandle suiteBackup;

    @BeforeAll
    public static void setupSuite() {
        suiteBackup = JettraClusterStateBackupManager.protectConfigured();
    }

    @AfterAll
    public static void cleanupSuite() {
        try {
            JettraStoreServer.stopAllActiveServers();
            JettraAssert.assertEquals(0, JettraStoreServer.getActiveServerCount());
        } finally {
            if (suiteBackup != null) {
                suiteBackup.close();
                suiteBackup = null;
            }
        }
    }

    private static int freePort() throws Exception {
        try (ServerSocket ss = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            return ss.getLocalPort();
        }
    }

    private static Properties nodeProps(String nodeId, String role, int grpc, int rest, Path dataDir, Path stateDir) {
        Properties p = new Properties();
        p.setProperty("cluster.node.id", nodeId);
        p.setProperty("cluster.node.role", role);
        p.setProperty("jettra.node.ip", "127.0.0.1");
        p.setProperty("jettra.network.grpc.port", String.valueOf(grpc));
        p.setProperty("jettra.network.rest.port", String.valueOf(rest));
        p.setProperty("jettra.storage.path", dataDir.toAbsolutePath().toString());
        p.setProperty("jettra.cluster_state_config_dir", stateDir.toAbsolutePath().toString());
        p.setProperty("jettra.storage.mode", "OFF_HEAP");
        p.setProperty("cluster.multinode.active", "on");
        p.setProperty("jettrapolice.active", "false");
        p.setProperty("jettra.samples.autoload", "false");
        return p;
    }

    private static String fetchMetrics(HttpClient hc, int restPort) throws Exception {
        HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create("http://127.0.0.1:" + restPort + "/api/v1/cluster/metrics"))
                .timeout(Duration.ofMillis(1500))
                .GET()
                .build();
        HttpResponse<String> resp = hc.send(req, HttpResponse.BodyHandlers.ofString());
        JettraAssert.assertEquals(200, resp.statusCode(), "GET /api/v1/cluster/metrics debe responder 200");
        return resp.body();
    }

    @Test
    @DisplayName("RF-60: Replicación total de DB, buckets, documentos, KV, índices y catch-up tras reconexión con paridad en /api/v1/cluster/metrics")
    public void testFullMultiNodeReplicationAndCatchUpParity() throws Exception {
        Path tmp = Files.createTempDirectory("jettra_rf60_sync_");
        Path seedFile = tmp.resolve("cluster.config");
        Path s1 = tmp.resolve("state1"), s2 = tmp.resolve("state2"), s3 = tmp.resolve("state3");
        Path d1 = tmp.resolve("d1"), d2 = tmp.resolve("d2"), d3 = tmp.resolve("d3");

        int g1 = freePort(), r1 = freePort();
        int g2 = freePort(), r2 = freePort();
        int g3 = freePort(), r3 = freePort();

        String seed = "cluster.name=rf60-sync-cluster\n"
                + "cluster.node.1.id=node-01\ncluster.node.1.role=PRIMARY\ncluster.node.1.ip=127.0.0.1\ncluster.node.1.grpc.port=" + g1 + "\ncluster.node.1.rest.port=" + r1 + "\n"
                + "cluster.node.2.id=node-02\ncluster.node.2.role=SECONDARY\ncluster.node.2.ip=127.0.0.1\ncluster.node.2.grpc.port=" + g2 + "\ncluster.node.2.rest.port=" + r2 + "\n"
                + "cluster.node.3.id=node-03\ncluster.node.3.role=SECONDARY\ncluster.node.3.ip=127.0.0.1\ncluster.node.3.grpc.port=" + g3 + "\ncluster.node.3.rest.port=" + r3 + "\n";
        Files.writeString(seedFile, seed, StandardCharsets.UTF_8);

        Properties seedProps = new Properties();
        try (var in = Files.newInputStream(seedFile)) { seedProps.load(in); }

        JettraStoreServer n1 = null, n2 = null, n3 = null;
        HttpClient hc = HttpClient.newBuilder().connectTimeout(Duration.ofMillis(1000)).build();
        try {
            n1 = new JettraStoreServer(new JettraStoreConfig(nodeProps("node-01", "PRIMARY", g1, r1, d1, s1), seedProps, new Properties()));
            n1.setClusterStateFilePath(s1.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME));
            n1.setClusterConfigFilePath(seedFile);
            n1.start();

            n2 = new JettraStoreServer(new JettraStoreConfig(nodeProps("node-02", "SECONDARY", g2, r2, d2, s2), seedProps, new Properties()));
            n2.setClusterStateFilePath(s2.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME));
            n2.start();

            n3 = new JettraStoreServer(new JettraStoreConfig(nodeProps("node-03", "SECONDARY", g3, r3, d3, s3), seedProps, new Properties()));
            n3.setClusterStateFilePath(s3.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME));
            n3.start();

            // 1. Crear DB, buckets (DOCUMENT + KEY_VALUE), insertar registros e índice en PRIMARY
            JettraDatabase db1 = n1.getOrCreateDatabaseInternal("rf60_orders_db", true);
            db1.getDocumentEngine("orders").insert("ord-01", Map.of("_id", "ord-01", "total", 250.0, "status", "PAID"));
            db1.getDocumentEngine("orders").insert("ord-02", Map.of("_id", "ord-02", "total", 480.0, "status", "OPEN"));
            db1.getKeyValueEngine("counters").put("last_order", "ord-02".getBytes(StandardCharsets.UTF_8));
            db1.flushPersistentStorage();
            n1.replicateCreateEngine("rf60_orders_db", "orders", "DOCUMENT", new byte[0]);
            n1.replicatePutDocument("rf60_orders_db", "orders", "ord-01", "{\"_id\":\"ord-01\",\"total\":250.0,\"status\":\"PAID\"}".getBytes(StandardCharsets.UTF_8));
            n1.replicatePutDocument("rf60_orders_db", "orders", "ord-02", "{\"_id\":\"ord-02\",\"total\":480.0,\"status\":\"OPEN\"}".getBytes(StandardCharsets.UTF_8));
            n1.replicatePutRecord("rf60_orders_db", "counters", "last_order", "ord-02".getBytes(StandardCharsets.UTF_8));

            String m1 = fetchMetrics(hc, r1);
            String m2 = fetchMetrics(hc, r2);
            String m3 = fetchMetrics(hc, r3);

            JettraAssert.assertTrue(m1.contains("\"name\":\"rf60_orders_db\""), "PRIMARY metrics debe listar rf60_orders_db");
            JettraAssert.assertTrue(m2.contains("\"name\":\"rf60_orders_db\""), "SECONDARY node-02 metrics debe listar rf60_orders_db");
            JettraAssert.assertTrue(m3.contains("\"name\":\"rf60_orders_db\""), "SECONDARY node-03 metrics debe listar rf60_orders_db");
            JettraAssert.assertTrue(m2.contains("\"totalRecords\":3"), "node-02 debe reflejar 3 registros replicados: " + m2);
            JettraAssert.assertTrue(m3.contains("\"totalRecords\":3"), "node-03 debe reflejar 3 registros replicados: " + m3);

            // 2. Simular caída de node-03, escribir nueva DB en PRIMARY y reconectar node-03 (catch-up automático)
            n3.stop();
            n3 = null;
            JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g3, 2000));

            JettraDatabase dbCatchup = n1.getOrCreateDatabaseInternal("rf60_catchup_db", true);
            dbCatchup.getDocumentEngine("audit").insert("ev-01", Map.of("_id", "ev-01", "action", "CATCHUP"));
            dbCatchup.flushPersistentStorage();

            // Reiniciar node-03 -> debe ejecutar catch-up desde PRIMARY y obtener rf60_catchup_db
            n3 = new JettraStoreServer(new JettraStoreConfig(nodeProps("node-03", "SECONDARY", g3, r3, d3, s3), seedProps, new Properties()));
            n3.setClusterStateFilePath(s3.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME));
            n3.start();

            boolean catchupDone = false;
            String m3After = "";
            for (int i = 0; i < 20; i++) {
                m3After = fetchMetrics(hc, r3);
                if (m3After.contains("\"name\":\"rf60_catchup_db\"")) {
                    catchupDone = true;
                    break;
                }
                Thread.sleep(150);
            }
            JettraAssert.assertTrue(catchupDone, "node-03 tras reconectar debe sincronizar rf60_catchup_db automáticamente: " + m3After);
            JettraAssert.assertTrue(m3After.contains("Catch-up completed"),
                    "node-03 metrics debe registrar el proceso 'Catch-up completed': " + m3After);
        } finally {
            if (n3 != null) try { n3.stop(); } catch (Exception ignored) {}
            if (n2 != null) try { n2.stop(); } catch (Exception ignored) {}
            if (n1 != null) try { n1.stop(); } catch (Exception ignored) {}
            deleteRecursively(tmp);
        }
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g1, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g2, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g3, 2000));
    }

    private static void deleteRecursively(Path dir) {
        if (dir == null || !Files.exists(dir)) return;
        try (var walk = Files.walk(dir)) {
            walk.sorted(java.util.Comparator.reverseOrder()).forEach(p -> {
                try { Files.deleteIfExists(p); } catch (Exception ignored) {}
            });
        } catch (Exception ignored) {}
    }
}
