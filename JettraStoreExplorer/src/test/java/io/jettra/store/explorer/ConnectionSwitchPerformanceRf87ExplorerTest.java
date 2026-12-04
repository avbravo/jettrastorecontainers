package io.jettra.store.explorer;

import io.jettra.server.core.JettraServer;
import io.jettra.store.JettraStoreServer;
import io.jettra.store.core.JettraClusterStateBackupManager;
import io.jettra.store.core.JettraConfigValidator;
import io.jettra.store.core.JettraStoreConfig;
import io.jettra.store.explorer.model.ConnectionProfile;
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
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

/**
 * Pruebas JettraTest para RF-87 en JettraStoreExplorer:
 * - Cambio rápido y de baja latencia entre conexiones válidas de clúster (/api/connections/switch y plugin).
 * - Cambio desde una conexión lenta/colgada o caída hacia una conexión activa sin bloqueo al liberar recursos.
 * - Cambios consecutivos rápidos (race conditions): prevalece siempre la última conexión seleccionada.
 */
public class ConnectionSwitchPerformanceRf87ExplorerTest {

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
    @DisplayName("RF-87: Cambio rápido de conexión, tolerancia a conexión lenta/caída y control de race conditions")
    public void testFastConnectionSwitchLowLatencyAndRaceSafety() throws Exception {
        Path tmp = Files.createTempDirectory("jettra_rf87_switch_");
        int ag1 = freePort(), ar1 = freePort();
        int ag2 = freePort(), ar2 = freePort();
        int bg1 = freePort(), br1 = freePort();
        int slowPort = freePort();
        int deadPort = freePort();
        int webPort = freePort();

        JettraStoreServer a1 = null, a2 = null, b1 = null;
        JettraServer webServer = null;
        ServerSocket hangingSocket = new ServerSocket(slowPort, 8, InetAddress.getByName("127.0.0.1"));
        JettraStorePlugin plugin = JettraStorePlugin.getInstance();

        String prevCfg = System.getProperty("cluster.config.path");
        String prevState = System.getProperty("jettra.cluster_state_config_dir");
        String prevStorage = System.getProperty("jettra.storage.path");
        String prevConn = System.getProperty("jettra.connection.config.file");
        String prevConnFile = System.getProperty("jettra.explorer.connections.file");
        String prevNodesFile = System.getProperty("jettra.explorer.cluster.nodes.file");
        String prevConnDir = System.getProperty("jettra.explorer.connections.dir");

        try {
            var topoA = List.of(
                    new JettraConfigValidator.ClusterNodeInfo("rf87-a1", "PRIMARY", "127.0.0.1", ag1, ar1, tmp.resolve("a1").toString()),
                    new JettraConfigValidator.ClusterNodeInfo("rf87-a2", "SECONDARY", "127.0.0.1", ag2, ar2, tmp.resolve("a2").toString())
            );
            byte[] stateA = JettraConfigValidator.buildCanonicalClusterStateBytes(
                    topoA, Map.of("rf87-a1", "RUNNING", "rf87-a2", "RUNNING"), null, 1L, "rf87-alpha");

            var topoB = List.of(
                    new JettraConfigValidator.ClusterNodeInfo("rf87-b1", "PRIMARY", "127.0.0.1", bg1, br1, tmp.resolve("b1").toString())
            );
            byte[] stateB = JettraConfigValidator.buildCanonicalClusterStateBytes(
                    topoB, Map.of("rf87-b1", "RUNNING"), null, 1L, "rf87-beta");

            Path cfgA = tmp.resolve("clusterA.config");
            Path cfgB = tmp.resolve("clusterB.config");
            Path sa1 = tmp.resolve("sa1"), sa2 = tmp.resolve("sa2"), sb1 = tmp.resolve("sb1"), expState = tmp.resolve("exp-state");
            Files.createDirectories(sa1); Files.createDirectories(sa2); Files.createDirectories(sb1); Files.createDirectories(expState);
            JettraConfigValidator.writeClusterConfigAtomically(cfgA, stateA);
            JettraConfigValidator.writeClusterConfigAtomically(cfgB, stateB);
            JettraConfigValidator.writeClusterConfigAtomically(sa1.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME), stateA);
            JettraConfigValidator.writeClusterConfigAtomically(sa2.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME), stateA);
            JettraConfigValidator.writeClusterConfigAtomically(sb1.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME), stateB);
            JettraConfigValidator.writeClusterConfigAtomically(expState.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME), stateA);
            Files.writeString(tmp.resolve("conecction.config"),
                    "cluster.ip.nodes=127.0.0.1:" + ag1 + ",127.0.0.1:" + ag2 + "\nusername=admin\nmultinode=true\n");

            System.setProperty("jettra.storage.path", tmp.resolve("exp-storage").toAbsolutePath().toString());
            System.setProperty("jettra.connection.config.file", tmp.resolve("conecction.config").toAbsolutePath().toString());
            System.setProperty("jettra.explorer.connections.file", tmp.resolve("connections.json").toAbsolutePath().toString());
            System.setProperty("jettra.explorer.cluster.nodes.file", tmp.resolve("cluster_nodes.json").toAbsolutePath().toString());
            System.setProperty("jettra.explorer.connections.dir", tmp.resolve("conn-profiles").toAbsolutePath().toString());

            System.setProperty("cluster.config.path", cfgA.toAbsolutePath().toString());
            System.setProperty("jettra.cluster_state_config_dir", sa1.toAbsolutePath().toString());
            a1 = new JettraStoreServer(new JettraStoreConfig(nodeProps("rf87-a1", "PRIMARY", ag1, ar1, tmp.resolve("a1"), sa1),
                    JettraConfigValidator.loadProperties(sa1.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME))));
            a1.start();

            System.setProperty("jettra.cluster_state_config_dir", sa2.toAbsolutePath().toString());
            a2 = new JettraStoreServer(new JettraStoreConfig(nodeProps("rf87-a2", "SECONDARY", ag2, ar2, tmp.resolve("a2"), sa2),
                    JettraConfigValidator.loadProperties(sa2.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME))));
            a2.start();

            System.setProperty("cluster.config.path", cfgB.toAbsolutePath().toString());
            System.setProperty("jettra.cluster_state_config_dir", sb1.toAbsolutePath().toString());
            b1 = new JettraStoreServer(new JettraStoreConfig(nodeProps("rf87-b1", "PRIMARY", bg1, br1, tmp.resolve("b1"), sb1),
                    JettraConfigValidator.loadProperties(sb1.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME))));
            b1.start();

            System.setProperty("cluster.config.path", cfgA.toAbsolutePath().toString());
            System.setProperty("jettra.cluster_state_config_dir", expState.toAbsolutePath().toString());
            plugin.reloadRuntimeConfiguration();
            plugin.loadConnections();
            for (var existing : List.copyOf(plugin.getConnectionProfiles())) {
                if (!"conn_local".equalsIgnoreCase(existing.getId())) {
                    plugin.deleteProfile(existing.getId());
                }
            }
            // conn_alpha incluye una semilla muerta por delante y una viva detrás para verificar sondeo paralelo O(1)
            plugin.saveOrUpdateProfile(new ConnectionProfile("conn_alpha", "Cluster Alpha",
                    "tcp://127.0.0.1:" + deadPort + ",127.0.0.1:" + ag2 + ",127.0.0.1:" + ag1, "admin", "admin123", true), "conn_local");
            plugin.saveOrUpdateProfile(new ConnectionProfile("conn_beta", "Cluster Beta",
                    "tcp://127.0.0.1:" + bg1, "admin", "admin123", false));
            plugin.saveOrUpdateProfile(new ConnectionProfile("conn_slow", "Cluster Lento",
                    "tcp://127.0.0.1:" + slowPort + ",127.0.0.1:" + deadPort, "admin", "admin123", false));

            webServer = App.startApplication(webPort, io.jettra.server.core.storage.StorageMode.OFF_HEAP);

            HttpClient http = HttpClient.newBuilder().followRedirects(HttpClient.Redirect.NEVER).build();
            HttpResponse<String> loginRes = http.send(HttpRequest.newBuilder()
                    .uri(URI.create("http://127.0.0.1:" + webPort + "/login"))
                    .header("Content-Type", "application/x-www-form-urlencoded")
                    .POST(HttpRequest.BodyPublishers.ofString("username=admin&password=admin123&connectionId=conn_alpha"))
                    .build(), HttpResponse.BodyHandlers.ofString());
            String cookie = loginRes.headers().firstValue("Set-Cookie").orElse("").split(";", 2)[0];
            JettraAssert.assertFalse(cookie.isBlank(), "Debe autenticar en Explorer");

            // Verificar que la plantilla incluye AbortController + /api/connections/switch + epoch guard
            HttpResponse<String> clusterPage = http.send(HttpRequest.newBuilder()
                    .uri(URI.create("http://127.0.0.1:" + webPort + "/cluster"))
                    .header("Cookie", cookie).GET().build(), HttpResponse.BodyHandlers.ofString());
            JettraAssert.assertTrue(clusterPage.body().contains("/api/connections/switch")
                            && clusterPage.body().contains("AbortController")
                            && clusterPage.body().contains("connectionSwitchEpoch"),
                    "La UI debe usar /api/connections/switch con AbortController y guarda de época");

            // 1. Cambio rápido entre dos conexiones válidas (conn_alpha -> conn_beta -> conn_alpha) con baja latencia
            long t1 = System.nanoTime();
            HttpResponse<String> swBeta = http.send(HttpRequest.newBuilder()
                    .uri(URI.create("http://127.0.0.1:" + webPort + "/api/connections/switch"))
                    .header("Cookie", cookie)
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString("{\"connectionId\":\"conn_beta\"}"))
                    .build(), HttpResponse.BodyHandlers.ofString());
            long elapsedBetaMs = (System.nanoTime() - t1) / 1_000_000L;
            JettraAssert.assertEquals(200, swBeta.statusCode(), swBeta.body());
            JettraAssert.assertTrue(swBeta.body().contains("\"success\":true")
                            && swBeta.body().contains("\"activeConnectionId\":\"conn_beta\"")
                            && swBeta.body().contains("\"primaryNodeId\":\"rf87-b1\"")
                            && swBeta.body().contains("\"switchLatencyMs\""),
                    "Cambio a conn_beta debe actualizar contexto y PRIMARY: " + swBeta.body());
            JettraAssert.assertTrue(elapsedBetaMs < 1500L,
                    "Cambio entre conexiones activas debe tener baja latencia (<1500ms), fue: " + elapsedBetaMs + " ms");

            long t2 = System.nanoTime();
            HttpResponse<String> swAlpha = http.send(HttpRequest.newBuilder()
                    .uri(URI.create("http://127.0.0.1:" + webPort + "/api/connections/switch"))
                    .header("Cookie", cookie)
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString("{\"connectionId\":\"conn_alpha\"}"))
                    .build(), HttpResponse.BodyHandlers.ofString());
            long elapsedAlphaMs = (System.nanoTime() - t2) / 1_000_000L;
            JettraAssert.assertEquals(200, swAlpha.statusCode(), swAlpha.body());
            JettraAssert.assertTrue(swAlpha.body().contains("\"activeConnectionId\":\"conn_alpha\"")
                            && swAlpha.body().contains("\"primaryNodeId\":\"rf87-a1\""),
                    "Cambio a conn_alpha debe resolver PRIMARY rf87-a1: " + swAlpha.body());
            JettraAssert.assertTrue(elapsedAlphaMs < 1500L,
                    "Cambio paralelo a conn_alpha (con semilla muerta previa) debe ser ágil (<1500ms), fue: " + elapsedAlphaMs + " ms");

            // 2. Cambio desde conexión lenta/colgada (conn_slow) hacia conexión activa (conn_beta)
            plugin.connectProfile("conn_slow");
            long tSlowToBeta = System.nanoTime();
            var resSlowToBeta = plugin.connectProfile("conn_beta");
            long slowToBetaMs = (System.nanoTime() - tSlowToBeta) / 1_000_000L;
            JettraAssert.assertTrue(resSlowToBeta.success() && resSlowToBeta.primaryResolved(),
                    "Cambio desde conexión lenta a conn_beta debe resolverse correctamente: " + resSlowToBeta.message());
            JettraAssert.assertEquals("conn_beta", plugin.getActiveConnection().getId());
            JettraAssert.assertEquals("rf87-b1", plugin.getPrimaryNode().getId());
            JettraAssert.assertTrue(slowToBetaMs < 1500L,
                    "Liberar conexión lenta anterior no debe bloquear la nueva (<1500ms), fue: " + slowToBetaMs + " ms");

            // 3. Cambios consecutivos rápidos (race condition): conn_slow concurrente con conmutación final a conn_alpha
            long epochBeforeRace = plugin.getConnectionSwitchEpoch();
            try (var exec = Executors.newVirtualThreadPerTaskExecutor()) {
                Future<?> slowFuture = exec.submit(() -> plugin.connectProfile("conn_slow"));
                Thread.sleep(25);
                Future<?> betaFuture = exec.submit(() -> plugin.connectProfile("conn_beta"));
                Thread.sleep(25);
                var finalRes = plugin.connectProfile("conn_alpha");
                JettraAssert.assertTrue(finalRes.success());
                slowFuture.get();
                betaFuture.get();
            }
            // Asegurar que ninguna petición huérfana sobrescribe la última conexión seleccionada (conn_alpha)
            Thread.sleep(150);
            JettraAssert.assertEquals("conn_alpha", plugin.getActiveConnection().getId(),
                    "Tras cambios consecutivos rápidos debe prevalecer siempre la última conexión seleccionada");
            JettraAssert.assertTrue(plugin.getConnectionSwitchEpoch() >= epochBeforeRace + 3,
                    "La época de conmutación debe avanzar de forma monotónica");
            JettraAssert.assertTrue(plugin.getServerNodes().stream().anyMatch(n -> "rf87-a1".equals(n.getId())),
                    "Los nodos deben corresponder a conn_alpha y no quedar contaminados por peticiones huérfanas");
        } finally {
            try { hangingSocket.close(); } catch (Exception ignored) {}
            if (webServer != null) try { App.stopApplication(webServer); } catch (Exception ignored) {}
            if (b1 != null) try { b1.stop(); } catch (Exception ignored) {}
            if (a2 != null) try { a2.stop(); } catch (Exception ignored) {}
            if (a1 != null) try { a1.stop(); } catch (Exception ignored) {}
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
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", ag1, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", ag2, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", bg1, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", webPort, 2000));
    }
}
