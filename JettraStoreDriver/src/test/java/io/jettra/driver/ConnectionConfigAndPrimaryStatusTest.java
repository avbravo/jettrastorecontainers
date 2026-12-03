package io.jettra.driver;

import io.jettra.driver.config.JettraClientConfig;
import io.jettra.driver.config.JettraConnectionConfigManager;
import io.jettra.store.JettraStoreServer;
import io.jettra.store.core.JettraClusterStateBackupManager;
import io.jettra.store.core.JettraConfigValidator;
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
import java.util.List;
import java.util.Properties;

/**
 * Pruebas JettraTest para RF-32:
 * - Precedencia de carga cluster.ip.nodes -> conecction.config
 * - Persistencia atómica en conecction.config
 * - Obtención de cluster-state.config del PRIMARY siguiendo referencia desde cualquier nodo
 */
public class ConnectionConfigAndPrimaryStatusTest {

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

    private static int freePort() throws Exception {
        try (ServerSocket ss = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            return ss.getLocalPort();
        }
    }

    private static void deleteDir(Path dir) {
        if (dir == null) return;
        try (var walk = Files.walk(dir)) {
            walk.sorted((a, b) -> b.compareTo(a)).forEach(p -> {
                try { Files.deleteIfExists(p); } catch (Exception ignored) {}
            });
        } catch (Exception ignored) {}
    }

    @Test
    @DisplayName("RF-32: Precedencia cluster.ip.nodes vs conecction.config y persistencia atómica")
    public void testConnectionConfigPrecedenceAndAtomicSave() throws Exception {
        Path tmp = Files.createTempDirectory("jettra_rf32_conn_cfg_");
        Path connFile = tmp.resolve(JettraConnectionConfigManager.CONNECTION_CONFIG_FILENAME);
        String prevConnFile = System.getProperty("jettra.connection.config.file");
        String prevSeedProp = System.getProperty("cluster.ip.nodes");
        try {
            System.setProperty("jettra.connection.config.file", connFile.toAbsolutePath().toString());
            System.clearProperty("cluster.ip.nodes");

            Properties mp = new Properties();
            mp.setProperty("cluster.ip.nodes", "127.0.0.1:50001");

            // 1. Sin conecction.config -> toma cluster.ip.nodes (127.0.0.1:50001) sin crear aún el archivo
            var initial = JettraConnectionConfigManager.loadInitialConnection(mp);
            JettraAssert.assertFalse(initial.loadedFromConnectionFile(), "Sin conecction.config no debe marcar carga desde archivo");
            JettraAssert.assertEquals("127.0.0.1:50001", initial.clusterIpNodes());
            JettraAssert.assertFalse(Files.exists(connFile), "No debe crear conecction.config hasta que el usuario guarde");

            // 2. Guardar edición múltiple atómicamente -> conecction.config prevalece sobre microprofile-config.properties
            var saved = JettraConnectionConfigManager.saveConnectionAtomically("10.0.0.10:50002, 10.0.0.11:50003", "admin");
            JettraAssert.assertTrue(Files.exists(connFile), "conecction.config debe haberse persistido atómicamente");
            JettraAssert.assertTrue(saved.loadedFromConnectionFile());
            JettraAssert.assertEquals("10.0.0.10:50002,10.0.0.11:50003", saved.clusterIpNodes());

            var reloaded = JettraConnectionConfigManager.loadInitialConnection(mp);
            JettraAssert.assertTrue(reloaded.loadedFromConnectionFile(), "Debe prevalecer conecction.config sobre microprofile-config");
            JettraAssert.assertEquals("10.0.0.10:50002,10.0.0.11:50003", reloaded.clusterIpNodes());
            JettraAssert.assertEquals(2, reloaded.endpoints().size());
        } finally {
            if (prevConnFile == null) System.clearProperty("jettra.connection.config.file");
            else System.setProperty("jettra.connection.config.file", prevConnFile);
            if (prevSeedProp == null) System.clearProperty("cluster.ip.nodes");
            else System.setProperty("cluster.ip.nodes", prevSeedProp);
            deleteDir(tmp);
        }
    }

    @Test
    @DisplayName("RF-32: Conectando vía SECONDARY sigue al PRIMARY activo y lee cluster-state.config actualizado")
    public void testFollowSecondaryToPrimaryAndFetchClusterStatusConfig() throws Exception {
        Path tmp = Files.createTempDirectory("jettra_rf32_status_follow_");
        Path state1 = tmp.resolve("state1");
        Path state2 = tmp.resolve("state2");
        Path data1 = tmp.resolve("data1");
        Path data2 = tmp.resolve("data2");
        Path seedFile = tmp.resolve("cluster.config");

        int g1 = freePort(), r1 = freePort();
        int g2 = freePort(), r2 = freePort();
        int g3 = freePort(), r3 = freePort();

        String seed = "cluster.name=rf32-status-follow\n"
                + "cluster.node.1.id=node-01\ncluster.node.1.role=PRIMARY\ncluster.node.1.ip=127.0.0.1\ncluster.node.1.grpc.port=" + g1 + "\ncluster.node.1.rest.port=" + r1 + "\n"
                + "cluster.node.2.id=node-02\ncluster.node.2.role=SECONDARY\ncluster.node.2.ip=127.0.0.1\ncluster.node.2.grpc.port=" + g2 + "\ncluster.node.2.rest.port=" + r2 + "\n";
        Files.writeString(seedFile, seed, StandardCharsets.UTF_8);

        Properties seedProps = new Properties();
        try (var in = Files.newInputStream(seedFile)) { seedProps.load(in); }

        Properties p1 = new Properties();
        p1.setProperty("cluster.node.id", "node-01");
        p1.setProperty("cluster.node.role", "PRIMARY");
        p1.setProperty("jettra.node.ip", "127.0.0.1");
        p1.setProperty("jettra.network.grpc.port", String.valueOf(g1));
        p1.setProperty("jettra.network.rest.port", String.valueOf(r1));
        p1.setProperty("jettra.storage.path", data1.toAbsolutePath().toString());
        p1.setProperty("jettra.cluster_state_config_dir", state1.toAbsolutePath().toString());
        p1.setProperty("jettra.storage.mode", "JVM_RAM");
        p1.setProperty("cluster.multinode.active", "on");

        Properties p2 = new Properties();
        p2.setProperty("cluster.node.id", "node-02");
        p2.setProperty("cluster.node.role", "SECONDARY");
        p2.setProperty("jettra.node.ip", "127.0.0.1");
        p2.setProperty("jettra.network.grpc.port", String.valueOf(g2));
        p2.setProperty("jettra.network.rest.port", String.valueOf(r2));
        p2.setProperty("jettra.storage.path", data2.toAbsolutePath().toString());
        p2.setProperty("jettra.cluster_state_config_dir", state2.toAbsolutePath().toString());
        p2.setProperty("jettra.storage.mode", "JVM_RAM");
        p2.setProperty("cluster.multinode.active", "on");

        JettraStoreServer n1 = null;
        JettraStoreServer n2 = null;
        String prevStateDir = System.getProperty("jettra.cluster_state_config_dir");
        try {
            System.setProperty("jettra.cluster_state_config_dir", tmp.resolve("driver-state").toAbsolutePath().toString());
            n1 = new JettraStoreServer(new JettraStoreConfig(p1, seedProps, new Properties()));
            n1.setClusterStateFilePath(state1.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME));
            n1.setClusterConfigFilePath(seedFile);
            n1.start();

            n2 = new JettraStoreServer(new JettraStoreConfig(p2, seedProps, new Properties()));
            n2.setClusterStateFilePath(state2.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME));
            n2.setClusterConfigFilePath(seedFile);
            n2.start();

            // Verificar que solo existe cluster-state.config (y NO cluster-status.config) en el PRIMARY y está expuesto vía REST
            Path stateFile1 = state1.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME);
            JettraAssert.assertTrue(Files.exists(stateFile1), "PRIMARY debe mantener cluster-state.config");
            JettraAssert.assertFalse(Files.exists(state1.resolve("cluster-status.config")),
                    "No debe generarse archivo cluster-status.config");

            var http = HttpClient.newHttpClient();
            var httpResp = http.send(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + r1 + "/api/v1/cluster/state.config")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            JettraAssert.assertEquals(200, httpResp.statusCode());
            JettraAssert.assertTrue(httpResp.body().contains("node-01") && httpResp.body().contains("node-02"));

            // Conectando al SECONDARY (g2) -> debe resolver PRIMARY (node-01 @ 127.0.0.1:g1)
            var snapFromSecondary = JettraClient.fetchPrimaryClusterStatus(List.of("127.0.0.1:" + g2), 600, 1200);
            JettraAssert.assertNotNull(snapFromSecondary, "Debe obtener cluster-state.config siguiendo al PRIMARY desde SECONDARY");
            JettraAssert.assertTrue(snapFromSecondary.resolvedFromPrimary(), "Debe confirmar lectura autoritativa desde PRIMARY");
            JettraAssert.assertEquals("node-01", snapFromSecondary.primaryNodeId());
            JettraAssert.assertEquals(g1, snapFromSecondary.primaryGrpcPort());
            JettraAssert.assertEquals(2, snapFromSecondary.nodes().size());

            // Mutar clúster (añadir node-03 en Driver) y volver a leer cluster-state.config desde SECONDARY -> refleja node-03
            JettraClientConfig cfg = JettraClientConfig.builder()
                    .addClusterNode("127.0.0.1", g1)
                    .credentials("admin", "admin-jettra")
                    .role("admin")
                    .build();
            try (JettraClient client = JettraClient.connect(cfg)) {
                JettraAssert.assertTrue(client.addClusterNode("node-03", "127.0.0.1", g3, r3, "SECONDARY"));
            }

            var updatedSnap = JettraClient.fetchPrimaryClusterStatus(List.of("127.0.0.1:" + g2), 600, 1200);
            JettraAssert.assertNotNull(updatedSnap);
            JettraAssert.assertEquals(3, updatedSnap.nodes().size(), "cluster-state.config actualizado desde PRIMARY debe incluir node-03");
            JettraAssert.assertFalse(Files.exists(state1.resolve("cluster-status.config")),
                    "No debe generarse archivo cluster-status.config tras mutaciones");
        } finally {
            if (prevStateDir == null) System.clearProperty("jettra.cluster_state_config_dir");
            else System.setProperty("jettra.cluster_state_config_dir", prevStateDir);
            if (n2 != null) try { n2.stop(); } catch (Exception ignored) {}
            if (n1 != null) try { n1.stop(); } catch (Exception ignored) {}
            deleteDir(tmp);
        }
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g1, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", r1, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g2, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", r2, 2000));
    }

    @Test
    @DisplayName("RF-76: Driver crea /connection/<nombre>/cluster-state.config, hace fallback PRIMARY->SECONDARY, reemplaza estado y bloquea showNodes/apps sin nodos")
    public void testPerConnectionFolderPrimarySecondaryFallbackAndBlockingRF76() throws Exception {
        Path tmp = Files.createTempDirectory("jettra_rf76_driver_conn_");
        Path connRoot = tmp.resolve("connection");
        Path stateLive = tmp.resolve("state-live");
        Path seedLive = tmp.resolve("live-cluster.config");

        int gDead1 = freePort();
        int gDead2 = freePort();
        int g2 = freePort(), r2 = freePort();
        int g3 = freePort(), r3 = freePort();
        int gOff1 = freePort(), gOff2 = freePort();

        String liveSeed = "cluster.name=rf76-driver-live\n"
                + "cluster.node.1.id=node-02\ncluster.node.1.role=PRIMARY\ncluster.node.1.ip=127.0.0.1\ncluster.node.1.grpc.port=" + g2 + "\ncluster.node.1.rest.port=" + r2 + "\n"
                + "cluster.node.2.id=node-03\ncluster.node.2.role=SECONDARY\ncluster.node.2.ip=127.0.0.1\ncluster.node.2.grpc.port=" + g3 + "\ncluster.node.2.rest.port=" + r3 + "\n";
        Files.writeString(seedLive, liveSeed, StandardCharsets.UTF_8);

        Properties liveProps = new Properties();
        try (var in = Files.newInputStream(seedLive)) { liveProps.load(in); }

        Properties p2 = new Properties();
        p2.setProperty("cluster.node.id", "node-02");
        p2.setProperty("cluster.node.role", "PRIMARY");
        p2.setProperty("jettra.node.ip", "127.0.0.1");
        p2.setProperty("jettra.network.grpc.port", String.valueOf(g2));
        p2.setProperty("jettra.network.rest.port", String.valueOf(r2));
        p2.setProperty("jettra.storage.path", tmp.resolve("d2").toAbsolutePath().toString());
        p2.setProperty("jettra.cluster_state_config_dir", stateLive.resolve("n2").toAbsolutePath().toString());
        p2.setProperty("jettra.storage.mode", "JVM_RAM");
        p2.setProperty("cluster.multinode.active", "on");

        Properties p3 = new Properties();
        p3.setProperty("cluster.node.id", "node-03");
        p3.setProperty("cluster.node.role", "SECONDARY");
        p3.setProperty("jettra.node.ip", "127.0.0.1");
        p3.setProperty("jettra.network.grpc.port", String.valueOf(g3));
        p3.setProperty("jettra.network.rest.port", String.valueOf(r3));
        p3.setProperty("jettra.storage.path", tmp.resolve("d3").toAbsolutePath().toString());
        p3.setProperty("jettra.cluster_state_config_dir", stateLive.resolve("n3").toAbsolutePath().toString());
        p3.setProperty("jettra.storage.mode", "JVM_RAM");
        p3.setProperty("cluster.multinode.active", "on");

        JettraStoreServer n2 = null;
        JettraStoreServer n3 = null;
        String prevConnDir = System.getProperty("jettra.driver.connections.dir");
        try {
            System.setProperty("jettra.driver.connections.dir", connRoot.toAbsolutePath().toString());

            n2 = new JettraStoreServer(new JettraStoreConfig(p2, liveProps, new Properties()));
            n2.setClusterStateFilePath(stateLive.resolve("n2").resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME));
            n2.setClusterConfigFilePath(seedLive);
            n2.start();

            n3 = new JettraStoreServer(new JettraStoreConfig(p3, liveProps, new Properties()));
            n3.setClusterStateFilePath(stateLive.resolve("n3").resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME));
            n3.setClusterConfigFilePath(seedLive);
            n3.start();

            // 1. Crear carpeta connection/conn-live/cluster-state.config con PRIMARY caído (gDead1),
            //    primer SECONDARY caído (gDead2) y segundo SECONDARY vivo (g3)
            Path connLiveFile = JettraConnectionConfigManager.ensureConnectionClusterStateFile(
                    "conn-live",
                    List.of("127.0.0.1:" + gDead1, "127.0.0.1:" + gDead2, "127.0.0.1:" + g3),
                    connRoot,
                    true);
            JettraAssert.assertTrue(Files.exists(connLiveFile), "Debe crearse connection/conn-live/cluster-state.config");

            java.util.List<String> notifications = new java.util.concurrent.CopyOnWriteArrayList<>();
            JettraClientConfig cfgLive = JettraClientConfig.builder()
                    .connectionName("conn-live")
                    .connectionsDirectory(connRoot)
                    .credentials("admin", "admin-jettra")
                    .build();

            try (JettraClient clientLive = JettraClient.connect(cfgLive)) {
                clientLive.addConnectionNotificationListener(notifications::add);
                JettraAssert.assertFalse(clientLive.isClusterConnectionUnavailable(),
                        "conn-live debe conectarse haciendo fallback PRIMARY -> SECONDARY hasta g3 -> PRIMARY g2");

                String replacedContent = Files.readString(connLiveFile, StandardCharsets.UTF_8);
                JettraAssert.assertTrue(replacedContent.contains("node-02") && replacedContent.contains("node-03")
                        && replacedContent.contains(String.valueOf(g2)),
                        "Debe reemplazar connection/conn-live/cluster-state.config con el del PRIMARY vivo:\n" + replacedContent);
                JettraAssert.assertFalse(replacedContent.contains(String.valueOf(gDead1)),
                        "Las semillas caídas deben ser reemplazadas por el estado vigente del PRIMARY");

                String nodesOut = clientLive.showNodes();
                JettraAssert.assertTrue(nodesOut.contains("node-02") && nodesOut.contains("node-03")
                        && nodesOut.contains("RUNNING"),
                        "Con nodos activos showNodes debe listar topología:\n" + nodesOut);

                clientLive.getDatabase("rf76_driver_db");
                JettraAssert.assertTrue(clientLive.listDatabases().contains("rf76_driver_db"));
            }

            // 2. Conexión sin ningún nodo disponible: notifica, showNodes no muestra nodos y bloquea operaciones
            JettraConnectionConfigManager.ensureConnectionClusterStateFile(
                    "conn-offline",
                    List.of("127.0.0.1:" + gOff1, "127.0.0.1:" + gOff2),
                    connRoot,
                    true);

            JettraClientConfig cfgOffline = JettraClientConfig.builder()
                    .connectionName("conn-offline")
                    .connectionsDirectory(connRoot)
                    .credentials("admin", "admin-jettra")
                    .build();

            try (JettraClient clientOffline = JettraClient.connect(cfgOffline)) {
                JettraAssert.assertTrue(clientOffline.isClusterConnectionUnavailable(),
                        "conn-offline debe quedar sin conexión al clúster");
                JettraAssert.assertNotNull(clientOffline.getLastConnectionNotification());
                JettraAssert.assertTrue(clientOffline.getLastConnectionNotification().contains("No hay conexión al clúster 'conn-offline'"));

                String offlineShowNodes = clientOffline.showNodes();
                JettraAssert.assertFalse(offlineShowNodes.contains("node-01") || offlineShowNodes.contains("CLUSTER NODES"),
                        "showNodes NO debe mostrar nodos si no hay ninguno disponible:\n" + offlineShowNodes);
                JettraAssert.assertTrue(offlineShowNodes.contains("No hay conexión al clúster 'conn-offline'"),
                        "Debe notificar falta de conexión en showNodes:\n" + offlineShowNodes);

                String cmdShowNodes = clientOffline.executeCommand("SHOW NODES");
                JettraAssert.assertFalse(cmdShowNodes.contains("CLUSTER NODES") || cmdShowNodes.contains("node-01"),
                        "executeCommand(SHOW NODES) NO debe mostrar nodos:\n" + cmdShowNodes);

                String cmdOtherApp = clientOffline.executeCommand("STORAGE_MODE");
                JettraAssert.assertTrue(cmdOtherApp.contains("No hay conexión") || cmdOtherApp.contains("ningún nodo disponible"),
                        "Otras operaciones de cliente deben bloquearse:\n" + cmdOtherApp);

                boolean dbBlocked = false;
                try {
                    clientOffline.listDatabases();
                } catch (IllegalStateException ex) {
                    dbBlocked = ex.getMessage().contains("No hay conexión") || ex.getMessage().contains("ningún nodo disponible");
                }
                JettraAssert.assertTrue(dbBlocked, "listDatabases debe bloquearse cuando no hay nodos en el clúster");

                boolean createDbBlocked = false;
                try {
                    clientOffline.getDatabase("rf76_blocked_db");
                } catch (IllegalStateException ex) {
                    createDbBlocked = true;
                }
                JettraAssert.assertTrue(createDbBlocked, "getDatabase debe bloquearse cuando no hay nodos en el clúster");
            }
        } finally {
            if (prevConnDir == null) System.clearProperty("jettra.driver.connections.dir");
            else System.setProperty("jettra.driver.connections.dir", prevConnDir);
            if (n3 != null) try { n3.stop(); } catch (Exception ignored) {}
            if (n2 != null) try { n2.stop(); } catch (Exception ignored) {}
            deleteDir(tmp);
        }
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g2, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", r2, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g3, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", r3, 2000));
    }
}
