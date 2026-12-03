package io.jettra.store.explorer;

import io.jettra.driver.config.JettraConnectionConfigManager;
import io.jettra.server.core.JettraServer;
import io.jettra.server.core.storage.StorageMode;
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
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;

/**
 * Pruebas JettraTest para RF-32 en JettraStoreExplorer:
 * - Lectura inicial desde cluster.ip.nodes (127.0.0.1:50001) y precedencia de conecction.config
 * - Edición, guardado atómico en conecction.config y resolución del PRIMARY desde cualquier nodo
 * - Propagación en tiempo real del estado de cluster-state.config a serverNodes
 */
public class ConnectionConfigExplorerTest {

    private static JettraClusterStateBackupManager.BackupHandle suiteStateBackup;
    private static Path suiteTempDir;
    private static String suitePrevConnDir;
    private static String suitePrevConnJson;
    private static String suitePrevNodesJson;
    private static String suitePrevConnFile;
    private static String suitePrevStateDir;

    @BeforeAll
    public static void backupConfiguredState() throws Exception {
        suiteStateBackup = JettraClusterStateBackupManager.protectConfigured();
        suitePrevConnDir = System.getProperty("jettra.explorer.connections.dir");
        suitePrevConnJson = System.getProperty("jettra.explorer.connections.file");
        suitePrevNodesJson = System.getProperty("jettra.explorer.cluster.nodes.file");
        suitePrevConnFile = System.getProperty("jettra.connection.config.file");
        suitePrevStateDir = System.getProperty("jettra.cluster_state_config_dir");
        suiteTempDir = Files.createTempDirectory("jettra_conn_suite_");
        System.setProperty("jettra.explorer.connections.dir", suiteTempDir.resolve("conecction").toAbsolutePath().toString());
        System.setProperty("jettra.explorer.connections.file", suiteTempDir.resolve("connections.json").toAbsolutePath().toString());
        System.setProperty("jettra.explorer.cluster.nodes.file", suiteTempDir.resolve("cluster_nodes.json").toAbsolutePath().toString());
        System.setProperty("jettra.connection.config.file", suiteTempDir.resolve(JettraConnectionConfigManager.CONNECTION_CONFIG_FILENAME).toAbsolutePath().toString());
        System.setProperty("jettra.cluster_state_config_dir", suiteTempDir.resolve("suite-state").toAbsolutePath().toString());
        JettraStorePlugin.getInstance().reloadRuntimeConfiguration();
    }

    @AfterAll
    public static void restoreConfiguredState() {
        try {
            App.stopAllApplications();
            JettraStoreServer.stopAllActiveServers();
            JettraAssert.assertEquals(0, App.getActiveApplicationCount());
            JettraAssert.assertEquals(0, JettraStoreServer.getActiveServerCount());
            JettraAssert.assertEquals(0, io.jettra.store.cluster.JettraClusterTransportServer.getActiveTransportCount());
        } finally {
            if (suitePrevConnDir == null) System.clearProperty("jettra.explorer.connections.dir");
            else System.setProperty("jettra.explorer.connections.dir", suitePrevConnDir);
            if (suitePrevConnJson == null) System.clearProperty("jettra.explorer.connections.file");
            else System.setProperty("jettra.explorer.connections.file", suitePrevConnJson);
            if (suitePrevNodesJson == null) System.clearProperty("jettra.explorer.cluster.nodes.file");
            else System.setProperty("jettra.explorer.cluster.nodes.file", suitePrevNodesJson);
            if (suitePrevConnFile == null) System.clearProperty("jettra.connection.config.file");
            else System.setProperty("jettra.connection.config.file", suitePrevConnFile);
            if (suitePrevStateDir == null) System.clearProperty("jettra.cluster_state_config_dir");
            else System.setProperty("jettra.cluster_state_config_dir", suitePrevStateDir);
            if (suiteStateBackup != null) {
                suiteStateBackup.close();
                suiteStateBackup = null;
            }
            try {
                JettraStorePlugin.getInstance().reloadRuntimeConfiguration();
            } catch (Exception ignored) {
            }
            if (suiteTempDir != null) {
                JettraExplorerTestCleanup.deleteRecursively(suiteTempDir);
                suiteTempDir = null;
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
        p.setProperty("jettra.storage.mode", "JVM_RAM");
        p.setProperty("cluster.multinode.active", "on");
        p.setProperty("jettrapolice.active", "false");
        return p;
    }

    @Test
    @DisplayName("RF-32: Explorer guarda conecction.config, sigue SECONDARY->PRIMARY y sincroniza cluster-state.config")
    public void testExplorerConnectionEditSaveAndRealtimeClusterStatusSync() throws Exception {
        Path tmp = Files.createTempDirectory("jettra_rf32_exp_conn_");
        Path connFile = tmp.resolve(JettraConnectionConfigManager.CONNECTION_CONFIG_FILENAME);
        Path state1 = tmp.resolve("state1");
        Path state2 = tmp.resolve("state2");
        Path seedFile = tmp.resolve("cluster.config");

        String prevConnFile = System.getProperty("jettra.connection.config.file");
        String prevStateDir = System.getProperty("jettra.cluster_state_config_dir");

        int g1 = freePort(), r1 = freePort();
        int g2 = freePort(), r2 = freePort();

        String seed = "cluster.name=rf32-exp-conn\n"
                + "cluster.node.1.id=node-01\ncluster.node.1.role=PRIMARY\ncluster.node.1.ip=127.0.0.1\ncluster.node.1.grpc.port=" + g1 + "\ncluster.node.1.rest.port=" + r1 + "\n"
                + "cluster.node.2.id=node-02\ncluster.node.2.role=SECONDARY\ncluster.node.2.ip=127.0.0.1\ncluster.node.2.grpc.port=" + g2 + "\ncluster.node.2.rest.port=" + r2 + "\n";
        Files.writeString(seedFile, seed, StandardCharsets.UTF_8);

        JettraStorePlugin plugin = JettraStorePlugin.getInstance();
        var originalNodes = new java.util.ArrayList<>(plugin.getServerNodes());
        var originalConnState = plugin.getClusterConnectionState();
        JettraStoreServer n1 = null;
        JettraStoreServer n2 = null;
        try {
            System.setProperty("jettra.connection.config.file", connFile.toAbsolutePath().toString());
            System.setProperty("jettra.cluster_state_config_dir", tmp.resolve("exp-state").toAbsolutePath().toString());

            // 1. Verificar carga inicial desde cluster.ip.nodes (127.0.0.1:50001) cuando no existe conecction.config
            plugin.initClusterConnectionConfig();
            JettraAssert.assertEquals("127.0.0.1:50001", plugin.getClusterConnectionState().clusterIpNodes());
            JettraAssert.assertFalse(plugin.getClusterConnectionState().loadedFromConnectionFile());

            // 2. Arrancar clúster con PRIMARY (g1) y SECONDARY (g2)
            Properties seedProps = new Properties();
            try (var in = Files.newInputStream(seedFile)) { seedProps.load(in); }

            n1 = new JettraStoreServer(new JettraStoreConfig(nodeProps("node-01", "PRIMARY", g1, r1, tmp.resolve("d1"), state1), seedProps, new Properties()));
            n1.setClusterStateFilePath(state1.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME));
            n1.setClusterConfigFilePath(seedFile);
            n1.start();

            n2 = new JettraStoreServer(new JettraStoreConfig(nodeProps("node-02", "SECONDARY", g2, r2, tmp.resolve("d2"), state2), seedProps, new Properties()));
            n2.setClusterStateFilePath(state2.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME));
            n2.setClusterConfigFilePath(seedFile);
            n2.start();

            // 3. Conectar apuntando únicamente al SECONDARY (127.0.0.1:g2) y persistir en conecction.config
            var res = plugin.applyAndSaveClusterConnection("127.0.0.1:" + g2, "admin", true);
            JettraAssert.assertTrue(res.success(), "applyAndSaveClusterConnection debe tener éxito: " + res.message());
            JettraAssert.assertTrue(res.persisted(), "Debe persistir en conecction.config");
            JettraAssert.assertTrue(res.primaryResolved(), "Debe resolver PRIMARY desde SECONDARY");
            JettraAssert.assertEquals("node-01", res.primaryNodeId());
            JettraAssert.assertTrue(Files.exists(connFile), "conecction.config debe existir en el directorio configurado");
            JettraAssert.assertTrue(Files.readString(connFile, StandardCharsets.UTF_8).contains("127.0.0.1:" + g2));

            // Ambos nodos del clúster deben reflejarse en tiempo real en serverNodes y solo existir cluster-state.config
            JettraAssert.assertNotNull(plugin.getNodeById("node-01"), "node-01 PRIMARY debe haberse sincronizado");
            JettraAssert.assertNotNull(plugin.getNodeById("node-02"), "node-02 SECONDARY debe haberse sincronizado");
            JettraAssert.assertTrue(plugin.getNodeById("node-01").isActive(), "node-01 debe estar ONLINE");
            JettraAssert.assertTrue(Files.exists(state1.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME)),
                    "Debe generarse cluster-state.config en PRIMARY");
            JettraAssert.assertFalse(Files.exists(state1.resolve("cluster-status.config")),
                    "No debe generarse cluster-status.config en PRIMARY");
            JettraAssert.assertFalse(Files.exists(tmp.resolve("exp-state").resolve("cluster-status.config")),
                    "No debe generarse cluster-status.config en Explorer");

            // 4. Al recargar configuración desde disco, conecction.config prevalece
            plugin.initClusterConnectionConfig();
            JettraAssert.assertTrue(plugin.getClusterConnectionState().loadedFromConnectionFile());
            JettraAssert.assertEquals("127.0.0.1:" + g2, plugin.getClusterConnectionState().clusterIpNodes());

            // 5. Simular caída de node-02 y verificar actualización de estado tras refresco
            n2.stop();
            plugin.refreshAllNodeStatuses(true);
            JettraAssert.assertFalse(plugin.getNodeById("node-02").isOnline(), "node-02 detenido debe pasar a OFFLINE");
            JettraAssert.assertTrue(plugin.getNodeById("node-01").isActive(), "node-01 debe permanecer ONLINE");
        } finally {
            plugin.restoreServerNodes(originalNodes);
            if (n2 != null) try { n2.stop(); } catch (Exception ignored) {}
            if (n1 != null) try { n1.stop(); } catch (Exception ignored) {}
            if (prevConnFile == null) System.clearProperty("jettra.connection.config.file");
            else System.setProperty("jettra.connection.config.file", prevConnFile);
            if (prevStateDir == null) System.clearProperty("jettra.cluster_state_config_dir");
            else System.setProperty("jettra.cluster_state_config_dir", prevStateDir);
            plugin.initClusterConnectionConfig();
            if (originalConnState != null) {
                plugin.applyAndSaveClusterConnection(originalConnState.clusterIpNodes(), originalConnState.username(), false);
            }
            JettraExplorerTestCleanup.deleteRecursively(tmp);
        }
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g1, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", r1, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g2, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", r2, 2000));
    }

    @Test
    @DisplayName("RF-71: Login muestra conexiones, selecciona una y descarga cluster-state.config del PRIMARY en cada login")
    public void testLoginShowsConnectionsAndDownloadsClusterStateOnEveryLogin() throws Exception {
        Path tmp = Files.createTempDirectory("jettra_rf71_login_");
        Path connDir = tmp.resolve("conecction");
        Path connJson = tmp.resolve("connections.json");
        Path nodesJson = tmp.resolve("cluster_nodes.json");
        Path connCfg = tmp.resolve(JettraConnectionConfigManager.CONNECTION_CONFIG_FILENAME);
        Path expState = tmp.resolve("exp-state");

        String prevConnDir = System.getProperty("jettra.explorer.connections.dir");
        String prevConnJson = System.getProperty("jettra.explorer.connections.file");
        String prevNodesJson = System.getProperty("jettra.explorer.cluster.nodes.file");
        String prevConnFile = System.getProperty("jettra.connection.config.file");
        String prevStateDir = System.getProperty("jettra.cluster_state_config_dir");

        int ag1 = freePort(), ar1 = freePort();
        int ag2 = freePort(), ar2 = freePort();
        int bg1 = freePort(), br1 = freePort();
        int bg2 = freePort(), br2 = freePort();
        int webPort = freePort();

        Path seedA = tmp.resolve("clusterA.config");
        Files.writeString(seedA, "cluster.name=cluster-alpha\n"
                + "cluster.node.1.id=node-a1\ncluster.node.1.role=PRIMARY\ncluster.node.1.ip=127.0.0.1\ncluster.node.1.grpc.port=" + ag1 + "\ncluster.node.1.rest.port=" + ar1 + "\n"
                + "cluster.node.2.id=node-a2\ncluster.node.2.role=SECONDARY\ncluster.node.2.ip=127.0.0.1\ncluster.node.2.grpc.port=" + ag2 + "\ncluster.node.2.rest.port=" + ar2 + "\n",
                StandardCharsets.UTF_8);

        Path seedB = tmp.resolve("clusterB.config");
        Files.writeString(seedB, "cluster.name=cluster-beta\n"
                + "cluster.node.1.id=node-b1\ncluster.node.1.role=PRIMARY\ncluster.node.1.ip=127.0.0.1\ncluster.node.1.grpc.port=" + bg1 + "\ncluster.node.1.rest.port=" + br1 + "\n"
                + "cluster.node.2.id=node-b2\ncluster.node.2.role=SECONDARY\ncluster.node.2.ip=127.0.0.1\ncluster.node.2.grpc.port=" + bg2 + "\ncluster.node.2.rest.port=" + br2 + "\n",
                StandardCharsets.UTF_8);

        JettraStoreServer a1 = null, a2 = null, b1 = null;
        JettraServer webServer = null;
        JettraStorePlugin plugin = JettraStorePlugin.getInstance();
        var originalNodes = new java.util.ArrayList<>(plugin.getServerNodes());
        var originalConnState = plugin.getClusterConnectionState();
        try {
            System.setProperty("jettra.explorer.connections.dir", connDir.toAbsolutePath().toString());
            System.setProperty("jettra.explorer.connections.file", connJson.toAbsolutePath().toString());
            System.setProperty("jettra.explorer.cluster.nodes.file", nodesJson.toAbsolutePath().toString());
            System.setProperty("jettra.connection.config.file", connCfg.toAbsolutePath().toString());
            System.setProperty("jettra.cluster_state_config_dir", expState.toAbsolutePath().toString());

            Properties propsA = new Properties();
            try (var in = Files.newInputStream(seedA)) { propsA.load(in); }
            a1 = new JettraStoreServer(new JettraStoreConfig(nodeProps("node-a1", "PRIMARY", ag1, ar1, tmp.resolve("da1"), tmp.resolve("sa1")), propsA, new Properties()));
            a1.setClusterStateFilePath(tmp.resolve("sa1").resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME));
            a1.setClusterConfigFilePath(seedA);
            a1.start();

            a2 = new JettraStoreServer(new JettraStoreConfig(nodeProps("node-a2", "SECONDARY", ag2, ar2, tmp.resolve("da2"), tmp.resolve("sa2")), propsA, new Properties()));
            a2.setClusterStateFilePath(tmp.resolve("sa2").resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME));
            a2.setClusterConfigFilePath(seedA);
            a2.start();

            Properties propsB = new Properties();
            try (var in = Files.newInputStream(seedB)) { propsB.load(in); }
            b1 = new JettraStoreServer(new JettraStoreConfig(nodeProps("node-b1", "PRIMARY", bg1, br1, tmp.resolve("db1"), tmp.resolve("sb1")), propsB, new Properties()));
            Path sb1State = tmp.resolve("sb1").resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME);
            b1.setClusterStateFilePath(sb1State);
            b1.setClusterConfigFilePath(seedB);
            b1.start();
            // Marcar node-b2 como STOPPED en cluster-state.config de Cluster B PRIMARY
            JettraConfigValidator.updateNodeStatusInStateFile(sb1State, "node-b2", "STOPPED", "test-setup");

            plugin.reloadRuntimeConfiguration();
            plugin.loadConnections();
            for (var existing : new java.util.ArrayList<>(plugin.getConnectionProfiles())) {
                if (!"conn_local".equalsIgnoreCase(existing.getId())) {
                    plugin.deleteProfile(existing.getId());
                }
            }
            plugin.saveOrUpdateProfile(new ConnectionProfile("conn_alpha", "Cluster Alpha", "tcp://127.0.0.1:" + ag1, "admin", "admin123", true), "conn_local");
            plugin.saveOrUpdateProfile(new ConnectionProfile("conn_beta", "Cluster Beta", "tcp://127.0.0.1:" + bg1, "admin", "admin123", false));

            webServer = App.startApplication(webPort, StorageMode.OFF_HEAP);
            HttpClient client = HttpClient.newBuilder().followRedirects(HttpClient.Redirect.NEVER).build();

            // 1. GET /login debe mostrar las conexiones disponibles
            HttpResponse<String> loginPage = client.send(
                    HttpRequest.newBuilder().uri(URI.create("http://127.0.0.1:" + webPort + "/login")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            JettraAssert.assertEquals(200, loginPage.statusCode(), "GET /login debe responder 200");
            JettraAssert.assertTrue(loginPage.body().contains("name=\"connectionId\""), "Debe mostrar selector connectionId en /login");
            JettraAssert.assertTrue(loginPage.body().contains("Cluster Alpha") && loginPage.body().contains("Cluster Beta"),
                    "Debe listar todas las conexiones configuradas en /login");

            // 2. Login seleccionando Cluster Alpha -> descarga cluster-state.config de node-a1
            HttpResponse<String> loginAlpha = client.send(
                    HttpRequest.newBuilder()
                            .uri(URI.create("http://127.0.0.1:" + webPort + "/login"))
                            .header("Content-Type", "application/x-www-form-urlencoded")
                            .POST(HttpRequest.BodyPublishers.ofString("username=admin&password=admin123&connectionId=conn_alpha"))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            JettraAssert.assertEquals(302, loginAlpha.statusCode(), "Login Alpha debe redirigir");
            String cookieA = loginAlpha.headers().firstValue("Set-Cookie").orElse("").split(";")[0];

            HttpResponse<String> statusA = client.send(
                    HttpRequest.newBuilder().uri(URI.create("http://127.0.0.1:" + webPort + "/api/cluster/status"))
                            .header("Cookie", cookieA).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            JettraAssert.assertEquals(200, statusA.statusCode());
            JettraAssert.assertTrue(statusA.body().contains("\"activeConnectionId\":\"conn_alpha\""), "Debe activar conn_alpha");
            JettraAssert.assertTrue(statusA.body().contains("\"id\":\"node-a1\"") && statusA.body().contains("\"id\":\"node-a2\""),
                    "Debe obtener nodos de Cluster Alpha desde su PRIMARY");

            // 3. Cerrar sesión y logear nuevamente seleccionando Cluster Beta -> descarga nuevamente cluster-state.config del PRIMARY de Beta
            client.send(HttpRequest.newBuilder().uri(URI.create("http://127.0.0.1:" + webPort + "/login?logout=true"))
                    .header("Cookie", cookieA).GET().build(), HttpResponse.BodyHandlers.ofString());

            HttpResponse<String> loginBeta = client.send(
                    HttpRequest.newBuilder()
                            .uri(URI.create("http://127.0.0.1:" + webPort + "/login"))
                            .header("Content-Type", "application/x-www-form-urlencoded")
                            .POST(HttpRequest.BodyPublishers.ofString("username=admin&password=admin123&connectionId=conn_beta"))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            JettraAssert.assertEquals(302, loginBeta.statusCode(), "Login Beta debe redirigir");
            String cookieB = loginBeta.headers().firstValue("Set-Cookie").orElse("").split(";")[0];

            HttpResponse<String> statusB = client.send(
                    HttpRequest.newBuilder().uri(URI.create("http://127.0.0.1:" + webPort + "/api/cluster/status"))
                            .header("Cookie", cookieB).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            JettraAssert.assertEquals(200, statusB.statusCode());
            JettraAssert.assertTrue(statusB.body().contains("\"activeConnectionId\":\"conn_beta\""), "Debe cambiar a conn_beta");
            JettraAssert.assertTrue(statusB.body().contains("\"id\":\"node-b1\"") && statusB.body().contains("\"id\":\"node-b2\""),
                    "Debe descargar cluster-state.config de Cluster Beta en el nuevo login");
            JettraAssert.assertFalse(plugin.getNodeById("node-b2").isActive(),
                    "node-b2 marcado STOPPED en cluster-state.config de Cluster Beta debe figurar INACTIVE/OFFLINE");
        } finally {
            if (webServer != null) App.stopApplication(webServer);
            plugin.restoreServerNodes(originalNodes);
            if (b1 != null) try { b1.stop(); } catch (Exception ignored) {}
            if (a2 != null) try { a2.stop(); } catch (Exception ignored) {}
            if (a1 != null) try { a1.stop(); } catch (Exception ignored) {}
            if (prevConnDir == null) System.clearProperty("jettra.explorer.connections.dir");
            else System.setProperty("jettra.explorer.connections.dir", prevConnDir);
            if (prevConnJson == null) System.clearProperty("jettra.explorer.connections.file");
            else System.setProperty("jettra.explorer.connections.file", prevConnJson);
            if (prevNodesJson == null) System.clearProperty("jettra.explorer.cluster.nodes.file");
            else System.setProperty("jettra.explorer.cluster.nodes.file", prevNodesJson);
            if (prevConnFile == null) System.clearProperty("jettra.connection.config.file");
            else System.setProperty("jettra.connection.config.file", prevConnFile);
            if (prevStateDir == null) System.clearProperty("jettra.cluster_state_config_dir");
            else System.setProperty("jettra.cluster_state_config_dir", prevStateDir);
            plugin.reloadRuntimeConfiguration();
            plugin.restoreServerNodes(originalNodes);
            JettraExplorerTestCleanup.deleteRecursively(tmp);
        }
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", webPort, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", ag1, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", ag2, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", bg1, 2000));
    }

    @Test
    @DisplayName("RF-71: Editar/eliminar conexiones en /connections y actualizar cluster-state.config del PRIMARY en tiempo real al añadir/detener/remover nodos")
    public void testConnectionsEditDeleteAndRealtimePrimaryClusterStateUpdates() throws Exception {
        Path tmp = Files.createTempDirectory("jettra_rf71_crud_");
        Path connDir = tmp.resolve("conecction");
        Path connJson = tmp.resolve("connections.json");
        Path nodesJson = tmp.resolve("cluster_nodes.json");
        Path connCfg = tmp.resolve(JettraConnectionConfigManager.CONNECTION_CONFIG_FILENAME);
        Path expState = tmp.resolve("exp-state");
        Path state1 = tmp.resolve("state1");
        Path state2 = tmp.resolve("state2");
        Path seedFile = tmp.resolve("cluster.config");

        String prevConnDir = System.getProperty("jettra.explorer.connections.dir");
        String prevConnJson = System.getProperty("jettra.explorer.connections.file");
        String prevNodesJson = System.getProperty("jettra.explorer.cluster.nodes.file");
        String prevConnFile = System.getProperty("jettra.connection.config.file");
        String prevStateDir = System.getProperty("jettra.cluster_state_config_dir");

        int g1 = freePort(), r1 = freePort();
        int g2 = freePort(), r2 = freePort();
        int g3 = freePort();
        int webPort = freePort();

        Files.writeString(seedFile, "cluster.name=rf71-realtime-cluster\n"
                + "cluster.node.1.id=node-01\ncluster.node.1.role=PRIMARY\ncluster.node.1.ip=127.0.0.1\ncluster.node.1.grpc.port=" + g1 + "\ncluster.node.1.rest.port=" + r1 + "\n"
                + "cluster.node.2.id=node-02\ncluster.node.2.role=SECONDARY\ncluster.node.2.ip=127.0.0.1\ncluster.node.2.grpc.port=" + g2 + "\ncluster.node.2.rest.port=" + r2 + "\n",
                StandardCharsets.UTF_8);

        JettraStoreServer n1 = null, n2 = null;
        JettraServer webServer = null;
        JettraStorePlugin plugin = JettraStorePlugin.getInstance();
        var originalNodes = new java.util.ArrayList<>(plugin.getServerNodes());
        var originalConnState = plugin.getClusterConnectionState();
        try {
            System.setProperty("jettra.explorer.connections.dir", connDir.toAbsolutePath().toString());
            System.setProperty("jettra.explorer.connections.file", connJson.toAbsolutePath().toString());
            System.setProperty("jettra.explorer.cluster.nodes.file", nodesJson.toAbsolutePath().toString());
            System.setProperty("jettra.connection.config.file", connCfg.toAbsolutePath().toString());
            System.setProperty("jettra.cluster_state_config_dir", expState.toAbsolutePath().toString());

            Properties seedProps = new Properties();
            try (var in = Files.newInputStream(seedFile)) { seedProps.load(in); }
            n1 = new JettraStoreServer(new JettraStoreConfig(nodeProps("node-01", "PRIMARY", g1, r1, tmp.resolve("d1"), state1), seedProps, new Properties()));
            Path n1StateFile = state1.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME);
            n1.setClusterStateFilePath(n1StateFile);
            n1.setClusterConfigFilePath(seedFile);
            n1.start();

            n2 = new JettraStoreServer(new JettraStoreConfig(nodeProps("node-02", "SECONDARY", g2, r2, tmp.resolve("d2"), state2), seedProps, new Properties()));
            n2.setClusterStateFilePath(state2.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME));
            n2.setClusterConfigFilePath(seedFile);
            n2.start();

            plugin.reloadRuntimeConfiguration();
            plugin.loadConnections();
            for (var existing : new java.util.ArrayList<>(plugin.getConnectionProfiles())) {
                if (!"conn_local".equalsIgnoreCase(existing.getId())) {
                    plugin.deleteProfile(existing.getId());
                }
            }
            plugin.saveOrUpdateProfile(new ConnectionProfile("conn_primary", "Cluster Principal", "tcp://127.0.0.1:" + g1, "admin", "admin123", true), "conn_local");

            webServer = App.startApplication(webPort, StorageMode.OFF_HEAP);
            HttpClient client = HttpClient.newBuilder().followRedirects(HttpClient.Redirect.NEVER).build();

            HttpResponse<String> loginRes = client.send(
                    HttpRequest.newBuilder()
                            .uri(URI.create("http://127.0.0.1:" + webPort + "/login"))
                            .header("Content-Type", "application/x-www-form-urlencoded")
                            .POST(HttpRequest.BodyPublishers.ofString("username=admin&password=admin123&connectionId=conn_primary"))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            String cookie = loginRes.headers().firstValue("Set-Cookie").orElse("").split(";")[0];

            // 1. Añadir nueva conexión, editarla y eliminarla desde /connections
            client.send(HttpRequest.newBuilder()
                    .uri(URI.create("http://127.0.0.1:" + webPort + "/connections"))
                    .header("Cookie", cookie)
                    .header("Content-Type", "application/x-www-form-urlencoded")
                    .POST(HttpRequest.BodyPublishers.ofString(
                            "action=save&id=conn_qa&name=QA+Cluster&url=127.0.0.1:" + g2 + "&username=qauser&password=qapass"))
                    .build(), HttpResponse.BodyHandlers.ofString());

            HttpResponse<String> editPage = client.send(
                    HttpRequest.newBuilder().uri(URI.create("http://127.0.0.1:" + webPort + "/connections?edit=conn_qa"))
                            .header("Cookie", cookie).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            JettraAssert.assertEquals(200, editPage.statusCode());
            JettraAssert.assertTrue(editPage.body().contains("Editar Perfil de Conexión") && editPage.body().contains("Actualizar Conexión"),
                    "La página /connections?edit=conn_qa debe mostrar el formulario de edición");

            client.send(HttpRequest.newBuilder()
                    .uri(URI.create("http://127.0.0.1:" + webPort + "/connections"))
                    .header("Cookie", cookie)
                    .header("Content-Type", "application/x-www-form-urlencoded")
                    .POST(HttpRequest.BodyPublishers.ofString(
                            "action=save&originalId=conn_qa&id=conn_qa&name=QA+Editado&url=tcp://127.0.0.1:" + g1 + "&username=admin&password="))
                    .build(), HttpResponse.BodyHandlers.ofString());
            JettraAssert.assertEquals("QA Editado", plugin.findConnectionProfile("conn_qa").getName(),
                    "La conexión editada debe actualizarse conservando su ID");

            client.send(HttpRequest.newBuilder()
                    .uri(URI.create("http://127.0.0.1:" + webPort + "/connections"))
                    .header("Cookie", cookie)
                    .header("Content-Type", "application/x-www-form-urlencoded")
                    .POST(HttpRequest.BodyPublishers.ofString("action=delete&id=conn_qa"))
                    .build(), HttpResponse.BodyHandlers.ofString());
            JettraAssert.assertNull(plugin.findConnectionProfile("conn_qa"),
                    "La conexión eliminada debe desaparecer de /connections");

            // 2. Añadir nodo -> debe actualizar cluster-state.config en el nodo PRIMARY inmediatamente
            client.send(HttpRequest.newBuilder()
                    .uri(URI.create("http://127.0.0.1:" + webPort + "/cluster"))
                    .header("Cookie", cookie)
                    .header("Content-Type", "application/x-www-form-urlencoded")
                    .POST(HttpRequest.BodyPublishers.ofString(
                            "action=add_node&nodeId=node-03&nodeName=node-03&nodeRole=FOLLOWER&nodeHost=127.0.0.1&nodePort=" + g3 + "&nodeRam=2048"))
                    .build(), HttpResponse.BodyHandlers.ofString());
            String primaryStateAfterAdd = Files.readString(n1StateFile, StandardCharsets.UTF_8);
            JettraAssert.assertTrue(primaryStateAfterAdd.contains("node-03"),
                    "Al añadir node-03 desde Explorer, cluster-state.config del PRIMARY debe actualizarse inmediatamente");

            // 3. Detener node-02 -> debe actualizar status=STOPPED en cluster-state.config del PRIMARY inmediatamente
            client.send(HttpRequest.newBuilder()
                    .uri(URI.create("http://127.0.0.1:" + webPort + "/api/cluster/nodes/shutdown"))
                    .header("Cookie", cookie)
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString("{\"nodeId\":\"node-02\"}"))
                    .build(), HttpResponse.BodyHandlers.ofString());
            Properties primaryPropsAfterStop = JettraConfigValidator.loadProperties(n1StateFile);
            var statusesAfterStop = JettraConfigValidator.parseClusterNodeStatuses(primaryPropsAfterStop);
            JettraAssert.assertEquals("STOPPED", statusesAfterStop.get("node-02"),
                    "Al detener node-02 desde Explorer, cluster-state.config del PRIMARY debe marcarlo STOPPED inmediatamente");

            // 4. Detener y remover node-03 -> debe eliminarse inmediatamente de cluster-state.config en el PRIMARY
            plugin.shutdownNode("node-03");
            client.send(HttpRequest.newBuilder()
                    .uri(URI.create("http://127.0.0.1:" + webPort + "/cluster?action=remove_node&nodeId=node-03"))
                    .header("Cookie", cookie)
                    .GET().build(), HttpResponse.BodyHandlers.ofString());
            String primaryStateAfterRemove = Files.readString(n1StateFile, StandardCharsets.UTF_8);
            JettraAssert.assertFalse(primaryStateAfterRemove.contains("node-03"),
                    "Al remover node-03 desde Explorer, debe eliminarse inmediatamente de cluster-state.config en el PRIMARY");
        } finally {
            if (webServer != null) App.stopApplication(webServer);
            plugin.restoreServerNodes(originalNodes);
            if (n2 != null) try { n2.stop(); } catch (Exception ignored) {}
            if (n1 != null) try { n1.stop(); } catch (Exception ignored) {}
            if (prevConnDir == null) System.clearProperty("jettra.explorer.connections.dir");
            else System.setProperty("jettra.explorer.connections.dir", prevConnDir);
            if (prevConnJson == null) System.clearProperty("jettra.explorer.connections.file");
            else System.setProperty("jettra.explorer.connections.file", prevConnJson);
            if (prevNodesJson == null) System.clearProperty("jettra.explorer.cluster.nodes.file");
            else System.setProperty("jettra.explorer.cluster.nodes.file", prevNodesJson);
            if (prevConnFile == null) System.clearProperty("jettra.connection.config.file");
            else System.setProperty("jettra.connection.config.file", prevConnFile);
            if (prevStateDir == null) System.clearProperty("jettra.cluster_state_config_dir");
            else System.setProperty("jettra.cluster_state_config_dir", prevStateDir);
            plugin.reloadRuntimeConfiguration();
            plugin.restoreServerNodes(originalNodes);
            JettraExplorerTestCleanup.deleteRecursively(tmp);
        }
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", webPort, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g1, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", r1, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g2, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", r2, 2000));
    }

    @Test
    @DisplayName("RF-72: Carpeta /conecction/<id>/cluster-state.config, fallback secuencial de nodos, mensaje sin conexión y actualización en tiempo real")
    public void testPerConnectionFolderFallbackAndRealtimeSyncRF72() throws Exception {
        Path tmp = Files.createTempDirectory("jettra_rf72_conn_dirs_");
        Path connJson = tmp.resolve("connections.json");
        Path nodesJson = tmp.resolve("cluster_nodes.json");
        Path connDir = tmp.resolve("conecction");
        Path connCfg = tmp.resolve(JettraConnectionConfigManager.CONNECTION_CONFIG_FILENAME);
        Path expState = tmp.resolve("exp-state");
        Path stateLive = tmp.resolve("state-live");
        Path seedLive = tmp.resolve("live-cluster.config");

        String prevConnDir = System.getProperty("jettra.explorer.connections.dir");
        String prevConnJson = System.getProperty("jettra.explorer.connections.file");
        String prevNodesJson = System.getProperty("jettra.explorer.cluster.nodes.file");
        String prevConnFile = System.getProperty("jettra.connection.config.file");
        String prevStateDir = System.getProperty("jettra.cluster_state_config_dir");

        int deadPort = freePort();
        int deadPortB = freePort();
        int g2 = freePort(), r2 = freePort();
        int g3 = freePort(), r3 = freePort();
        int gExtra = freePort();
        int webPort = freePort();

        // El clúster vivo tiene node-02 como PRIMARY actual (tras caída de node-01) y node-03 como SECONDARY
        Files.writeString(seedLive, "cluster.name=rf72-cluster\n"
                + "cluster.node.1.id=node-02\ncluster.node.1.role=PRIMARY\ncluster.node.1.ip=127.0.0.1\ncluster.node.1.grpc.port=" + g2 + "\ncluster.node.1.rest.port=" + r2 + "\n"
                + "cluster.node.2.id=node-03\ncluster.node.2.role=SECONDARY\ncluster.node.2.ip=127.0.0.1\ncluster.node.2.grpc.port=" + g3 + "\ncluster.node.2.rest.port=" + r3 + "\n",
                StandardCharsets.UTF_8);

        JettraStoreServer n2 = null, n3 = null;
        JettraServer webServer = null;
        JettraStorePlugin plugin = JettraStorePlugin.getInstance();
        var originalNodes = new java.util.ArrayList<>(plugin.getServerNodes());
        var originalConnState = plugin.getClusterConnectionState();
        try {
            System.setProperty("jettra.explorer.connections.dir", connDir.toAbsolutePath().toString());
            System.setProperty("jettra.explorer.connections.dir", connDir.toAbsolutePath().toString());
            System.setProperty("jettra.explorer.connections.file", connJson.toAbsolutePath().toString());
            System.setProperty("jettra.explorer.cluster.nodes.file", nodesJson.toAbsolutePath().toString());
            System.setProperty("jettra.connection.config.file", connCfg.toAbsolutePath().toString());
            System.setProperty("jettra.cluster_state_config_dir", expState.toAbsolutePath().toString());

            Properties liveProps = new Properties();
            try (var in = Files.newInputStream(seedLive)) { liveProps.load(in); }
            n2 = new JettraStoreServer(new JettraStoreConfig(nodeProps("node-02", "PRIMARY", g2, r2, tmp.resolve("d2"), stateLive), liveProps, new Properties()));
            Path liveStateFile = stateLive.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME);
            n2.setClusterStateFilePath(liveStateFile);
            n2.setClusterConfigFilePath(seedLive);
            n2.start();

            n3 = new JettraStoreServer(new JettraStoreConfig(nodeProps("node-03", "SECONDARY", g3, r3, tmp.resolve("d3"), tmp.resolve("state3")), liveProps, new Properties()));
            n3.setClusterStateFilePath(tmp.resolve("state3").resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME));
            n3.setClusterConfigFilePath(seedLive);
            n3.start();

            plugin.reloadRuntimeConfiguration();
            plugin.loadConnections();
            for (var existing : new java.util.ArrayList<>(plugin.getConnectionProfiles())) {
                if (!"conn_local".equalsIgnoreCase(existing.getId())) {
                    plugin.deleteProfile(existing.getId());
                }
            }
            plugin.saveOrUpdateProfile(new ConnectionProfile("conection-01", "Cluster Uno", "tcp://127.0.0.1:" + deadPort, "admin", "admin123", true), "conn_local");
            plugin.saveOrUpdateProfile(new ConnectionProfile("conection-02", "Cluster Offline", "tcp://127.0.0.1:" + deadPortB, "admin", "admin123", false));

            Path conn1StateFile = connDir.resolve("conection-01").resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME);
            Path conn2StateFile = connDir.resolve("conection-02").resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME);
            JettraAssert.assertTrue(Files.exists(conn1StateFile), "Debe crear /conecction/conection-01/cluster-state.config");
            JettraAssert.assertTrue(Files.exists(conn2StateFile), "Debe crear /conecction/conection-02/cluster-state.config");

            // Sembrar conection-01/cluster-state.config con node-01 (PRIMARY caído) seguido de node-02 (alcanzable)
            String initialConn1State = "cluster.name=rf72-cluster\ncluster.state.version=1\n"
                    + "cluster.node.1.id=node-01\ncluster.node.1.role=PRIMARY\ncluster.node.1.ip=127.0.0.1\ncluster.node.1.grpc.port=" + deadPort + "\ncluster.node.1.rest.port=" + freePort() + "\n"
                    + "cluster.node.2.id=node-02\ncluster.node.2.role=SECONDARY\ncluster.node.2.ip=127.0.0.1\ncluster.node.2.grpc.port=" + g2 + "\ncluster.node.2.rest.port=" + r2 + "\n";
            Files.writeString(conn1StateFile, initialConn1State, StandardCharsets.UTF_8);

            webServer = App.startApplication(webPort, StorageMode.OFF_HEAP);
            HttpClient client = HttpClient.newBuilder().followRedirects(HttpClient.Redirect.NEVER).build();

            // 1. Login con conection-02 (todos los nodos inaccesibles) -> debe indicar mensaje de que no hay conexión al clúster
            HttpResponse<String> loginOffline = client.send(
                    HttpRequest.newBuilder()
                            .uri(URI.create("http://127.0.0.1:" + webPort + "/login"))
                            .header("Content-Type", "application/x-www-form-urlencoded")
                            .POST(HttpRequest.BodyPublishers.ofString("username=admin&password=admin123&connectionId=conection-02"))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            JettraAssert.assertEquals(302, loginOffline.statusCode());
            String offlineLoc = loginOffline.headers().firstValue("Location").orElse("");
            JettraAssert.assertTrue(offlineLoc.contains("no_cluster_connection"),
                    "Cuando ningún nodo conecta debe redirigir con msg=no_cluster_connection, actual: " + offlineLoc);
            String offlineCookie = loginOffline.headers().firstValue("Set-Cookie").orElse("").split(";")[0];
            HttpResponse<String> offlineClusterView = client.send(
                    HttpRequest.newBuilder().uri(URI.create("http://127.0.0.1:" + webPort + offlineLoc))
                            .header("Cookie", offlineCookie).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            JettraAssert.assertTrue(offlineClusterView.body().contains("No hay conexión al clúster"),
                    "Debe mostrar mensaje explícito 'No hay conexión al clúster'");

            client.send(HttpRequest.newBuilder().uri(URI.create("http://127.0.0.1:" + webPort + "/login?logout=true"))
                    .header("Cookie", offlineCookie).GET().build(), HttpResponse.BodyHandlers.ofString());

            // 2. Login con conection-01: falla node-01 (PRIMARY caído), pasa a node-02, descarga cluster-state.config de PRIMARY y actualiza conection-01/cluster-state.config
            HttpResponse<String> loginConn1 = client.send(
                    HttpRequest.newBuilder()
                            .uri(URI.create("http://127.0.0.1:" + webPort + "/login"))
                            .header("Content-Type", "application/x-www-form-urlencoded")
                            .POST(HttpRequest.BodyPublishers.ofString("username=admin&password=admin123&connectionId=conection-01"))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            JettraAssert.assertEquals(302, loginConn1.statusCode());
            String cookie1 = loginConn1.headers().firstValue("Set-Cookie").orElse("").split(";")[0];
            String downloadedConn1State = Files.readString(conn1StateFile, StandardCharsets.UTF_8);
            JettraAssert.assertTrue(downloadedConn1State.contains("node-02") && downloadedConn1State.contains("node-03"),
                    "Debe descargar cluster-state.config del PRIMARY vivo y guardarlo en /conecction/conection-01/cluster-state.config");

            // 3. Operaciones desde Explorer (añadir, detener, remover) actualizan cluster y /conecction/conection-01/cluster-state.config
            client.send(HttpRequest.newBuilder()
                    .uri(URI.create("http://127.0.0.1:" + webPort + "/cluster"))
                    .header("Cookie", cookie1)
                    .header("Content-Type", "application/x-www-form-urlencoded")
                    .POST(HttpRequest.BodyPublishers.ofString(
                            "action=add_node&nodeId=node-04&nodeName=node-04&nodeRole=FOLLOWER&nodeHost=127.0.0.1&nodePort=" + gExtra + "&nodeRam=2048"))
                    .build(), HttpResponse.BodyHandlers.ofString());
            JettraAssert.assertTrue(Files.readString(liveStateFile, StandardCharsets.UTF_8).contains("node-04"),
                    "PRIMARY debe procesar node-04 en su cluster-state.config");
            JettraAssert.assertTrue(Files.readString(conn1StateFile, StandardCharsets.UTF_8).contains("node-04"),
                    "/conecction/conection-01/cluster-state.config debe actualizarse con node-04 inmediatamente");

            client.send(HttpRequest.newBuilder()
                    .uri(URI.create("http://127.0.0.1:" + webPort + "/api/cluster/nodes/shutdown"))
                    .header("Cookie", cookie1)
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString("{\"nodeId\":\"node-03\"}"))
                    .build(), HttpResponse.BodyHandlers.ofString());
            var conn1Statuses = JettraConfigValidator.parseClusterNodeStatuses(
                    JettraConfigValidator.loadProperties(conn1StateFile));
            JettraAssert.assertEquals("STOPPED", conn1Statuses.get("node-03"),
                    "/conecction/conection-01/cluster-state.config debe reflejar node-03 STOPPED");

            plugin.shutdownNode("node-04");
            client.send(HttpRequest.newBuilder()
                    .uri(URI.create("http://127.0.0.1:" + webPort + "/cluster?action=remove_node&nodeId=node-04"))
                    .header("Cookie", cookie1).GET().build(), HttpResponse.BodyHandlers.ofString());
            JettraAssert.assertFalse(Files.readString(conn1StateFile, StandardCharsets.UTF_8).contains("node-04"),
                    "/conecction/conection-01/cluster-state.config debe eliminar node-04 inmediatamente");

            // 4. Evento externo en el clúster actualiza /conecction/conection-01/cluster-state.config en tiempo real
            plugin.handleClusterLiveEvent(new io.jettra.store.cluster.ClusterLiveEvent(
                    System.currentTimeMillis(),
                    io.jettra.store.cluster.ClusterLiveEvent.TYPE_NODE_ONLINE,
                    "node-03", "cluster", "Nodo reactivado externamente", "127.0.0.1:" + g3));
            var statusesAfterExternalEvent = JettraConfigValidator.parseClusterNodeStatuses(
                    JettraConfigValidator.loadProperties(conn1StateFile));
            JettraAssert.assertEquals("RUNNING", statusesAfterExternalEvent.get("node-03"),
                    "Evento externo en el clúster debe actualizar /conecction/conection-01/cluster-state.config en tiempo real");
        } finally {
            if (webServer != null) App.stopApplication(webServer);
            plugin.restoreServerNodes(originalNodes);
            if (n3 != null) try { n3.stop(); } catch (Exception ignored) {}
            if (n2 != null) try { n2.stop(); } catch (Exception ignored) {}
            if (prevConnDir == null) System.clearProperty("jettra.explorer.connections.dir");
            else System.setProperty("jettra.explorer.connections.dir", prevConnDir);
            if (prevConnJson == null) System.clearProperty("jettra.explorer.connections.file");
            else System.setProperty("jettra.explorer.connections.file", prevConnJson);
            if (prevNodesJson == null) System.clearProperty("jettra.explorer.cluster.nodes.file");
            else System.setProperty("jettra.explorer.cluster.nodes.file", prevNodesJson);
            if (prevConnFile == null) System.clearProperty("jettra.connection.config.file");
            else System.setProperty("jettra.connection.config.file", prevConnFile);
            if (prevStateDir == null) System.clearProperty("jettra.cluster_state_config_dir");
            else System.setProperty("jettra.cluster_state_config_dir", prevStateDir);
            plugin.reloadRuntimeConfiguration();
            plugin.restoreServerNodes(originalNodes);
            JettraExplorerTestCleanup.deleteRecursively(tmp);
        }
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", webPort, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g2, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", r2, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g3, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", r3, 2000));
    }

    @Test
    @DisplayName("Exclusividad de nodos por conexión, visualización de conexión actual en páginas principales y cambio mediante combo sin cerrar sesión")
    public void testExclusiveNodesPerConnectionAndInSessionComboSwitcher() throws Exception {
        Path tmp = Files.createTempDirectory("jettra_exclusive_conn_combo_");
        Path connJson = tmp.resolve("connections.json");
        Path nodesJson = tmp.resolve("cluster_nodes.json");
        Path connDir = tmp.resolve("conecction");
        Path connCfg = tmp.resolve(JettraConnectionConfigManager.CONNECTION_CONFIG_FILENAME);
        Path expState = tmp.resolve("exp-state");
        Path seedAlpha = tmp.resolve("alpha-cluster.config");
        Path seedBeta = tmp.resolve("beta-cluster.config");

        String prevConnDir = System.getProperty("jettra.explorer.connections.dir");
        String prevConnJson = System.getProperty("jettra.explorer.connections.file");
        String prevNodesJson = System.getProperty("jettra.explorer.cluster.nodes.file");
        String prevConnFile = System.getProperty("jettra.connection.config.file");
        String prevStateDir = System.getProperty("jettra.cluster_state_config_dir");

        int gA1 = freePort(), rA1 = freePort();
        int gA2 = freePort(), rA2 = freePort();
        int gB1 = freePort(), rB1 = freePort();
        int webPort = freePort();

        Files.writeString(seedAlpha, "cluster.name=alpha-cluster\n"
                + "cluster.node.1.id=alpha-n1\ncluster.node.1.role=PRIMARY\ncluster.node.1.ip=127.0.0.1\ncluster.node.1.grpc.port=" + gA1 + "\ncluster.node.1.rest.port=" + rA1 + "\n"
                + "cluster.node.2.id=alpha-n2\ncluster.node.2.role=SECONDARY\ncluster.node.2.ip=127.0.0.1\ncluster.node.2.grpc.port=" + gA2 + "\ncluster.node.2.rest.port=" + rA2 + "\n",
                StandardCharsets.UTF_8);
        Files.writeString(seedBeta, "cluster.name=beta-cluster\n"
                + "cluster.node.1.id=beta-n1\ncluster.node.1.role=PRIMARY\ncluster.node.1.ip=127.0.0.1\ncluster.node.1.grpc.port=" + gB1 + "\ncluster.node.1.rest.port=" + rB1 + "\n",
                StandardCharsets.UTF_8);

        JettraStoreServer a1 = null, a2 = null, b1 = null;
        JettraServer webServer = null;
        JettraStorePlugin plugin = JettraStorePlugin.getInstance();
        var originalNodes = new java.util.ArrayList<>(plugin.getServerNodes());
        try {
            // Sembrar un nodo fantasma en cluster_nodes.json para confirmar que nunca se mezcla al seleccionar una conexión
            Files.writeString(nodesJson,
                    "[{\"id\":\"stale-ghost-node\",\"name\":\"stale-ghost-node\",\"role\":\"SECONDARY\",\"host\":\"127.0.0.1\",\"port\":59999,\"heapMaxMb\":2048}]",
                    StandardCharsets.UTF_8);

            System.setProperty("jettra.explorer.connections.dir", connDir.toAbsolutePath().toString());
            System.setProperty("jettra.explorer.connections.file", connJson.toAbsolutePath().toString());
            System.setProperty("jettra.explorer.cluster.nodes.file", nodesJson.toAbsolutePath().toString());
            System.setProperty("jettra.connection.config.file", connCfg.toAbsolutePath().toString());
            System.setProperty("jettra.cluster_state_config_dir", expState.toAbsolutePath().toString());

            Properties pAlpha = new Properties();
            try (var in = Files.newInputStream(seedAlpha)) { pAlpha.load(in); }
            a1 = new JettraStoreServer(new JettraStoreConfig(nodeProps("alpha-n1", "PRIMARY", gA1, rA1, tmp.resolve("da1"), tmp.resolve("sa1")), pAlpha, new Properties()));
            a1.setClusterStateFilePath(tmp.resolve("sa1").resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME));
            a1.setClusterConfigFilePath(seedAlpha);
            a1.start();

            a2 = new JettraStoreServer(new JettraStoreConfig(nodeProps("alpha-n2", "SECONDARY", gA2, rA2, tmp.resolve("da2"), tmp.resolve("sa2")), pAlpha, new Properties()));
            a2.setClusterStateFilePath(tmp.resolve("sa2").resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME));
            a2.setClusterConfigFilePath(seedAlpha);
            a2.start();

            Properties pBeta = new Properties();
            try (var in = Files.newInputStream(seedBeta)) { pBeta.load(in); }
            b1 = new JettraStoreServer(new JettraStoreConfig(nodeProps("beta-n1", "PRIMARY", gB1, rB1, tmp.resolve("db1"), tmp.resolve("sb1")), pBeta, new Properties()));
            b1.setClusterStateFilePath(tmp.resolve("sb1").resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME));
            b1.setClusterConfigFilePath(seedBeta);
            b1.start();

            plugin.reloadRuntimeConfiguration();
            plugin.loadConnections();
            for (var existing : new java.util.ArrayList<>(plugin.getConnectionProfiles())) {
                if (!"conn_local".equalsIgnoreCase(existing.getId())) {
                    plugin.deleteProfile(existing.getId());
                }
            }
            plugin.saveOrUpdateProfile(new ConnectionProfile("conection-01", "Cluster Alfa", "tcp://127.0.0.1:" + gA1, "admin", "admin123", true), "conn_local");
            plugin.saveOrUpdateProfile(new ConnectionProfile("conection-02", "Cluster Beta", "tcp://127.0.0.1:" + gB1, "admin", "admin123", false));

            webServer = App.startApplication(webPort, StorageMode.OFF_HEAP);
            HttpClient client = HttpClient.newBuilder().followRedirects(HttpClient.Redirect.NEVER).build();

            // 1. Login seleccionando conection-01 -> solo deben verse alpha-n1 y alpha-n2 (ni beta-n1 ni stale-ghost-node)
            HttpResponse<String> loginRes = client.send(
                    HttpRequest.newBuilder()
                            .uri(URI.create("http://127.0.0.1:" + webPort + "/login"))
                            .header("Content-Type", "application/x-www-form-urlencoded")
                            .POST(HttpRequest.BodyPublishers.ofString("username=admin&password=admin123&connectionId=conection-01"))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            JettraAssert.assertEquals(302, loginRes.statusCode());
            String cookie = loginRes.headers().firstValue("Set-Cookie").orElse("").split(";")[0];

            var nodesConn1 = plugin.getServerNodes();
            JettraAssert.assertEquals(2, nodesConn1.size(), "conection-01 debe mostrar exclusivamente 2 nodos");
            JettraAssert.assertTrue(nodesConn1.stream().anyMatch(n -> "alpha-n1".equals(n.getId())));
            JettraAssert.assertTrue(nodesConn1.stream().anyMatch(n -> "alpha-n2".equals(n.getId())));
            JettraAssert.assertFalse(nodesConn1.stream().anyMatch(n -> "beta-n1".equals(n.getId()) || "stale-ghost-node".equals(n.getId())),
                    "No debe mezclar nodos de otra conexión ni nodos fantasma");

            // Verificar que las páginas principales muestran la conexión actual y el combo para cambiarla
            for (String route : java.util.List.of("/cluster", "/databases", "/status", "/connections")) {
                HttpResponse<String> page = client.send(
                        HttpRequest.newBuilder().uri(URI.create("http://127.0.0.1:" + webPort + route))
                                .header("Cookie", cookie).GET().build(),
                        HttpResponse.BodyHandlers.ofString());
                JettraAssert.assertEquals(200, page.statusCode(), "Página " + route + " debe responder 200");
                JettraAssert.assertTrue(page.body().contains("Cluster Alfa"),
                        route + " debe mostrar el nombre de la conexión actual");
                JettraAssert.assertTrue(page.body().contains("global-connection-switcher"),
                        route + " debe renderizar el combo para cambiar de conexión sin cerrar sesión");
                JettraAssert.assertTrue(page.body().contains("conection-02"),
                        route + " debe listar conection-02 en el combo");
                JettraAssert.assertTrue(page.body().contains("jettra-operation-progress-overlay")
                        && page.body().contains("role=\"progressbar\"")
                        && page.body().contains("showJettraProgressBar"),
                        route + " debe incluir el progressbar global al cambiar de conexión desde el combo");
                JettraAssert.assertTrue(page.body().contains("js-nav-progress")
                        && page.body().contains("Cargando Conexiones")
                        && page.body().contains("Cargando Usuarios"),
                        route + " debe activar el progressbar al hacer clic en los botones Conexiones y Usuarios");
                if ("/connections".equals(route)) {
                    JettraAssert.assertTrue(page.body().contains("js-connection-connect-form")
                            && page.body().contains("js-connection-profile-save-form"),
                            "/connections debe activar el progressbar al hacer clic en Conectar y en Guardar Perfil");
                }
            }

            HttpResponse<String> clusterAlfaHtml = client.send(
                    HttpRequest.newBuilder().uri(URI.create("http://127.0.0.1:" + webPort + "/cluster"))
                            .header("Cookie", cookie).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            JettraAssert.assertTrue(clusterAlfaHtml.body().contains("alpha-n1") && clusterAlfaHtml.body().contains("alpha-n2"));
            JettraAssert.assertFalse(clusterAlfaHtml.body().contains("beta-n1"));
            JettraAssert.assertFalse(clusterAlfaHtml.body().contains("stale-ghost-node"));

            // 2. Cambiar desde el combo a conection-02 SIN cerrar sesión (POST /connections/switch)
            HttpResponse<String> switchRes = client.send(
                    HttpRequest.newBuilder()
                            .uri(URI.create("http://127.0.0.1:" + webPort + "/connections/switch"))
                            .header("Cookie", cookie)
                            .header("Content-Type", "application/x-www-form-urlencoded")
                            .POST(HttpRequest.BodyPublishers.ofString("connectionId=conection-02&redirectTo=/status"))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            JettraAssert.assertEquals(302, switchRes.statusCode());
            JettraAssert.assertEquals("/status", switchRes.headers().firstValue("Location").orElse(""),
                    "El cambio de conexión mediante combo debe mantener la sesión y volver a la página actual");

            var nodesConn2 = plugin.getServerNodes();
            JettraAssert.assertEquals(1, nodesConn2.size(), "conection-02 debe mostrar exclusivamente 1 nodo");
            JettraAssert.assertEquals("beta-n1", nodesConn2.get(0).getId());
            JettraAssert.assertFalse(nodesConn2.stream().anyMatch(n -> "alpha-n1".equals(n.getId()) || "alpha-n2".equals(n.getId())),
                    "Tras cambiar a conection-02 no deben quedar nodos de conection-01");

            HttpResponse<String> statusAfterSwitch = client.send(
                    HttpRequest.newBuilder().uri(URI.create("http://127.0.0.1:" + webPort + "/status"))
                            .header("Cookie", cookie).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            JettraAssert.assertEquals(200, statusAfterSwitch.statusCode(), "La sesión debe seguir activa tras cambiar de conexión");
            JettraAssert.assertTrue(statusAfterSwitch.body().contains("Cluster Beta"),
                    "/status debe mostrar inmediatamente la nueva conexión actual 'Cluster Beta'");

            HttpResponse<String> clusterAfterSwitch = client.send(
                    HttpRequest.newBuilder().uri(URI.create("http://127.0.0.1:" + webPort + "/cluster"))
                            .header("Cookie", cookie).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            JettraAssert.assertEquals(200, clusterAfterSwitch.statusCode());
            JettraAssert.assertTrue(clusterAfterSwitch.body().contains("beta-n1"));
            JettraAssert.assertFalse(clusterAfterSwitch.body().contains("alpha-n1"));
            JettraAssert.assertFalse(clusterAfterSwitch.body().contains("alpha-n2"));
        } finally {
            if (webServer != null) App.stopApplication(webServer);
            plugin.restoreServerNodes(originalNodes);
            if (b1 != null) try { b1.stop(); } catch (Exception ignored) {}
            if (a2 != null) try { a2.stop(); } catch (Exception ignored) {}
            if (a1 != null) try { a1.stop(); } catch (Exception ignored) {}
            if (prevConnDir == null) System.clearProperty("jettra.explorer.connections.dir");
            else System.setProperty("jettra.explorer.connections.dir", prevConnDir);
            if (prevConnJson == null) System.clearProperty("jettra.explorer.connections.file");
            else System.setProperty("jettra.explorer.connections.file", prevConnJson);
            if (prevNodesJson == null) System.clearProperty("jettra.explorer.cluster.nodes.file");
            else System.setProperty("jettra.explorer.cluster.nodes.file", prevNodesJson);
            if (prevConnFile == null) System.clearProperty("jettra.connection.config.file");
            else System.setProperty("jettra.connection.config.file", prevConnFile);
            if (prevStateDir == null) System.clearProperty("jettra.cluster_state_config_dir");
            else System.setProperty("jettra.cluster_state_config_dir", prevStateDir);
            plugin.reloadRuntimeConfiguration();
            plugin.restoreServerNodes(originalNodes);
            JettraExplorerTestCleanup.deleteRecursively(tmp);
        }
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", webPort, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", gA1, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", rA1, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", gA2, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", rA2, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", gB1, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", rB1, 2000));
    }

    @Test
    @DisplayName("RF-77: Volumen /connection conserva cluster-state.config tras reinicio de Explorer y lo actualiza desde PRIMARY")
    public void testDockerVolumeRestartPreservesAndSyncsConnectionClusterStateRF77() throws Exception {
        Path tmp = Files.createTempDirectory("jettra_rf77_explorer_vol_");
        Path volumeConnDir = tmp.resolve("connection");
        Path connJson = tmp.resolve("connections.json");
        Path nodesJson = tmp.resolve("cluster_nodes.json");
        Path connCfg = tmp.resolve(JettraConnectionConfigManager.CONNECTION_CONFIG_FILENAME);
        Path stateLive = tmp.resolve("state-live");
        Path seedLive = tmp.resolve("live-cluster.config");

        int g1 = freePort(), r1 = freePort();
        int g2 = freePort(), r2 = freePort();
        int g3 = freePort(), r3 = freePort();

        String liveSeed = "cluster.name=explorer-rf77\n"
                + "cluster.node.1.id=node-01\ncluster.node.1.role=PRIMARY\ncluster.node.1.ip=127.0.0.1\ncluster.node.1.grpc.port=" + g1 + "\ncluster.node.1.rest.port=" + r1 + "\n"
                + "cluster.node.2.id=node-02\ncluster.node.2.role=SECONDARY\ncluster.node.2.ip=127.0.0.1\ncluster.node.2.grpc.port=" + g2 + "\ncluster.node.2.rest.port=" + r2 + "\n";
        Files.writeString(seedLive, liveSeed, StandardCharsets.UTF_8);

        JettraStoreServer n1 = null;
        JettraStoreServer n2 = null;
        String prevConnDir = System.getProperty("jettra.explorer.connections.dir");
        String prevConnJson = System.getProperty("jettra.explorer.connections.file");
        String prevNodesJson = System.getProperty("jettra.explorer.cluster.nodes.file");
        String prevConnFile = System.getProperty("jettra.connection.config.file");
        String prevStateDir = System.getProperty("jettra.cluster_state_config_dir");

        JettraStorePlugin plugin = JettraStorePlugin.getInstance();
        var originalNodes = new java.util.ArrayList<>(plugin.getServerNodes());
        try {
            System.setProperty("jettra.explorer.connections.dir", volumeConnDir.toAbsolutePath().toString());
            System.setProperty("jettra.explorer.connections.file", connJson.toAbsolutePath().toString());
            System.setProperty("jettra.explorer.cluster.nodes.file", nodesJson.toAbsolutePath().toString());
            System.setProperty("jettra.connection.config.file", connCfg.toAbsolutePath().toString());
            System.setProperty("jettra.cluster_state_config_dir", tmp.resolve("explorer-state").toAbsolutePath().toString());
            plugin.reloadRuntimeConfiguration();

            Properties liveProps = new Properties();
            try (var in = Files.newInputStream(seedLive)) { liveProps.load(in); }
            n1 = new JettraStoreServer(new JettraStoreConfig(nodeProps("node-01", "PRIMARY", g1, r1, tmp.resolve("d1"), stateLive.resolve("n1")), liveProps, new Properties()));
            n1.setClusterStateFilePath(stateLive.resolve("n1").resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME));
            n1.setClusterConfigFilePath(seedLive);
            n1.start();

            n2 = new JettraStoreServer(new JettraStoreConfig(nodeProps("node-02", "SECONDARY", g2, r2, tmp.resolve("d2"), stateLive.resolve("n2")), liveProps, new Properties()));
            n2.setClusterStateFilePath(stateLive.resolve("n2").resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME));
            n2.setClusterConfigFilePath(seedLive);
            n2.start();

            // 1. Primera ejecución: guardar perfil y sincronizar /connection/docker_exp/cluster-state.config
            plugin.saveOrUpdateProfile(new ConnectionProfile("docker_exp", "Docker Explorer",
                    "tcp://127.0.0.1:" + g1 + ",127.0.0.1:" + g2, "admin", "admin-jettra", true), "conn_local");
            Path expConnFile = volumeConnDir.resolve("docker_exp").resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME);
            JettraAssert.assertTrue(Files.exists(expConnFile), "Debe persistir /connection/docker_exp/cluster-state.config");
            plugin.connectProfile("docker_exp");
            JettraAssert.assertFalse(Files.readString(expConnFile, StandardCharsets.UTF_8).contains("node-03"));

            // 2. Actualizar topología en PRIMARY mientras contenedor se reinicia (agregar node-03)
            try (var adminClient = io.jettra.driver.JettraClient.connect("127.0.0.1", g1, "admin", "admin-jettra")) {
                JettraAssert.assertTrue(adminClient.addClusterNode("node-03", "127.0.0.1", g3, r3, "SECONDARY"));
            }

            // 3. Simular reinicio de contenedor conservando volumen /connection y conexiones.json
            plugin.reloadRuntimeConfiguration();
            String reloadedFile = Files.readString(expConnFile, StandardCharsets.UTF_8);
            JettraAssert.assertTrue(reloadedFile.contains("node-01") && reloadedFile.contains("node-03"),
                    "Al reiniciar con volumen /connection debe conservar y actualizar cluster-state.config desde PRIMARY:\n" + reloadedFile);
            JettraAssert.assertTrue(plugin.getServerNodes().stream().anyMatch(sn -> "node-03".equalsIgnoreCase(sn.getId())),
                    "El clúster activo tras reinicio debe reflejar node-03");
        } finally {
            plugin.restoreServerNodes(originalNodes);
            if (n2 != null) try { n2.stop(); } catch (Exception ignored) {}
            if (n1 != null) try { n1.stop(); } catch (Exception ignored) {}
            if (prevConnDir == null) System.clearProperty("jettra.explorer.connections.dir");
            else System.setProperty("jettra.explorer.connections.dir", prevConnDir);
            if (prevConnJson == null) System.clearProperty("jettra.explorer.connections.file");
            else System.setProperty("jettra.explorer.connections.file", prevConnJson);
            if (prevNodesJson == null) System.clearProperty("jettra.explorer.cluster.nodes.file");
            else System.setProperty("jettra.explorer.cluster.nodes.file", prevNodesJson);
            if (prevConnFile == null) System.clearProperty("jettra.connection.config.file");
            else System.setProperty("jettra.connection.config.file", prevConnFile);
            if (prevStateDir == null) System.clearProperty("jettra.cluster_state_config_dir");
            else System.setProperty("jettra.cluster_state_config_dir", prevStateDir);
            plugin.reloadRuntimeConfiguration();
            plugin.restoreServerNodes(originalNodes);
            JettraExplorerTestCleanup.deleteRecursively(tmp);
        }
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g1, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", r1, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g2, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", r2, 2000));
    }
}
