package io.jettra.shell;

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
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;

/**
 * Pruebas JettraTest para RF-32 en JettraStoreShell:
 * - Lectura inicial de cluster.ip.nodes=127.0.0.1:50001 y precedencia de conecction.config
 * - Flujo /connections para editar, guardar en conecction.config y resolver PRIMARY desde SECONDARY
 * - Sincronización de cluster-state.config y estado en vivo en show nodes / getActiveClusterConnectionState
 */
public class ConnectionConfigShellTest {

    private static JettraClusterStateBackupManager.BackupHandle suiteStateBackup;
    private static Path suiteTempDir;
    private static String suitePrevConnDir;
    private static String suitePrevConnFile;
    private static String suitePrevShellConnFile;
    private static String suitePrevStateDir;

    @BeforeAll
    public static void backupConfiguredState() throws Exception {
        suiteStateBackup = JettraClusterStateBackupManager.protectConfigured();
        suitePrevConnDir = System.getProperty("jettra.shell.connections.dir");
        suitePrevShellConnFile = System.getProperty("jettra.shell.connections.file");
        suitePrevConnFile = System.getProperty("jettra.connection.config.file");
        suitePrevStateDir = System.getProperty("jettra.cluster_state_config_dir");
        suiteTempDir = Files.createTempDirectory("jettra_shell_conn_suite_");
        System.setProperty("jettra.shell.connections.dir", suiteTempDir.resolve("conecction").toAbsolutePath().toString());
        System.setProperty("jettra.shell.connections.file", suiteTempDir.resolve("connections.properties").toAbsolutePath().toString());
        System.setProperty("jettra.connection.config.file", suiteTempDir.resolve(JettraConnectionConfigManager.CONNECTION_CONFIG_FILENAME).toAbsolutePath().toString());
        System.setProperty("jettra.cluster_state_config_dir", suiteTempDir.resolve("suite-state").toAbsolutePath().toString());
    }

    @AfterAll
    public static void restoreConfiguredState() {
        try {
            JettraStoreServer.stopAllActiveServers();
            JettraAssert.assertEquals(0, JettraStoreServer.getActiveServerCount());
            JettraAssert.assertEquals(0, io.jettra.store.cluster.JettraClusterTransportServer.getActiveTransportCount());
        } finally {
            if (suitePrevConnDir == null) System.clearProperty("jettra.shell.connections.dir");
            else System.setProperty("jettra.shell.connections.dir", suitePrevConnDir);
            if (suitePrevShellConnFile == null) System.clearProperty("jettra.shell.connections.file");
            else System.setProperty("jettra.shell.connections.file", suitePrevShellConnFile);
            if (suitePrevConnFile == null) System.clearProperty("jettra.connection.config.file");
            else System.setProperty("jettra.connection.config.file", suitePrevConnFile);
            if (suitePrevStateDir == null) System.clearProperty("jettra.cluster_state_config_dir");
            else System.setProperty("jettra.cluster_state_config_dir", suitePrevStateDir);
            if (suiteStateBackup != null) {
                suiteStateBackup.close();
                suiteStateBackup = null;
            }
            deleteDir(suiteTempDir);
            suiteTempDir = null;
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

    private static void deleteDir(Path dir) {
        if (dir == null) return;
        try (var walk = Files.walk(dir)) {
            walk.sorted((a, b) -> b.compareTo(a)).forEach(p -> {
                try { Files.deleteIfExists(p); } catch (Exception ignored) {}
            });
        } catch (Exception ignored) {}
    }

    @Test
    @DisplayName("RF-32: Shell carga cluster.ip.nodes, edita /connections en conecction.config y sincroniza desde PRIMARY")
    public void testShellInitialClusterIpNodesConnectionsCommandAndPersistence() throws Exception {
        Path tmp = Files.createTempDirectory("jettra_rf32_shell_conn_");
        Path connFile = tmp.resolve(JettraConnectionConfigManager.CONNECTION_CONFIG_FILENAME);
        Path shellMp = tmp.resolve("shell-mp.properties");
        Path seedFile = tmp.resolve("cluster.config");
        Path state1 = tmp.resolve("state1");
        Path state2 = tmp.resolve("state2");
        Path shellState = tmp.resolve("shell-state");

        String prevConnFile = System.getProperty("jettra.connection.config.file");
        String prevShellCfg = System.getProperty("jettra.shell.config.file");
        String prevStateDir = System.getProperty("jettra.cluster_state_config_dir");
        String prevClusterPath = System.getProperty("cluster.config.path");

        int g1 = freePort(), r1 = freePort();
        int g2 = freePort(), r2 = freePort();

        Files.writeString(shellMp,
                "app.title=JettraStore Shell\n"
                        + "jettra.cluster_state_config_dir=" + shellState.toAbsolutePath() + "\n"
                        + "cluster.ip.nodes=127.0.0.1:50001\n",
                StandardCharsets.UTF_8);

        String seed = "cluster.name=rf32-shell-conn\n"
                + "cluster.node.1.id=node-01\ncluster.node.1.role=PRIMARY\ncluster.node.1.ip=127.0.0.1\ncluster.node.1.grpc.port=" + g1 + "\ncluster.node.1.rest.port=" + r1 + "\n"
                + "cluster.node.2.id=node-02\ncluster.node.2.role=SECONDARY\ncluster.node.2.ip=127.0.0.1\ncluster.node.2.grpc.port=" + g2 + "\ncluster.node.2.rest.port=" + r2 + "\n";
        Files.writeString(seedFile, seed, StandardCharsets.UTF_8);

        JettraStoreServer n1 = null;
        JettraStoreServer n2 = null;
        try {
            System.clearProperty("cluster.config.path");
            System.setProperty("jettra.connection.config.file", connFile.toAbsolutePath().toString());
            System.setProperty("jettra.shell.config.file", shellMp.toAbsolutePath().toString());
            System.setProperty("jettra.cluster_state_config_dir", shellState.toAbsolutePath().toString());

            // 1. Verificar carga inicial desde cluster.ip.nodes=127.0.0.1:50001 (sin conecction.config previo)
            try (JettraStoreShellApp shell0 = new JettraStoreShellApp(false)) {
                var st = shell0.getActiveClusterConnectionState();
                JettraAssert.assertNotNull(st);
                JettraAssert.assertFalse(st.loadedFromConnectionFile());
                JettraAssert.assertEquals("127.0.0.1:50001", st.clusterIpNodes());
            }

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

            // 3. Conectar al SECONDARY mediante /connections y comprobar persistencia en conecction.config + seguimiento a PRIMARY
            try (JettraStoreShellApp shell1 = new JettraStoreShellApp(false)) {
                String connOut = shell1.executeCommand("/connections 127.0.0.1:" + g2 + " admin");
                JettraAssert.assertTrue(connOut.contains("[SUCCESS]") && connOut.contains("node-01"),
                        "/connections debe guardar y resolver node-01 PRIMARY: " + connOut);
                JettraAssert.assertTrue(Files.exists(connFile), "conecction.config debe crearse al guardar conexión");
                JettraAssert.assertTrue(Files.readString(connFile, StandardCharsets.UTF_8).contains("127.0.0.1:" + g2));

                JettraAssert.assertTrue(shell1.connectAndLogin("127.0.0.1", g2, "admin", "admin-jettra"),
                        "connectAndLogin desde SECONDARY debe autenticar contra PRIMARY activo");

                String showNodesOut = shell1.executeCommand("show nodes");
                JettraAssert.assertTrue(showNodesOut.contains("node-01") && showNodesOut.contains("node-02")
                        && showNodesOut.contains("PRIMARY") && showNodesOut.contains("RUNNING"),
                        "show nodes debe mostrar topología viva desde cluster-state.config del PRIMARY:\n" + showNodesOut);

                String showConnOut = shell1.executeCommand("/connections");
                JettraAssert.assertTrue(showConnOut.contains("conecction.config") && showConnOut.contains("cluster-state.config"),
                        "/connections debe mostrar estado sincronizado desde PRIMARY:\n" + showConnOut);
                JettraAssert.assertFalse(Files.exists(state1.resolve("cluster-status.config")),
                        "No debe generarse cluster-status.config en PRIMARY");
                JettraAssert.assertFalse(Files.exists(shellState.resolve("cluster-status.config")),
                        "No debe generarse cluster-status.config en Shell");
            }

            // 4. Nueva instancia de Shell debe cargar automáticamente 127.0.0.1:g2 desde conecction.config
            try (JettraStoreShellApp shellReloaded = new JettraStoreShellApp(false)) {
                var reloadedState = shellReloaded.getActiveClusterConnectionState();
                JettraAssert.assertNotNull(reloadedState);
                JettraAssert.assertTrue(reloadedState.loadedFromConnectionFile(), "Debe cargar desde conecction.config");
                JettraAssert.assertEquals("127.0.0.1:" + g2, reloadedState.clusterIpNodes());
            }
        } finally {
            if (n2 != null) try { n2.stop(); } catch (Exception ignored) {}
            if (n1 != null) try { n1.stop(); } catch (Exception ignored) {}
            if (prevConnFile == null) System.clearProperty("jettra.connection.config.file");
            else System.setProperty("jettra.connection.config.file", prevConnFile);
            if (prevShellCfg == null) System.clearProperty("jettra.shell.config.file");
            else System.setProperty("jettra.shell.config.file", prevShellCfg);
            if (prevStateDir == null) System.clearProperty("jettra.cluster_state_config_dir");
            else System.setProperty("jettra.cluster_state_config_dir", prevStateDir);
            if (prevClusterPath == null) System.clearProperty("cluster.config.path");
            else System.setProperty("cluster.config.path", prevClusterPath);
            deleteDir(tmp);
        }
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g1, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", r1, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g2, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", r2, 2000));
    }

    @Test
    @DisplayName("RF-73: Carpeta /conecction/<id>/cluster-state.config, fallback secuencial en login, sin conexión y tiempo real")
    public void testPerConnectionFolderFallbackAndRealtimeSyncRF73() throws Exception {
        Path tmp = Files.createTempDirectory("jettra_rf73_shell_dirs_");
        Path connDir = tmp.resolve("conecction");
        Path connPropsFile = tmp.resolve("connections.properties");
        Path connCfgFile = tmp.resolve(JettraConnectionConfigManager.CONNECTION_CONFIG_FILENAME);
        Path shellMp = tmp.resolve("shell-mp.properties");
        Path shellState = tmp.resolve("shell-state");
        Path seedLive = tmp.resolve("live-cluster.config");
        Path stateLive = tmp.resolve("state-live");

        String prevConnDir = System.getProperty("jettra.shell.connections.dir");
        String prevConnProps = System.getProperty("jettra.shell.connections.file");
        String prevConnFile = System.getProperty("jettra.connection.config.file");
        String prevShellCfg = System.getProperty("jettra.shell.config.file");
        String prevStateDir = System.getProperty("jettra.cluster_state_config_dir");
        String prevClusterPath = System.getProperty("cluster.config.path");

        int gDead1 = freePort();
        int g2 = freePort(), r2 = freePort();
        int g3 = freePort(), r3 = freePort();
        int gOff = freePort();

        Files.writeString(shellMp,
                "app.title=JettraStore Shell\n"
                        + "jettra.cluster_state_config_dir=" + shellState.toAbsolutePath() + "\n"
                        + "cluster.ip.nodes=127.0.0.1:" + gDead1 + "\n",
                StandardCharsets.UTF_8);

        String liveSeed = "cluster.name=cluster-rf73-live\n"
                + "cluster.node.1.id=node-02\ncluster.node.1.role=PRIMARY\ncluster.node.1.ip=127.0.0.1\ncluster.node.1.grpc.port=" + g2 + "\ncluster.node.1.rest.port=" + r2 + "\n"
                + "cluster.node.2.id=node-03\ncluster.node.2.role=SECONDARY\ncluster.node.2.ip=127.0.0.1\ncluster.node.2.grpc.port=" + g3 + "\ncluster.node.2.rest.port=" + r3 + "\n";
        Files.writeString(seedLive, liveSeed, StandardCharsets.UTF_8);

        JettraStoreServer n2 = null;
        JettraStoreServer n3 = null;
        try {
            System.clearProperty("cluster.config.path");
            System.setProperty("jettra.shell.connections.dir", connDir.toAbsolutePath().toString());
            System.setProperty("jettra.shell.connections.file", connPropsFile.toAbsolutePath().toString());
            System.setProperty("jettra.connection.config.file", connCfgFile.toAbsolutePath().toString());
            System.setProperty("jettra.shell.config.file", shellMp.toAbsolutePath().toString());
            System.setProperty("jettra.cluster_state_config_dir", shellState.toAbsolutePath().toString());

            // Arrancar PRIMARY live (node-02 @ g2) y SECONDARY (node-03 @ g3)
            Properties liveProps = new Properties();
            try (var in = Files.newInputStream(seedLive)) { liveProps.load(in); }
            n2 = new JettraStoreServer(new JettraStoreConfig(nodeProps("node-02", "PRIMARY", g2, r2, tmp.resolve("d2"), stateLive.resolve("n2")), liveProps, new Properties()));
            n2.setClusterStateFilePath(stateLive.resolve("n2").resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME));
            n2.setClusterConfigFilePath(seedLive);
            n2.start();

            n3 = new JettraStoreServer(new JettraStoreConfig(nodeProps("node-03", "SECONDARY", g3, r3, tmp.resolve("d3"), stateLive.resolve("n3")), liveProps, new Properties()));
            n3.setClusterStateFilePath(stateLive.resolve("n3").resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME));
            n3.setClusterConfigFilePath(seedLive);
            n3.start();

            try (JettraStoreShellApp shell = new JettraStoreShellApp(false)) {
                java.util.List<String> realtimeNotices = new java.util.concurrent.CopyOnWriteArrayList<>();
                shell.setRealtimeUiListener(realtimeNotices::add);

                // 1. Crear dos conexiones distintas: cada una genera su carpeta /conecction/<id>/cluster-state.config
                String save1 = shell.executeCommand("SAVE CONNECTION conection-01 127.0.0.1:" + gDead1 + ",127.0.0.1:" + g3 + " admin");
                String save2 = shell.executeCommand("SAVE CONNECTION conection-02 127.0.0.1:" + gOff + " admin");
                JettraAssert.assertTrue(save1.contains("[SUCCESS]") && save2.contains("[SUCCESS]"));

                Path c1File = connDir.resolve("conection-01").resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME);
                Path c2File = connDir.resolve("conection-02").resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME);
                JettraAssert.assertTrue(Files.exists(c1File), "Debe crear /conecction/conection-01/cluster-state.config");
                JettraAssert.assertTrue(Files.exists(c2File), "Debe crear /conecction/conection-02/cluster-state.config");
                JettraAssert.assertTrue(shell.getConnectionsMenuDisplay().contains("conection-01/cluster-state.config")
                        && shell.getConnectionsMenuDisplay().contains("conection-02/cluster-state.config"));

                // 2. Evento 1: Seleccionar conection-02 (ningún nodo responde) al hacer login -> mensaje de sin conexión
                String noConnOut = shell.executeCommand("LOGIN admin admin-jettra conection-02");
                JettraAssert.assertTrue(noConnOut.contains("No hay conexión al clúster 'conection-02'"),
                        "Debe indicar mensaje de sin conexión cuando ningún nodo responde: " + noConnOut);
                JettraAssert.assertFalse(shell.isAuthenticated(), "No debe autenticar si ningún nodo responde");

                // 3. Evento 2: En conection-01, PRIMARY semilla (gDead1) está caído -> fallback secuencial conecta a g3 (node-03),
                //    resuelve al PRIMARY real (node-02 @ g2) y descarga cluster-state.config del PRIMARY en /conecction/conection-01/
                var loginRes = shell.loginWithConnection("conection-01", "admin", "admin-jettra");
                JettraAssert.assertTrue(loginRes.authenticated() && loginRes.clusterReachable(),
                        "Debe conectar vía nodo fallback secuencial en conection-01: " + loginRes.message());
                JettraAssert.assertTrue(loginRes.attemptedNodes().contains("127.0.0.1:" + gDead1)
                        && loginRes.attemptedNodes().contains("127.0.0.1:" + g3),
                        "Debe intentar PRIMARY primero y luego el siguiente nodo en cluster-state.config: " + loginRes.attemptedNodes());
                JettraAssert.assertEquals(g2, loginRes.primaryPort(), "Debe resolver PRIMARY real g2=" + g2);

                String c1Downloaded = Files.readString(c1File, StandardCharsets.UTF_8);
                JettraAssert.assertTrue(c1Downloaded.contains("cluster.node.1.id = node-02")
                        && c1Downloaded.contains("cluster.node.2.id = node-03"),
                        "/conecction/conection-01/cluster-state.config debe contener el cluster-state descargado del PRIMARY:\n" + c1Downloaded);
                JettraAssert.assertTrue(shell.executeCommand("SHOW NODES").contains("node-02")
                        && shell.executeCommand("SHOW NODES").contains("node-03"));

                // 4. Operaciones desde JettraStoreShell: ADD NODE, STOP NODE, REMOVE NODE -> actualiza clúster + /conecction/conection-01/cluster-state.config + UI en tiempo real
                int g4 = freePort(), r4 = freePort();
                int uiCountBefore = shell.getUiRefreshCount();
                String addOut = shell.executeCommand("ADD NODE node-04 127.0.0.1 " + g4 + " SECONDARY " + r4);
                JettraAssert.assertTrue(addOut.contains("[SUCCESS]"), "ADD NODE debe tener éxito: " + addOut);
                JettraAssert.assertTrue(Files.readString(c1File, StandardCharsets.UTF_8).contains("node-04"),
                        "/conecction/conection-01/cluster-state.config debe incluir node-04");
                JettraAssert.assertTrue(shell.getUiRefreshCount() > uiCountBefore && !realtimeNotices.isEmpty(),
                        "Debe refrescar la interfaz en tiempo real al añadir nodo");

                String stopOut = shell.executeCommand("STOP NODE node-03");
                JettraAssert.assertTrue(stopOut.contains("[SUCCESS]"), "STOP NODE debe tener éxito: " + stopOut);
                var statusesAfterStop = JettraConfigValidator.parseClusterNodeStatuses(
                        JettraConfigValidator.loadProperties(c1File));
                JettraAssert.assertEquals("STOPPED", statusesAfterStop.get("node-03"),
                        "STOP NODE debe actualizar estado STOPPED en /conecction/conection-01/cluster-state.config");

                String remOut = shell.executeCommand("REMOVE NODE node-04");
                JettraAssert.assertTrue(remOut.contains("[SUCCESS]"), "REMOVE NODE debe tener éxito: " + remOut);
                JettraAssert.assertFalse(Files.readString(c1File, StandardCharsets.UTF_8).contains("node-04"),
                        "REMOVE NODE debe eliminar node-04 de /conecction/conection-01/cluster-state.config");

                // 5. Evento externo en el clúster actualiza /conecction/conection-01/cluster-state.config y la interfaz en tiempo real
                int uiCountBeforeEvent = shell.getUiRefreshCount();
                int g5 = freePort();
                shell.handleClusterLiveEvent(new io.jettra.store.cluster.ClusterLiveEvent(
                        System.currentTimeMillis(),
                        io.jettra.store.cluster.ClusterLiveEvent.TYPE_NODE_ONLINE,
                        "node-05", "cluster", "Nodo externo node-05 conectado", "127.0.0.1:" + g5));
                JettraAssert.assertTrue(shell.getUiRefreshCount() > uiCountBeforeEvent,
                        "Evento externo del clúster debe disparar actualización en tiempo real de la UI");
                JettraAssert.assertTrue(Files.exists(c1File) && !shell.getLastUiRefreshNotice().isBlank());
            }
        } finally {
            if (n3 != null) try { n3.stop(); } catch (Exception ignored) {}
            if (n2 != null) try { n2.stop(); } catch (Exception ignored) {}
            if (prevConnDir == null) System.clearProperty("jettra.shell.connections.dir");
            else System.setProperty("jettra.shell.connections.dir", prevConnDir);
            if (prevConnProps == null) System.clearProperty("jettra.shell.connections.file");
            else System.setProperty("jettra.shell.connections.file", prevConnProps);
            if (prevConnFile == null) System.clearProperty("jettra.connection.config.file");
            else System.setProperty("jettra.connection.config.file", prevConnFile);
            if (prevShellCfg == null) System.clearProperty("jettra.shell.config.file");
            else System.setProperty("jettra.shell.config.file", prevShellCfg);
            if (prevStateDir == null) System.clearProperty("jettra.cluster_state_config_dir");
            else System.setProperty("jettra.cluster_state_config_dir", prevStateDir);
            if (prevClusterPath == null) System.clearProperty("cluster.config.path");
            else System.setProperty("cluster.config.path", prevClusterPath);
            deleteDir(tmp);
        }
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g2, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", r2, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g3, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", r3, 2000));
    }

    @Test
    @DisplayName("RF-75: CONNECT a conexión lee cluster-state.config (PRIMARY -> SECONDARY), sincroniza PRIMARY y bloquea operaciones BD si ningún nodo responde")
    public void testConnectCommandPerConnectionFallbackAndDatabaseBlockRF75() throws Exception {
        Path tmp = Files.createTempDirectory("jettra_rf75_connect_");
        Path connDir = tmp.resolve("conecction");
        Path connPropsFile = tmp.resolve("connections.properties");
        Path connCfgFile = tmp.resolve(JettraConnectionConfigManager.CONNECTION_CONFIG_FILENAME);
        Path shellMp = tmp.resolve("shell-mp.properties");
        Path shellState = tmp.resolve("shell-state");
        Path seedLive = tmp.resolve("live-cluster.config");
        Path stateLive = tmp.resolve("state-live");

        String prevConnDir = System.getProperty("jettra.shell.connections.dir");
        String prevConnProps = System.getProperty("jettra.shell.connections.file");
        String prevConnFile = System.getProperty("jettra.connection.config.file");
        String prevShellCfg = System.getProperty("jettra.shell.config.file");
        String prevStateDir = System.getProperty("jettra.cluster_state_config_dir");
        String prevClusterPath = System.getProperty("cluster.config.path");

        int gDead1 = freePort();
        int gDead2 = freePort();
        int g2 = freePort(), r2 = freePort();
        int g3 = freePort(), r3 = freePort();
        int gOffPrimary = freePort();
        int gOffSec = freePort();

        Files.writeString(shellMp,
                "app.title=JettraStore Shell\n"
                        + "jettra.cluster_state_config_dir=" + shellState.toAbsolutePath() + "\n"
                        + "cluster.ip.nodes=127.0.0.1:" + gDead1 + "\n",
                StandardCharsets.UTF_8);

        String liveSeed = "cluster.name=cluster-rf75-live\n"
                + "cluster.node.1.id=node-02\ncluster.node.1.role=PRIMARY\ncluster.node.1.ip=127.0.0.1\ncluster.node.1.grpc.port=" + g2 + "\ncluster.node.1.rest.port=" + r2 + "\n"
                + "cluster.node.2.id=node-03\ncluster.node.2.role=SECONDARY\ncluster.node.2.ip=127.0.0.1\ncluster.node.2.grpc.port=" + g3 + "\ncluster.node.2.rest.port=" + r3 + "\n";
        Files.writeString(seedLive, liveSeed, StandardCharsets.UTF_8);

        JettraStoreServer n2 = null;
        JettraStoreServer n3 = null;
        try {
            System.clearProperty("cluster.config.path");
            System.setProperty("jettra.shell.connections.dir", connDir.toAbsolutePath().toString());
            System.setProperty("jettra.shell.connections.file", connPropsFile.toAbsolutePath().toString());
            System.setProperty("jettra.connection.config.file", connCfgFile.toAbsolutePath().toString());
            System.setProperty("jettra.shell.config.file", shellMp.toAbsolutePath().toString());
            System.setProperty("jettra.cluster_state_config_dir", shellState.toAbsolutePath().toString());

            Properties liveProps = new Properties();
            try (var in = Files.newInputStream(seedLive)) { liveProps.load(in); }
            n2 = new JettraStoreServer(new JettraStoreConfig(nodeProps("node-02", "PRIMARY", g2, r2, tmp.resolve("d2"), stateLive.resolve("n2")), liveProps, new Properties()));
            n2.setClusterStateFilePath(stateLive.resolve("n2").resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME));
            n2.setClusterConfigFilePath(seedLive);
            n2.start();

            n3 = new JettraStoreServer(new JettraStoreConfig(nodeProps("node-03", "SECONDARY", g3, r3, tmp.resolve("d3"), stateLive.resolve("n3")), liveProps, new Properties()));
            n3.setClusterStateFilePath(stateLive.resolve("n3").resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME));
            n3.setClusterConfigFilePath(seedLive);
            n3.start();

            try (JettraStoreShellApp shell = new JettraStoreShellApp(false)) {
                // 1. Crear conexiones: conection-01 con PRIMARY caído, primer SECONDARY caído y segundo SECONDARY vivo (g3);
                //    y conection-02 con todos sus nodos caídos
                shell.executeCommand("SAVE CONNECTION conection-01 127.0.0.1:" + gDead1 + ",127.0.0.1:" + gDead2 + ",127.0.0.1:" + g3 + " admin");
                shell.executeCommand("SAVE CONNECTION conection-02 127.0.0.1:" + gOffPrimary + ",127.0.0.1:" + gOffSec + " admin");

                Path c1File = connDir.resolve("conection-01").resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME);
                Path c2File = connDir.resolve("conection-02").resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME);
                JettraAssert.assertTrue(Files.exists(c1File) && Files.exists(c2File));

                // 2. Conectar mediante comando `connect conection-01`: intenta PRIMARY (gDead1), pasa a SECONDARY1 (gDead2),
                //    conecta en SECONDARY2 (g3), resuelve PRIMARY real (g2) y descarga cluster-state.config actualizado en conecction/conection-01/
                String connectOk = shell.executeCommand("connect conection-01");
                JettraAssert.assertTrue(connectOk.contains("[CONNECTED]") && connectOk.contains("127.0.0.1:" + g2),
                        "connect conection-01 debe resolver PRIMARY activo g2 vía fallback secuencial: " + connectOk);
                String c1Synced = Files.readString(c1File, StandardCharsets.UTF_8);
                JettraAssert.assertTrue(c1Synced.contains("node-02") && c1Synced.contains("node-03"),
                        "connect conection-01 debe actualizar conecction/conection-01/cluster-state.config desde PRIMARY:\n" + c1Synced);
                JettraAssert.assertFalse(c1Synced.contains(String.valueOf(gDead1)),
                        "cluster-state.config actualizado del PRIMARY debe reemplazar la semilla obsoleta");

                // Autenticar y verificar operación normal de bases de datos sobre conection-01
                String loginOk = shell.executeCommand("login admin admin-jettra");
                JettraAssert.assertTrue(loginOk.contains("[AUTH SUCCESS]"), "Login debe completar: " + loginOk);
                String createDb = shell.executeCommand("CREATE DATABASE rf75_db");
                JettraAssert.assertTrue(createDb.contains("[SUCCESS]") || createDb.contains("creada") || createDb.contains("rf75_db"),
                        "Debe permitir crear BD cuando el clúster está conectado: " + createDb);

                // 3. Conectar a conection-02 (ningún nodo responde): debe enviar error y bloquear acciones sobre BD
                String connectFail = shell.executeCommand("connect conection-02");
                JettraAssert.assertTrue(connectFail.contains("[ERROR]") && connectFail.contains("No hay conexión al clúster 'conection-02'"),
                        "Debe reportar sin conexión al clúster conection-02: " + connectFail);

                String blockedShow = shell.executeCommand("SHOW DATABASES");
                JettraAssert.assertTrue(blockedShow.contains("No hay conexión al clúster 'conection-02'")
                        || blockedShow.equals(JettraStoreShellApp.NO_ACTIVE_NODES_ERROR),
                        "SHOW DATABASES debe bloquearse cuando ningún nodo del clúster está conectado: " + blockedShow);
                String blockedCreate = shell.executeCommand("CREATE DATABASE blocked_rf75_db");
                JettraAssert.assertTrue(blockedCreate.contains("No hay conexión al clúster 'conection-02'")
                        || blockedCreate.equals(JettraStoreShellApp.NO_ACTIVE_NODES_ERROR),
                        "CREATE DATABASE debe bloquearse sin conexión al clúster: " + blockedCreate);
                String blockedUse = shell.executeCommand("USE rf75_db");
                JettraAssert.assertTrue(blockedUse.contains("No hay conexión al clúster 'conection-02'")
                        || blockedUse.equals(JettraStoreShellApp.NO_ACTIVE_NODES_ERROR),
                        "USE debe bloquearse sin conexión al clúster: " + blockedUse);

                // 4. Reconectar con `connect conection-01` -> reactiva operaciones sobre BD con la sesión vigente
                String reconnectOk = shell.executeCommand("connect conection-01");
                JettraAssert.assertTrue(reconnectOk.contains("[CONNECTED]"), "Debe reconectar a conection-01: " + reconnectOk);
                String showOk = shell.executeCommand("SHOW DATABASES");
                JettraAssert.assertTrue(showOk.contains("rf75_db"), "Tras reconectar debe listar rf75_db: " + showOk);
            }
        } finally {
            if (n3 != null) try { n3.stop(); } catch (Exception ignored) {}
            if (n2 != null) try { n2.stop(); } catch (Exception ignored) {}
            if (prevConnDir == null) System.clearProperty("jettra.shell.connections.dir");
            else System.setProperty("jettra.shell.connections.dir", prevConnDir);
            if (prevConnProps == null) System.clearProperty("jettra.shell.connections.file");
            else System.setProperty("jettra.shell.connections.file", prevConnProps);
            if (prevConnFile == null) System.clearProperty("jettra.connection.config.file");
            else System.setProperty("jettra.connection.config.file", prevConnFile);
            if (prevShellCfg == null) System.clearProperty("jettra.shell.config.file");
            else System.setProperty("jettra.shell.config.file", prevShellCfg);
            if (prevStateDir == null) System.clearProperty("jettra.cluster_state_config_dir");
            else System.setProperty("jettra.cluster_state_config_dir", prevStateDir);
            if (prevClusterPath == null) System.clearProperty("cluster.config.path");
            else System.setProperty("cluster.config.path", prevClusterPath);
            deleteDir(tmp);
        }
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g2, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", r2, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g3, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", r3, 2000));
    }

    @Test
    @DisplayName("RF-76: Conexión existente en connection/<nombre>/cluster-state.config, fallback PRIMARY->SECONDARY y bloqueo SHOW NODES/apps sin nodos")
    public void testExistingConnectionFolderShowNodesAndApplicationsBlockedRF76() throws Exception {
        Path tmp = Files.createTempDirectory("jettra_rf76_shell_");
        Path connDir = tmp.resolve("connection");
        Path connPropsFile = tmp.resolve("connections.properties");
        Path connCfgFile = tmp.resolve(JettraConnectionConfigManager.CONNECTION_CONFIG_FILENAME);
        Path shellMp = tmp.resolve("shell-mp.properties");
        Path shellState = tmp.resolve("shell-state");
        Path seedLive = tmp.resolve("live-cluster.config");
        Path stateLive = tmp.resolve("state-live");

        String prevConnDir = System.getProperty("jettra.shell.connections.dir");
        String prevConnProps = System.getProperty("jettra.shell.connections.file");
        String prevConnFile = System.getProperty("jettra.connection.config.file");
        String prevShellCfg = System.getProperty("jettra.shell.config.file");
        String prevStateDir = System.getProperty("jettra.cluster_state_config_dir");
        String prevClusterPath = System.getProperty("cluster.config.path");

        int gDeadPrimary = freePort();
        int gDeadSec = freePort();
        int g2 = freePort(), r2 = freePort();
        int g3 = freePort(), r3 = freePort();
        int gOff1 = freePort();

        Files.writeString(shellMp,
                "app.title=JettraStore Shell\n"
                        + "jettra.cluster_state_config_dir=" + shellState.toAbsolutePath() + "\n"
                        + "cluster.ip.nodes=127.0.0.1:" + gDeadPrimary + "\n",
                StandardCharsets.UTF_8);

        String liveSeed = "cluster.name=cluster-rf76\n"
                + "cluster.node.1.id=node-02\ncluster.node.1.role=PRIMARY\ncluster.node.1.ip=127.0.0.1\ncluster.node.1.grpc.port=" + g2 + "\ncluster.node.1.rest.port=" + r2 + "\n"
                + "cluster.node.2.id=node-03\ncluster.node.2.role=SECONDARY\ncluster.node.2.ip=127.0.0.1\ncluster.node.2.grpc.port=" + g3 + "\ncluster.node.2.rest.port=" + r3 + "\n";
        Files.writeString(seedLive, liveSeed, StandardCharsets.UTF_8);

        JettraStoreServer n2 = null;
        JettraStoreServer n3 = null;
        try {
            System.clearProperty("cluster.config.path");
            System.setProperty("jettra.shell.connections.dir", connDir.toAbsolutePath().toString());
            System.setProperty("jettra.shell.connections.file", connPropsFile.toAbsolutePath().toString());
            System.setProperty("jettra.connection.config.file", connCfgFile.toAbsolutePath().toString());
            System.setProperty("jettra.shell.config.file", shellMp.toAbsolutePath().toString());
            System.setProperty("jettra.cluster_state_config_dir", shellState.toAbsolutePath().toString());

            Properties liveProps = new Properties();
            try (var in = Files.newInputStream(seedLive)) { liveProps.load(in); }
            n2 = new JettraStoreServer(new JettraStoreConfig(nodeProps("node-02", "PRIMARY", g2, r2, tmp.resolve("d2"), stateLive.resolve("n2")), liveProps, new Properties()));
            n2.setClusterStateFilePath(stateLive.resolve("n2").resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME));
            n2.setClusterConfigFilePath(seedLive);
            n2.start();

            n3 = new JettraStoreServer(new JettraStoreConfig(nodeProps("node-03", "SECONDARY", g3, r3, tmp.resolve("d3"), stateLive.resolve("n3")), liveProps, new Properties()));
            n3.setClusterStateFilePath(stateLive.resolve("n3").resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME));
            n3.setClusterConfigFilePath(seedLive);
            n3.start();

            // Pre-crear carpetas existentes connection/<nombre>/cluster-state.config (sin haber hecho SAVE CONNECTION en esta sesión)
            Path existingLiveFile = JettraConnectionConfigManager.ensureConnectionClusterStateFile(
                    "prod-cluster",
                    java.util.List.of("127.0.0.1:" + gDeadPrimary, "127.0.0.1:" + gDeadSec, "127.0.0.1:" + g3),
                    connDir,
                    true);
            JettraConnectionConfigManager.ensureConnectionClusterStateFile(
                    "down-cluster",
                    java.util.List.of("127.0.0.1:" + gOff1),
                    connDir,
                    true);

            try (JettraStoreShellApp shell = new JettraStoreShellApp(false)) {
                // 1. Conectar a conexión existente con PRIMARY caído y 2do SECONDARY vivo (g3) -> descarga y reemplaza cluster-state.config del PRIMARY (g2)
                String connOut = shell.executeCommand("connect prod-cluster");
                JettraAssert.assertTrue(connOut.contains("[CONNECTED]") && connOut.contains("127.0.0.1:" + g2),
                        "Debe conectar resolviendo PRIMARY vía fallback SECONDARY: " + connOut);

                String replaced = Files.readString(existingLiveFile, StandardCharsets.UTF_8);
                JettraAssert.assertTrue(replaced.contains("node-02") && replaced.contains("node-03")
                        && !replaced.contains(String.valueOf(gDeadPrimary)),
                        "Debe reemplazar cluster-state.config con la topología viva del PRIMARY:\n" + replaced);

                JettraAssert.assertTrue(shell.executeCommand("login admin admin-jettra").contains("[AUTH SUCCESS]"));
                String showNodesLive = shell.executeCommand("show nodes");
                JettraAssert.assertTrue(showNodesLive.contains("node-02") && showNodesLive.contains("node-03"),
                        "show nodes debe mostrar los nodos activos:\n" + showNodesLive);

                // 2. Conectar a conexión sin nodos disponibles -> notifica, SHOW NODES NO muestra nodos y bloquea aplicaciones
                String downOut = shell.executeCommand("connect down-cluster");
                JettraAssert.assertTrue(downOut.contains("[ERROR]") && downOut.contains("No hay conexión al clúster 'down-cluster'"),
                        "Debe notificar sin conexión: " + downOut);

                String showNodesBlocked = shell.executeCommand("show nodes");
                JettraAssert.assertFalse(showNodesBlocked.contains("JETTRASTORE RAFT CLUSTER TOPOLOGY")
                        || showNodesBlocked.contains("node-01") || showNodesBlocked.contains("node-02"),
                        "SHOW NODES NO debe mostrar tabla ni nodos sin conexión al clúster:\n" + showNodesBlocked);
                JettraAssert.assertTrue(showNodesBlocked.contains("No hay conexión al clúster 'down-cluster'"),
                        "SHOW NODES debe notificar la falta de conexión:\n" + showNodesBlocked);

                String statusBlocked = shell.executeCommand("STATUS");
                JettraAssert.assertFalse(statusBlocked.contains("RAM (MEMORIA)"),
                        "STATUS no debe operar sin nodos disponibles:\n" + statusBlocked);
                String importBlocked = shell.executeCommand("IMPORT SELECT 1");
                JettraAssert.assertTrue(importBlocked.contains("No hay conexión al clúster 'down-cluster'"),
                        "Aplicaciones como IMPORT deben bloquearse sin nodos en el clúster:\n" + importBlocked);
                String dbBlocked = shell.executeCommand("SHOW DATABASES");
                JettraAssert.assertTrue(dbBlocked.contains("No hay conexión al clúster 'down-cluster'"),
                        "Operaciones de BD deben bloquearse sin nodos en el clúster:\n" + dbBlocked);

                // 3. Reconectar a prod-cluster y luego detener todos los nodos vivos -> SHOW NODES deja de mostrar nodos en tiempo real
                JettraAssert.assertTrue(shell.executeCommand("connect prod-cluster").contains("[CONNECTED]"));
                JettraAssert.assertTrue(shell.executeCommand("show nodes").contains("node-02"));

                n3.stop();
                n2.stop();
                String afterAllStopped = shell.executeCommand("show nodes");
                JettraAssert.assertFalse(afterAllStopped.contains("JETTRASTORE RAFT CLUSTER TOPOLOGY")
                        || afterAllStopped.contains("node-02") || afterAllStopped.contains("node-03"),
                        "Al detener todos los nodos del clúster, SHOW NODES NO debe mostrar nodos:\n" + afterAllStopped);
                JettraAssert.assertTrue(afterAllStopped.contains("No hay conexión al clúster"),
                        "Al detener todos los nodos debe notificar falta de nodos:\n" + afterAllStopped);
            }
        } finally {
            if (n3 != null) try { n3.stop(); } catch (Exception ignored) {}
            if (n2 != null) try { n2.stop(); } catch (Exception ignored) {}
            if (prevConnDir == null) System.clearProperty("jettra.shell.connections.dir");
            else System.setProperty("jettra.shell.connections.dir", prevConnDir);
            if (prevConnProps == null) System.clearProperty("jettra.shell.connections.file");
            else System.setProperty("jettra.shell.connections.file", prevConnProps);
            if (prevConnFile == null) System.clearProperty("jettra.connection.config.file");
            else System.setProperty("jettra.connection.config.file", prevConnFile);
            if (prevShellCfg == null) System.clearProperty("jettra.shell.config.file");
            else System.setProperty("jettra.shell.config.file", prevShellCfg);
            if (prevStateDir == null) System.clearProperty("jettra.cluster_state_config_dir");
            else System.setProperty("jettra.cluster_state_config_dir", prevStateDir);
            if (prevClusterPath == null) System.clearProperty("cluster.config.path");
            else System.setProperty("cluster.config.path", prevClusterPath);
            deleteDir(tmp);
        }
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g2, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", r2, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g3, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", r3, 2000));
    }

    @Test
    @DisplayName("RF-77: Volumen /connection conserva cluster-state.config tras reinicio y sincroniza con PRIMARY activo")
    public void testDockerVolumeRestartPreservesAndSyncsConnectionClusterStateRF77() throws Exception {
        Path tmp = Files.createTempDirectory("jettra_rf77_shell_vol_");
        Path volumeConnDir = tmp.resolve("connection");
        Path connPropsFile = tmp.resolve("connections.properties");
        Path connCfgFile = tmp.resolve(JettraConnectionConfigManager.CONNECTION_CONFIG_FILENAME);
        Path shellMp = tmp.resolve("shell-mp.properties");
        Path shellState = tmp.resolve("shell-state");
        Path seedLive = tmp.resolve("live-cluster.config");
        Path stateLive = tmp.resolve("state-live");

        String prevConnDir = System.getProperty("jettra.shell.connections.dir");
        String prevConnProps = System.getProperty("jettra.shell.connections.file");
        String prevConnFile = System.getProperty("jettra.connection.config.file");
        String prevShellCfg = System.getProperty("jettra.shell.config.file");
        String prevStateDir = System.getProperty("jettra.cluster_state_config_dir");
        String prevClusterPath = System.getProperty("cluster.config.path");

        int g1 = freePort(), r1 = freePort();
        int g2 = freePort(), r2 = freePort();
        int g3 = freePort(), r3 = freePort();

        Files.writeString(shellMp,
                "app.title=JettraStore Shell\n"
                        + "jettra.cluster_state_config_dir=" + shellState.toAbsolutePath() + "\n"
                        + "cluster.ip.nodes=127.0.0.1:" + g1 + "\n",
                StandardCharsets.UTF_8);

        String liveSeed = "cluster.name=cluster-rf77\n"
                + "cluster.node.1.id=node-01\ncluster.node.1.role=PRIMARY\ncluster.node.1.ip=127.0.0.1\ncluster.node.1.grpc.port=" + g1 + "\ncluster.node.1.rest.port=" + r1 + "\n"
                + "cluster.node.2.id=node-02\ncluster.node.2.role=SECONDARY\ncluster.node.2.ip=127.0.0.1\ncluster.node.2.grpc.port=" + g2 + "\ncluster.node.2.rest.port=" + r2 + "\n";
        Files.writeString(seedLive, liveSeed, StandardCharsets.UTF_8);

        JettraStoreServer n1 = null;
        JettraStoreServer n2 = null;
        try {
            System.clearProperty("cluster.config.path");
            System.setProperty("jettra.shell.connections.dir", volumeConnDir.toAbsolutePath().toString());
            System.setProperty("jettra.shell.connections.file", connPropsFile.toAbsolutePath().toString());
            System.setProperty("jettra.connection.config.file", connCfgFile.toAbsolutePath().toString());
            System.setProperty("jettra.shell.config.file", shellMp.toAbsolutePath().toString());
            System.setProperty("jettra.cluster_state_config_dir", shellState.toAbsolutePath().toString());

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

            // 1. Primera ejecución: guardar conexión persistida en volumen /connection/docker-prod/cluster-state.config
            Path dockerConnFile = volumeConnDir.resolve("docker-prod").resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME);
            try (JettraStoreShellApp shell1 = new JettraStoreShellApp(false)) {
                shell1.executeCommand("SAVE CONNECTION docker-prod 127.0.0.1:" + g1 + ",127.0.0.1:" + g2 + " admin");
                shell1.executeCommand("connect docker-prod");
                JettraAssert.assertTrue(Files.exists(dockerConnFile));
                JettraAssert.assertFalse(Files.readString(dockerConnFile, StandardCharsets.UTF_8).contains("node-03"));
            }

            // 2. Simular cambio en el PRIMARY mientras el contenedor estuvo detenido y eliminar connections.properties efímero
            Files.deleteIfExists(connPropsFile);
            try (var adminClient = io.jettra.driver.JettraClient.connect("127.0.0.1", g1, "admin", "admin-jettra")) {
                JettraAssert.assertTrue(adminClient.addClusterNode("node-03", "127.0.0.1", g3, r3, "SECONDARY"));
            }

            // 3. Reinicio del contenedor con volumen montado en /connection -> conserva archivo y lo actualiza desde PRIMARY
            try (JettraStoreShellApp shellRestarted = new JettraStoreShellApp(false)) {
                int synced = shellRestarted.syncPersistedConnectionsWithActivePrimaryOnStartup();
                JettraAssert.assertTrue(synced >= 1, "Debe sincronizar conexiones persistidas en volumen tras reinicio");
                String updatedContent = Files.readString(dockerConnFile, StandardCharsets.UTF_8);
                JettraAssert.assertTrue(updatedContent.contains("node-01") && updatedContent.contains("node-03"),
                        "cluster-state.config en volumen debe actualizarse con PRIMARY tras reinicio:\n" + updatedContent);
                JettraAssert.assertTrue(shellRestarted.executeCommand("LIST CONNECTIONS").contains("docker-prod"),
                        "Debe conservar/redescubrir docker-prod desde /connection tras reinicio");
            }
        } finally {
            if (n2 != null) try { n2.stop(); } catch (Exception ignored) {}
            if (n1 != null) try { n1.stop(); } catch (Exception ignored) {}
            if (prevConnDir == null) System.clearProperty("jettra.shell.connections.dir");
            else System.setProperty("jettra.shell.connections.dir", prevConnDir);
            if (prevConnProps == null) System.clearProperty("jettra.shell.connections.file");
            else System.setProperty("jettra.shell.connections.file", prevConnProps);
            if (prevConnFile == null) System.clearProperty("jettra.connection.config.file");
            else System.setProperty("jettra.connection.config.file", prevConnFile);
            if (prevShellCfg == null) System.clearProperty("jettra.shell.config.file");
            else System.setProperty("jettra.shell.config.file", prevShellCfg);
            if (prevStateDir == null) System.clearProperty("jettra.cluster_state_config_dir");
            else System.setProperty("jettra.cluster_state_config_dir", prevStateDir);
            if (prevClusterPath == null) System.clearProperty("cluster.config.path");
            else System.setProperty("cluster.config.path", prevClusterPath);
            deleteDir(tmp);
        }
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g1, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", r1, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g2, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", r2, 2000));
    }
}
