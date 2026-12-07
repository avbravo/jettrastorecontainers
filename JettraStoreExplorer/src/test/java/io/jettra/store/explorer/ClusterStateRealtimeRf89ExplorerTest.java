package io.jettra.store.explorer;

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
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.Properties;

/**
 * Pruebas RF-89 para JettraStoreExplorer + clúster JettraStore:
 * - Explorer reacciona en tiempo real a añadir, editar, detener y remover nodos en el clúster.
 * - Recibe cluster-state.config del PRIMARY activo y lo almacena en connection/<nombre-conexion>/cluster-state.config
 *   sin sobrescribir el jettra.cluster_state_config_dir de otros nodos.
 */
public class ClusterStateRealtimeRf89ExplorerTest {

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

    private static Properties readProps(Path f) throws Exception {
        Properties p = new Properties();
        try (var is = Files.newInputStream(f)) {
            p.load(is);
        }
        return p;
    }

    private static boolean waitUntil(long timeoutMs, java.util.concurrent.Callable<Boolean> cond) throws Exception {
        long dl = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < dl) {
            try {
                if (Boolean.TRUE.equals(cond.call())) return true;
            } catch (Exception ignored) {}
            Thread.sleep(70);
        }
        try {
            return Boolean.TRUE.equals(cond.call());
        } catch (Exception ignored) {
            return false;
        }
    }

    private static void restoreProp(String key, String prev) {
        if (prev == null) System.clearProperty(key);
        else System.setProperty(key, prev);
    }

    private static void deleteTree(Path root) {
        if (root == null || !Files.exists(root)) return;
        try (var walk = Files.walk(root)) {
            walk.sorted(Comparator.reverseOrder()).forEach(p -> {
                try { Files.deleteIfExists(p); } catch (Exception ignored) {}
            });
        } catch (Exception ignored) {}
    }

    @Test
    @DisplayName("RF-89: Explorer reacciona en tiempo real a add/edit/stop/remove y guarda cluster-state.config en connection/<nombre>/cluster-state.config")
    public void testExplorerReactsRealtimeToAddEditStopRemoveAndStoresInConnectionDir() throws Exception {
        Path tmp = Files.createTempDirectory("jettra_rf89_explorer_");
        int g1 = freePort(), r1 = freePort();
        int g2 = freePort(), r2 = freePort();
        int g3 = freePort(), r3 = freePort();
        int r3Edited = freePort();

        String prevConnDir = System.getProperty("jettra.explorer.connections.dir");
        String prevConnFile = System.getProperty("jettra.explorer.connections.file");
        String prevNodesFile = System.getProperty("jettra.explorer.cluster.nodes.file");
        String prevConnCfg = System.getProperty("jettra.connection.config.file");
        String prevStateDir = System.getProperty("jettra.cluster_state_config_dir");
        String prevClusterCfg = System.getProperty("cluster.config.path");

        JettraStoreServer n1 = null, n2 = null, n3 = null;
        JettraStorePlugin plugin = JettraStorePlugin.getInstance();
        var originalNodes = new java.util.ArrayList<>(plugin.getServerNodes());
        try {
            Path stateDir1 = tmp.resolve("node01/state");
            Path stateDir2 = tmp.resolve("node02/state");
            Path stateDir3 = tmp.resolve("node03/state");
            Path sentinelGlobalStateDir = tmp.resolve("unrelated-node-state");
            Files.createDirectories(sentinelGlobalStateDir);
            Path sentinelFile = sentinelGlobalStateDir.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME);
            String sentinelContent = "# sentinel-other-node\ncluster.name=sentinel\ncluster.node.1.id=other-01\ncluster.node.1.role=PRIMARY\ncluster.node.1.ip=127.0.0.1\ncluster.node.1.grpc.port=59992\ncluster.node.1.rest.port=60992\n";
            Files.writeString(sentinelFile, sentinelContent, StandardCharsets.UTF_8);

            Path mp1 = tmp.resolve("node01/config/microprofile-config.properties");
            Path mp2 = tmp.resolve("node02/config/microprofile-config.properties");
            Path mp3 = tmp.resolve("node03/config/microprofile-config.properties");
            Files.createDirectories(mp1.getParent());
            Files.createDirectories(mp2.getParent());
            Files.createDirectories(mp3.getParent());

            Files.writeString(mp1, String.format("""
                    cluster.node.id=node-01
                    cluster.node.role=PRIMARY
                    cluster.node.ip=127.0.0.1
                    cluster.node.grpc.port=%d
                    cluster.node.rest.port=%d
                    cluster.multinode.active=on
                    jettra.storage.path=%s
                    jettra.cluster_state_config_dir=%s
                    jettra.storage.mode=JVM_RAM
                    jettrapolice.active=false
                    """, g1, r1, tmp.resolve("node01/data"), stateDir1), StandardCharsets.UTF_8);

            Files.writeString(mp2, String.format("""
                    cluster.node.id=node-02
                    cluster.node.role=SECONDARY
                    cluster.node.ip=127.0.0.1
                    cluster.node.grpc.port=%d
                    cluster.node.rest.port=%d
                    cluster.multinode.active=on
                    jettra.cluster.peers=node-01:127.0.0.1:%d
                    jettra.storage.path=%s
                    jettra.cluster_state_config_dir=%s
                    jettra.storage.mode=JVM_RAM
                    jettrapolice.active=false
                    """, g2, r2, g1, tmp.resolve("node02/data"), stateDir2), StandardCharsets.UTF_8);

            Files.writeString(mp3, String.format("""
                    cluster.node.id=node-03
                    cluster.node.role=SECONDARY
                    cluster.node.ip=127.0.0.1
                    cluster.node.grpc.port=%d
                    cluster.node.rest.port=%d
                    cluster.multinode.active=on
                    jettra.storage.path=%s
                    jettra.cluster_state_config_dir=%s
                    jettra.storage.mode=JVM_RAM
                    jettrapolice.active=false
                    """, g3, r3, tmp.resolve("node03/data"), stateDir3), StandardCharsets.UTF_8);

            System.clearProperty("jettra.cluster_state_config_dir");
            System.clearProperty("cluster.config.path");

            n1 = new JettraStoreServer(new JettraStoreConfig(JettraConfigValidator.loadProperties(mp1)));
            n1.start();
            n2 = new JettraStoreServer(new JettraStoreConfig(JettraConfigValidator.loadProperties(mp2)));
            n2.start();
            n3 = new JettraStoreServer(new JettraStoreConfig(JettraConfigValidator.loadProperties(mp3)));
            n3.start();

            Path connectionsRoot = tmp.resolve("connection");
            System.setProperty("jettra.explorer.connections.dir", connectionsRoot.toAbsolutePath().toString());
            System.setProperty("jettra.explorer.connections.file", tmp.resolve("connections.json").toAbsolutePath().toString());
            System.setProperty("jettra.explorer.cluster.nodes.file", tmp.resolve("cluster_nodes.json").toAbsolutePath().toString());
            System.setProperty("jettra.connection.config.file", tmp.resolve("conecction.config").toAbsolutePath().toString());
            System.setProperty("jettra.cluster_state_config_dir", sentinelGlobalStateDir.toAbsolutePath().toString());

            Path sf1 = stateDir1.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME);
            byte[] primaryBytesBeforeExplorerConnect = Files.readAllBytes(sf1);

            plugin.reloadRuntimeConfiguration();
            ConnectionProfile prof = new ConnectionProfile(
                    "cluster-exp", "Cluster Explorer RF-89", "tcp://127.0.0.1:" + g1, "admin", "admin-jettra", true);
            plugin.saveOrUpdateProfile(prof);
            JettraAssert.assertTrue(plugin.connectAndSyncClusterOnLogin("cluster-exp"),
                    "Explorer debe conectar y sincronizar cluster-state.config inicial del PRIMARY");

            Path expConnStateFile = connectionsRoot.resolve("cluster-exp").resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME);
            JettraAssert.assertTrue(Files.exists(expConnStateFile),
                    "Explorer debe crear connection/cluster-exp/cluster-state.config");
            JettraAssert.assertTrue(java.util.Arrays.equals(primaryBytesBeforeExplorerConnect, Files.readAllBytes(sf1)),
                    "Conectar JettraStoreExplorer NO debe alterar cluster-state.config del clúster en el PRIMARY");
            JettraAssert.assertTrue(java.util.Arrays.equals(primaryBytesBeforeExplorerConnect, Files.readAllBytes(expConnStateFile)),
                    "Explorer debe recibir el archivo exacto cluster-state.config del clúster");

            // 1. AÑADIR node-03 en PRIMARY -> Explorer reacciona en tiempo real (SSE) y actualiza connection/cluster-exp/cluster-state.config
            n1.addClusterNode("node-03", "SECONDARY", "127.0.0.1", g3, r3);
            JettraAssert.assertTrue(waitUntil(4000, () ->
                    plugin.getNodeById("node-03") != null
                    && JettraConfigValidator.findNodeInCluster(JettraConfigValidator.parseExplicitClusterNodes(readProps(expConnStateFile)), "node-03") != null),
                    "Explorer debe reflejar en tiempo real la incorporación de node-03 en memoria y en connection/cluster-exp/cluster-state.config");

            // 2. EDITAR node-03 en PRIMARY -> Explorer recibe nuevo restPort en tiempo real
            n1.editClusterNode("node-03", "SECONDARY", "127.0.0.1", g3, r3Edited, "RUNNING");
            JettraAssert.assertTrue(waitUntil(4000, () -> {
                var nInfo = plugin.getNodeById("node-03");
                var fInfo = JettraConfigValidator.findNodeInCluster(JettraConfigValidator.parseExplicitClusterNodes(readProps(expConnStateFile)), "node-03");
                return nInfo != null && nInfo.getRestPort() == r3Edited
                        && fInfo != null && fInfo.restPort() == r3Edited;
            }), "Explorer debe reflejar en tiempo real la edición de node-03 en memoria y en connection/cluster-exp/cluster-state.config");

            // 3. DETENER node-03 en PRIMARY -> Explorer refleja STOPPED en tiempo real
            n1.stopClusterNode("node-03");
            JettraAssert.assertTrue(waitUntil(4000, () -> {
                var nInfo = plugin.getNodeById("node-03");
                String st = JettraConfigValidator.parseClusterNodeStatuses(readProps(expConnStateFile)).get("node-03");
                return nInfo != null && !nInfo.isOnline() && "STOPPED".equalsIgnoreCase(st);
            }), "Explorer debe reflejar en tiempo real la detención (STOPPED) de node-03 en memoria y en connection/cluster-exp/cluster-state.config");

            // 4. REMOVER node-03 en PRIMARY -> Explorer remueve node-03 en tiempo real
            n1.removeClusterNode("node-03");
            JettraAssert.assertTrue(waitUntil(4000, () ->
                    plugin.getNodeById("node-03") == null
                    && JettraConfigValidator.findNodeInCluster(JettraConfigValidator.parseExplicitClusterNodes(readProps(expConnStateFile)), "node-03") == null),
                    "Explorer debe reflejar en tiempo real la remoción de node-03 en memoria y en connection/cluster-exp/cluster-state.config");

            // 5. Verificar que Explorer NO corrompió el jettra.cluster_state_config_dir global de otro nodo
            JettraAssert.assertEquals(sentinelContent, Files.readString(sentinelFile, StandardCharsets.UTF_8),
                    "Explorer con conexión activa no debe sobrescribir jettra.cluster_state_config_dir de otros nodos");

            // 6. Verificar que Explorer reemplazó cluster-state.config en el lugar sin crear copias secuenciales (.1, .2, ...)
            try (var connFiles = Files.list(expConnStateFile.getParent())) {
                java.util.List<String> backupFiles = connFiles
                        .map(p -> p.getFileName().toString())
                        .filter(name -> name.startsWith(JettraConfigValidator.CLUSTER_STATE_FILENAME + "."))
                        .toList();
                JettraAssert.assertTrue(backupFiles.isEmpty(),
                        "Explorer no debe crear copias secuenciales en la carpeta de conexión, encontrados: " + backupFiles);
            }

            // 7. Regresión: si en memoria todos los nodos quedaran marcados como SECONDARY,
            //    reconcilePrimaryLeadership() + syncTopologyFromPrimaryIfChanged(true) deben restaurar el PRIMARY real.
            for (var n : plugin.getServerNodes()) {
                n.setRole("SECONDARY");
                n.setRaftState("FOLLOWER");
            }
            plugin.reconcilePrimaryLeadership();
            plugin.syncTopologyFromPrimaryIfChanged(true);
            var recoveredPrimary = plugin.getPrimaryNode();
            JettraAssert.assertTrue(recoveredPrimary != null && "node-01".equalsIgnoreCase(recoveredPrimary.getId()),
                    "Explorer nunca debe quedarse con todos los nodos como SECONDARY cuando existe un PRIMARY activo (esperado node-01, obtenido: "
                            + (recoveredPrimary != null ? recoveredPrimary.getId() : "null") + ")");
        } finally {
            plugin.stopRemoteClusterLiveEventSubscription();
            if (n3 != null) try { n3.stop(); } catch (Exception ignored) {}
            if (n2 != null) try { n2.stop(); } catch (Exception ignored) {}
            if (n1 != null) try { n1.stop(); } catch (Exception ignored) {}
            restoreProp("jettra.explorer.connections.dir", prevConnDir);
            restoreProp("jettra.explorer.connections.file", prevConnFile);
            restoreProp("jettra.explorer.cluster.nodes.file", prevNodesFile);
            restoreProp("jettra.connection.config.file", prevConnCfg);
            restoreProp("jettra.cluster_state_config_dir", prevStateDir);
            restoreProp("cluster.config.path", prevClusterCfg);
            plugin.reloadRuntimeConfiguration();
            plugin.restoreServerNodes(originalNodes);
            deleteTree(tmp);
        }
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g1, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g2, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g3, 2000));
    }

    @Test
    @DisplayName("Al agregar una nueva conexión en Explorer, se conecta exclusivamente al IP:puerto de ese clúster y descarga su cluster-state.config sin usar el de otro clúster")
    public void testAddNewConnectionFetchesOwnClusterStateOnly() throws Exception {
        JettraStorePlugin plugin = JettraStorePlugin.getInstance();
        var originalNodes = new java.util.ArrayList<>(plugin.getServerNodes());

        String prevConnDir = System.getProperty("jettra.explorer.connections.dir");
        String prevConnFile = System.getProperty("jettra.explorer.connections.file");
        String prevNodesFile = System.getProperty("jettra.explorer.cluster.nodes.file");
        String prevConnCfg = System.getProperty("jettra.connection.config.file");
        String prevStateDir = System.getProperty("jettra.cluster_state_config_dir");
        String prevClusterCfg = System.getProperty("cluster.config.path");

        Path tmp = Files.createTempDirectory("jettra_exp_new_conn_isolation_");
        int ga1 = freePort(), ra1 = freePort();
        int ga2 = freePort(), ra2 = freePort();
        int gb1 = freePort(), rb1 = freePort();
        int gb2 = freePort(), rb2 = freePort();
        int deadPort = freePort();

        JettraStoreServer a1 = null, b1 = null;
        try {
            Path stateA = tmp.resolve("clusterA/state");
            Path stateB = tmp.resolve("clusterB/state");
            Files.createDirectories(stateA);
            Files.createDirectories(stateB);

            Path seedA = tmp.resolve("clusterA/cluster.config");
            Files.writeString(seedA, String.format("""
                    cluster.name=cluster-alpha
                    cluster.node.1.id=alpha-01
                    cluster.node.1.role=PRIMARY
                    cluster.node.1.ip=127.0.0.1
                    cluster.node.1.grpc.port=%d
                    cluster.node.1.rest.port=%d
                    cluster.node.2.id=alpha-02
                    cluster.node.2.role=SECONDARY
                    cluster.node.2.ip=127.0.0.1
                    cluster.node.2.grpc.port=%d
                    cluster.node.2.rest.port=%d
                    """, ga1, ra1, ga2, ra2), StandardCharsets.UTF_8);

            Path seedB = tmp.resolve("clusterB/cluster.config");
            Files.writeString(seedB, String.format("""
                    cluster.name=cluster-beta
                    cluster.node.1.id=beta-01
                    cluster.node.1.role=PRIMARY
                    cluster.node.1.ip=127.0.0.1
                    cluster.node.1.grpc.port=%d
                    cluster.node.1.rest.port=%d
                    cluster.node.2.id=beta-02
                    cluster.node.2.role=SECONDARY
                    cluster.node.2.ip=127.0.0.1
                    cluster.node.2.grpc.port=%d
                    cluster.node.2.rest.port=%d
                    """, gb1, rb1, gb2, rb2), StandardCharsets.UTF_8);

            Path mpA = tmp.resolve("clusterA/microprofile-config.properties");
            Files.writeString(mpA, String.format("""
                    cluster.node.id=alpha-01
                    cluster.node.role=PRIMARY
                    cluster.node.ip=127.0.0.1
                    cluster.node.grpc.port=%d
                    cluster.node.rest.port=%d
                    cluster.multinode.active=on
                    jettra.storage.path=%s
                    jettra.cluster_state_config_dir=%s
                    jettra.storage.mode=JVM_RAM
                    jettrapolice.active=false
                    """, ga1, ra1, tmp.resolve("clusterA/data"), stateA), StandardCharsets.UTF_8);

            Path mpB = tmp.resolve("clusterB/microprofile-config.properties");
            Files.writeString(mpB, String.format("""
                    cluster.node.id=beta-01
                    cluster.node.role=PRIMARY
                    cluster.node.ip=127.0.0.1
                    cluster.node.grpc.port=%d
                    cluster.node.rest.port=%d
                    cluster.multinode.active=on
                    jettra.storage.path=%s
                    jettra.cluster_state_config_dir=%s
                    jettra.storage.mode=JVM_RAM
                    jettrapolice.active=false
                    """, gb1, rb1, tmp.resolve("clusterB/data"), stateB), StandardCharsets.UTF_8);

            System.clearProperty("jettra.cluster_state_config_dir");
            System.clearProperty("cluster.config.path");

            Properties stA = JettraConfigValidator.seedOrLoadClusterState(
                    stateA.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME), seedA);
            Properties stB = JettraConfigValidator.seedOrLoadClusterState(
                    stateB.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME), seedB);

            a1 = new JettraStoreServer(new JettraStoreConfig(JettraConfigValidator.loadProperties(mpA), stA, new Properties()));
            a1.start();
            b1 = new JettraStoreServer(new JettraStoreConfig(JettraConfigValidator.loadProperties(mpB), stB, new Properties()));
            b1.start();

            Path connectionsRoot = tmp.resolve("connection");
            System.setProperty("jettra.explorer.connections.dir", connectionsRoot.toAbsolutePath().toString());
            System.setProperty("jettra.explorer.connections.file", tmp.resolve("connections.json").toAbsolutePath().toString());
            System.setProperty("jettra.explorer.cluster.nodes.file", tmp.resolve("cluster_nodes.json").toAbsolutePath().toString());
            System.setProperty("jettra.connection.config.file", tmp.resolve("conecction.config").toAbsolutePath().toString());
            plugin.reloadRuntimeConfiguration();

            // 1. Conectar al Clúster Alpha y dejarlo activo
            plugin.saveOrUpdateProfile(new ConnectionProfile(
                    "conn-alpha", "Cluster Alpha", "tcp://127.0.0.1:" + ga1, "admin", "admin-jettra", true));
            JettraAssert.assertTrue(plugin.connectAndSyncClusterOnLogin("conn-alpha"),
                    "Debe conectar al Clúster Alpha");
            Path alphaState = connectionsRoot.resolve("conn-alpha").resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME);
            String alphaContent = Files.readString(alphaState, StandardCharsets.UTF_8);
            JettraAssert.assertTrue(alphaContent.contains("alpha-01") && alphaContent.contains("alpha-02"),
                    "conn-alpha debe contener nodos del Clúster Alpha");

            // 2. Agregar nueva conexión apuntando al IP:puerto del Clúster Beta (estando Alpha activo):
            //    debe conectarse inmediatamente a Beta y guardar el cluster-state.config de Beta (NO el de Alpha)
            plugin.saveOrUpdateProfile(new ConnectionProfile(
                    "conn-beta", "Cluster Beta", "tcp://127.0.0.1:" + gb1, "admin", "admin-jettra", false));
            Path betaState = connectionsRoot.resolve("conn-beta").resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME);
            JettraAssert.assertTrue(Files.exists(betaState),
                    "Debe crearse /connection/conn-beta/cluster-state.config");
            String betaContent = Files.readString(betaState, StandardCharsets.UTF_8);
            JettraAssert.assertTrue(betaContent.contains("beta-01") && betaContent.contains("beta-02"),
                    "Al agregar conn-beta debe descargar cluster-state.config real de Beta: " + betaContent);
            JettraAssert.assertFalse(betaContent.contains("alpha-01") || betaContent.contains("alpha-02"),
                    "conn-beta NO debe heredar nodos del Clúster Alpha: " + betaContent);

            // 3. Agregar nueva conexión apuntando a un IP:puerto inalcanzable:
            //    NO debe copiar el cluster-state.config de Alpha ni de Beta
            plugin.saveOrUpdateProfile(new ConnectionProfile(
                    "conn-offline", "Cluster Offline", "tcp://127.0.0.1:" + deadPort, "admin", "admin-jettra", false));
            Path offlineState = connectionsRoot.resolve("conn-offline").resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME);
            JettraAssert.assertTrue(Files.exists(offlineState),
                    "Debe crearse /connection/conn-offline/cluster-state.config");
            String offlineContent = Files.readString(offlineState, StandardCharsets.UTF_8);
            JettraAssert.assertTrue(offlineContent.contains(String.valueOf(deadPort)),
                    "conn-offline debe contener únicamente su IP:puerto configurado");
            JettraAssert.assertFalse(offlineContent.contains("alpha-01") || offlineContent.contains("beta-01"),
                    "conn-offline NO debe usar el cluster-state.config de otro clúster: " + offlineContent);
        } finally {
            plugin.stopRemoteClusterLiveEventSubscription();
            if (b1 != null) try { b1.stop(); } catch (Exception ignored) {}
            if (a1 != null) try { a1.stop(); } catch (Exception ignored) {}
            restoreProp("jettra.explorer.connections.dir", prevConnDir);
            restoreProp("jettra.explorer.connections.file", prevConnFile);
            restoreProp("jettra.explorer.cluster.nodes.file", prevNodesFile);
            restoreProp("jettra.connection.config.file", prevConnCfg);
            restoreProp("jettra.cluster_state_config_dir", prevStateDir);
            restoreProp("cluster.config.path", prevClusterCfg);
            plugin.reloadRuntimeConfiguration();
            plugin.restoreServerNodes(originalNodes);
            deleteTree(tmp);
        }
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", ga1, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", gb1, 2000));
    }
}
