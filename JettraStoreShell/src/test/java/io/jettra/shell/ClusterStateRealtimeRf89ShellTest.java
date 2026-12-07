package io.jettra.shell;

import io.jettra.store.JettraStoreServer;
import io.jettra.store.cluster.ClusterNode;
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
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Properties;

/**
 * Pruebas RF-89 para JettraStoreShell + clúster JettraStore:
 * - Cada nodo guarda su cluster-state.config en su propio jettra.cluster_state_config_dir (leído desde config/microprofile-config.properties).
 * - Al añadirse un nodo al clúster lee cluster-state.config del PRIMARY activo y lo guarda en su jettra.cluster_state_config_dir.
 * - JettraStoreShell reacciona en tiempo real a añadir, editar, detener y remover nodos en el clúster,
 *   recibiendo cluster-state.config del PRIMARY y almacenándolo en connection/<nombre-conexion>/cluster-state.config
 *   sin sobrescribir el jettra.cluster_state_config_dir de otros nodos.
 */
public class ClusterStateRealtimeRf89ShellTest {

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
    @DisplayName("RF-89: Shell reacciona en tiempo real a add/edit/stop/remove del clúster y almacena cluster-state.config en connection/<nombre>/cluster-state.config")
    public void testShellReactsRealtimeToAddEditStopRemoveAndStoresInConnectionDir() throws Exception {
        Path tmp = Files.createTempDirectory("jettra_rf89_shell_");
        int g1 = freePort(), r1 = freePort();
        int g2 = freePort(), r2 = freePort();
        int g3 = freePort(), r3 = freePort();
        int r3Edited = freePort();

        String prevConnDir = System.getProperty("jettra.shell.connections.dir");
        String prevConnFile = System.getProperty("jettra.shell.connections.file");
        String prevStateDir = System.getProperty("jettra.cluster_state_config_dir");
        String prevClusterCfg = System.getProperty("cluster.config.path");

        JettraStoreServer n1 = null, n2 = null, n3 = null;
        JettraStoreShellApp shell = null;
        try {
            Path stateDir1 = tmp.resolve("node01/state");
            Path stateDir2 = tmp.resolve("node02/state");
            Path stateDir3 = tmp.resolve("node03/state");
            Path sentinelGlobalStateDir = tmp.resolve("unrelated-node-state");
            Files.createDirectories(sentinelGlobalStateDir);
            Path sentinelFile = sentinelGlobalStateDir.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME);
            String sentinelContent = "# sentinel-other-node\ncluster.name=sentinel\ncluster.node.1.id=other-01\ncluster.node.1.role=PRIMARY\ncluster.node.1.ip=127.0.0.1\ncluster.node.1.grpc.port=59991\ncluster.node.1.rest.port=60991\n";
            Files.writeString(sentinelFile, sentinelContent, StandardCharsets.UTF_8);

            // Configuración de cada nodo con su propio jettra.cluster_state_config_dir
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

            // node-03 arranca en STANDBY sin cluster-state.config y leerá el del PRIMARY al añadirse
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

            JettraAssert.assertTrue(n3.getConfig().isStandbyMode(), "node-03 debe iniciar en STANDBY hasta añadirse al clúster");

            Path sf1 = stateDir1.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME);
            Path sf2 = stateDir2.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME);
            Path sf3 = stateDir3.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME);

            // Configurar JettraStoreShell con directorio connection/ dedicado
            Path connectionsRoot = tmp.resolve("connection");
            System.setProperty("jettra.shell.connections.dir", connectionsRoot.toAbsolutePath().toString());
            System.setProperty("jettra.shell.connections.file", tmp.resolve("shell-conns.properties").toAbsolutePath().toString());
            System.setProperty("jettra.cluster_state_config_dir", sentinelGlobalStateDir.toAbsolutePath().toString());

            byte[] primaryBytesBeforeShellConnect = Files.readAllBytes(sf1);

            shell = new JettraStoreShellApp(false);
            String saveOut = shell.executeCommand("SAVE CONNECTION prod-cluster 127.0.0.1:" + g1 + " admin");
            JettraAssert.assertTrue(saveOut.contains("[SUCCESS]"), "Debe guardar conexión prod-cluster: " + saveOut);
            var loginRes = shell.loginWithConnection("prod-cluster", "admin", "admin-jettra");
            JettraAssert.assertTrue(loginRes.authenticated() && loginRes.clusterReachable(),
                    "Debe autenticar conexión prod-cluster: " + loginRes.message());

            Path shellConnStateFile = connectionsRoot.resolve("prod-cluster").resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME);
            JettraAssert.assertTrue(waitUntil(3000, () -> Files.exists(shellConnStateFile)
                    && JettraConfigValidator.parseExplicitClusterNodes(readProps(shellConnStateFile)).size() == 2),
                    "Shell debe descargar cluster-state.config inicial del PRIMARY en connection/prod-cluster/");
            JettraAssert.assertTrue(java.util.Arrays.equals(primaryBytesBeforeShellConnect, Files.readAllBytes(sf1)),
                    "Conectar JettraStoreShell NO debe alterar cluster-state.config del clúster en el PRIMARY");
            JettraAssert.assertTrue(java.util.Arrays.equals(primaryBytesBeforeShellConnect, Files.readAllBytes(shellConnStateFile)),
                    "Shell debe recibir el archivo exacto cluster-state.config del clúster");

            // 1. AÑADIR node-03 en el PRIMARY -> node-03 lee del PRIMARY en su jettra.cluster_state_config_dir,
            //    node-02 actualiza el suyo y Shell recibe el cambio en tiempo real en connection/prod-cluster/cluster-state.config
            n1.addClusterNode("node-03", "SECONDARY", "127.0.0.1", g3, r3);

            final JettraStoreServer node3Ref = n3;
            JettraAssert.assertTrue(waitUntil(4000, () ->
                    !node3Ref.getConfig().isStandbyMode()
                    && Files.exists(sf3)
                    && JettraConfigValidator.findNodeInCluster(JettraConfigValidator.parseExplicitClusterNodes(readProps(sf2)), "node-03") != null
                    && JettraConfigValidator.findNodeInCluster(JettraConfigValidator.parseExplicitClusterNodes(readProps(sf3)), "node-03") != null
                    && JettraConfigValidator.findNodeInCluster(JettraConfigValidator.parseExplicitClusterNodes(readProps(shellConnStateFile)), "node-03") != null),
                    "Al añadir node-03, PRIMARY, SECONDARY (node-02 y node-03) y Shell (connection/prod-cluster/) deben reflejarlo en tiempo real");

            // 2. EDITAR node-03 en el PRIMARY -> replicado a node-02, node-03 y Shell en tiempo real
            n1.editClusterNode("node-03", "SECONDARY", "127.0.0.1", g3, r3Edited, "RUNNING");

            JettraAssert.assertTrue(waitUntil(4000, () -> {
                var c2 = JettraConfigValidator.findNodeInCluster(JettraConfigValidator.parseExplicitClusterNodes(readProps(sf2)), "node-03");
                var c3 = JettraConfigValidator.findNodeInCluster(JettraConfigValidator.parseExplicitClusterNodes(readProps(sf3)), "node-03");
                var cSh = JettraConfigValidator.findNodeInCluster(JettraConfigValidator.parseExplicitClusterNodes(readProps(shellConnStateFile)), "node-03");
                return c2 != null && c2.restPort() == r3Edited
                        && c3 != null && c3.restPort() == r3Edited
                        && cSh != null && cSh.restPort() == r3Edited;
            }), "Al editar node-03 en PRIMARY, node-02, node-03 y Shell (connection/prod-cluster/) deben recibir el nuevo restPort en tiempo real");

            // 3. DETENER node-03 en el PRIMARY -> STOPPED replicado a node-02 y Shell en tiempo real
            n1.stopClusterNode("node-03");
            JettraAssert.assertTrue(waitUntil(4000, () ->
                    "STOPPED".equalsIgnoreCase(JettraConfigValidator.parseClusterNodeStatuses(readProps(sf2)).get("node-03"))
                    && "STOPPED".equalsIgnoreCase(JettraConfigValidator.parseClusterNodeStatuses(readProps(shellConnStateFile)).get("node-03"))),
                    "Al detener node-03, node-02 y Shell (connection/prod-cluster/) deben recibir status=STOPPED en tiempo real");

            // 4. REMOVER node-03 en el PRIMARY -> eliminado en node-02 y Shell en tiempo real
            n1.removeClusterNode("node-03");
            JettraAssert.assertTrue(waitUntil(4000, () ->
                    JettraConfigValidator.findNodeInCluster(JettraConfigValidator.parseExplicitClusterNodes(readProps(sf2)), "node-03") == null
                    && JettraConfigValidator.findNodeInCluster(JettraConfigValidator.parseExplicitClusterNodes(readProps(shellConnStateFile)), "node-03") == null),
                    "Al remover node-03, node-02 y Shell (connection/prod-cluster/) deben reflejar la remoción en tiempo real");

            // 5. Verificar que Shell NO sobrescribió el jettra.cluster_state_config_dir global de otro nodo
            JettraAssert.assertEquals(sentinelContent, Files.readString(sentinelFile, StandardCharsets.UTF_8),
                    "Shell usando carpeta de conexión dedicada no debe sobrescribir jettra.cluster_state_config_dir de otros nodos");

            // 6. Verificar que Shell reemplazó cluster-state.config en el lugar sin crear copias secuenciales (.1, .2, ...)
            try (var connFiles = Files.list(shellConnStateFile.getParent())) {
                List<String> backupFiles = connFiles
                        .map(p -> p.getFileName().toString())
                        .filter(name -> name.startsWith(JettraConfigValidator.CLUSTER_STATE_FILENAME + "."))
                        .toList();
                JettraAssert.assertTrue(backupFiles.isEmpty(),
                        "Shell no debe crear copias secuenciales en la carpeta de conexión, encontrados: " + backupFiles);
            }
        } finally {
            if (shell != null) try { shell.close(); } catch (Exception ignored) {}
            if (n3 != null) try { n3.stop(); } catch (Exception ignored) {}
            if (n2 != null) try { n2.stop(); } catch (Exception ignored) {}
            if (n1 != null) try { n1.stop(); } catch (Exception ignored) {}
            restoreProp("jettra.shell.connections.dir", prevConnDir);
            restoreProp("jettra.shell.connections.file", prevConnFile);
            restoreProp("jettra.cluster_state_config_dir", prevStateDir);
            restoreProp("cluster.config.path", prevClusterCfg);
            deleteTree(tmp);
        }
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g1, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g2, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g3, 2000));
    }
}
