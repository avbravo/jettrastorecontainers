package io.jettra.store.core;

import io.jettra.store.JettraStoreServer;
import io.jettra.store.JettraTestCleanup;
import io.jettra.store.cluster.ClusterNode;
import io.jettra.store.cluster.JettraClusterTransportServer;
import io.jettra.test.annotation.AfterAll;
import io.jettra.test.annotation.BeforeAll;
import io.jettra.test.annotation.DisplayName;
import io.jettra.test.annotation.Test;

import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import static io.jettra.test.core.JettraAssert.*;

/**
 * Pruebas JettraTest para #RF-90:
 * <ul>
 *   <li>No es necesario definir {@code jettra.cluster_state_config_dir} en {@code microprofile-config.properties}.</li>
 *   <li>Cada nodo toma {@code jettra.storage.path} y crea automáticamente {@code <jettra.storage.path>/jettra-cluster/state}
 *       donde almacena {@code cluster-state.config}.</li>
 *   <li>PRIMARY sin archivo genera {@code cluster-state.config} automáticamente; con archivo existente consulta
 *       los nodos listados y si encuentra un PRIMARY activo obtiene su {@code cluster-state.config}.</li>
 *   <li>SECONDARY sin archivo crea el directorio y espera en STANDBY hasta ser añadido al clúster; con archivo
 *       existente consulta los nodos listados y reemplaza su copia con la del PRIMARY activo.</li>
 *   <li>Todos los cambios (añadir, editar, detener, remover) actualizan el archivo local de cada nodo en tiempo real.</li>
 * </ul>
 */
public class ClusterStateInStorageSubdirRf90Test {

    private static JettraClusterStateBackupManager.BackupHandle stateBackup;

    @BeforeAll
    public static void protectState() {
        stateBackup = JettraClusterStateBackupManager.protectConfigured();
    }

    @AfterAll
    public static void cleanup() {
        try {
            JettraStoreServer.stopAllActiveServers();
            assertEquals(0, JettraStoreServer.getActiveServerCount(),
                    "Todos los servidores JettraStore deben quedar detenidos");
            assertEquals(0, JettraClusterTransportServer.getActiveTransportCount(),
                    "Todos los transportes Raft deben quedar cerrados");
        } finally {
            if (stateBackup != null) {
                stateBackup.close();
                stateBackup = null;
            }
        }
    }

    private static int freePort() throws Exception {
        try (ServerSocket s = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            return s.getLocalPort();
        }
    }

    private static void restoreProp(String key, String prev) {
        if (prev == null) {
            System.clearProperty(key);
        } else {
            System.setProperty(key, prev);
        }
    }

    private static boolean waitUntil(long timeoutMs, java.util.function.BooleanSupplier cond) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (cond.getAsBoolean()) {
                return true;
            }
            Thread.sleep(60);
        }
        return cond.getAsBoolean();
    }

    private static Properties readPropsQuietly(Path file) {
        if (file == null || !Files.exists(file)) {
            return new Properties();
        }
        try {
            return JettraConfigValidator.loadProperties(file);
        } catch (Exception ignored) {
            return new Properties();
        }
    }

    private static Path writeMicroProfileWithoutStateDir(
            Path dir, String nodeId, String role, int grpcPort, int restPort, Path storagePath) throws Exception {
        Files.createDirectories(dir);
        Path mp = dir.resolve("microprofile-config.properties");
        Files.writeString(mp, String.format("""
                cluster.node.id=%s
                cluster.node.role=%s
                cluster.node.ip=127.0.0.1
                cluster.node.grpc.port=%d
                cluster.node.rest.port=%d
                cluster.multinode.active=on
                jettrapolice.active=false
                jettra.samples.autoload=false
                jettra.storage.path=%s
                """, nodeId, role, grpcPort, restPort, storagePath.toAbsolutePath()), StandardCharsets.UTF_8);
        return mp;
    }

    @Test
    @DisplayName("RF-90: Deriva <jettra.storage.path>/jettra-cluster/state automáticamente, sincroniza PRIMARY/SECONDARY al arranque y replica add/edit/stop/remove en tiempo real")
    public void testAutoSubdirUnderStoragePathAndFullClusterLifecycle() throws Exception {
        Path root = Files.createTempDirectory("jettra_rf90_lifecycle_");
        Path s1 = root.resolve("node-01-storage/data");
        Path s2 = root.resolve("node-02-storage/data");
        Path s3 = root.resolve("node-03-storage/data");
        Path s4 = root.resolve("node-04-storage/data");

        Path stateDir1 = s1.resolve("jettra-cluster").resolve("state").toAbsolutePath().normalize();
        Path stateDir2 = s2.resolve("jettra-cluster").resolve("state").toAbsolutePath().normalize();
        Path stateDir3 = s3.resolve("jettra-cluster").resolve("state").toAbsolutePath().normalize();
        Path stateDir4 = s4.resolve("jettra-cluster").resolve("state").toAbsolutePath().normalize();

        Path stateFile1 = stateDir1.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME);
        Path stateFile2 = stateDir2.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME);
        Path stateFile3 = stateDir3.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME);
        Path stateFile4 = stateDir4.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME);

        int g1 = freePort(), r1 = freePort();
        int g2 = freePort(), r2 = freePort();
        int g3 = freePort(), r3 = freePort();
        int r3Edited = freePort();
        int g4 = freePort(), r4 = freePort();

        String prevMp = System.getProperty("microprofile.config.file");
        String prevCfg = System.getProperty("cluster.config.path");
        String prevStorage = System.getProperty("jettra.storage.path");
        String prevStateDir = System.getProperty("jettra.cluster_state_config_dir");

        JettraStoreServer srv1 = null;
        JettraStoreServer srv2 = null;
        JettraStoreServer srv3 = null;
        JettraStoreServer srv4 = null;

        try {
            System.clearProperty("cluster.config.path");
            System.clearProperty("jettra.storage.path");
            System.clearProperty("jettra.cluster_state_config_dir");

            // 1. PRIMARY sin cluster-state.config (microprofile-config.properties SIN jettra.cluster_state_config_dir)
            Path mp1 = writeMicroProfileWithoutStateDir(root.resolve("cfg1"), "node-01", "PRIMARY", g1, r1, s1);
            System.setProperty("microprofile.config.file", mp1.toAbsolutePath().toString());
            JettraStoreConfig cfg1 = JettraStoreConfig.load();
            assertEquals(stateDir1.toString(), Path.of(cfg1.getClusterStateConfigDir()).toAbsolutePath().normalize().toString(),
                    "Sin jettra.cluster_state_config_dir, debe derivar <jettra.storage.path>/jettra-cluster/state");
            assertFalse(cfg1.isClusterStateDirExplicit(), "No debe marcarse como explícito cuando se deriva de jettra.storage.path");
            assertTrue(Files.isDirectory(stateDir1), "Debe crear automáticamente <jettra.storage.path>/jettra-cluster/state");

            srv1 = new JettraStoreServer(cfg1);
            srv1.start();
            assertTrue(Files.exists(stateFile1), "PRIMARY debe generar cluster-state.config automáticamente en jettra-cluster/state");
            assertEquals(ClusterNode.Role.PRIMARY, srv1.getConfig().getNodeRole());
            assertNotNull(JettraConfigValidator.findNodeInCluster(
                    JettraConfigValidator.parseExplicitClusterNodes(readPropsQuietly(stateFile1)), "node-01"));

            // 2. SECONDARY sin cluster-state.config -> crea carpeta jettra-cluster/state y espera en STANDBY
            Path mp2 = writeMicroProfileWithoutStateDir(root.resolve("cfg2"), "node-02", "SECONDARY", g2, r2, s2);
            System.setProperty("microprofile.config.file", mp2.toAbsolutePath().toString());
            JettraStoreConfig cfg2 = JettraStoreConfig.load();
            assertEquals(stateDir2.toString(), Path.of(cfg2.getClusterStateConfigDir()).toAbsolutePath().normalize().toString());
            assertTrue(Files.isDirectory(stateDir2), "SECONDARY debe crear automáticamente <jettra.storage.path>/jettra-cluster/state");
            assertFalse(Files.exists(stateFile2), "SECONDARY sin cluster-state.config previo no debe fabricar archivo antes de unirse");
            assertTrue(cfg2.isStandbyMode(), "SECONDARY sin cluster-state.config debe iniciar en modo STANDBY");

            srv2 = new JettraStoreServer(cfg2);
            srv2.start();
            assertTrue(srv2.getConfig().isStandbyMode(), "SECONDARY debe permanecer en espera hasta ser añadido al clúster");

            // Añadir node-02 al clúster desde el PRIMARY -> recibe cluster-state.config en <s2>/jettra-cluster/state
            final JettraStoreServer srv2Ref = srv2;
            byte[] afterAdd2 = srv1.addClusterNode("node-02", "SECONDARY", "127.0.0.1", g2, r2);
            assertTrue(afterAdd2 != null && afterAdd2.length > 0, "PRIMARY debe aceptar el alta de node-02");
            assertTrue(waitUntil(5000, () -> Files.exists(stateFile2)
                    && !srv2Ref.getConfig().isStandbyMode()
                    && JettraConfigValidator.findNodeInCluster(
                            JettraConfigValidator.parseExplicitClusterNodes(readPropsQuietly(stateFile2)), "node-02") != null),
                    "Al añadir node-02 al clúster debe recibir cluster-state.config del PRIMARY en <storage>/jettra-cluster/state");

            // 3. Añadir node-03 (también sin jettra.cluster_state_config_dir) y probar EDIT / STOP / REMOVE en tiempo real
            Path mp3 = writeMicroProfileWithoutStateDir(root.resolve("cfg3"), "node-03", "SECONDARY", g3, r3, s3);
            System.setProperty("microprofile.config.file", mp3.toAbsolutePath().toString());
            JettraStoreConfig cfg3 = JettraStoreConfig.load();
            srv3 = new JettraStoreServer(cfg3);
            srv3.start();
            assertTrue(Files.isDirectory(stateDir3));
            assertTrue(srv3.getConfig().isStandbyMode());

            srv1.addClusterNode("node-03", "SECONDARY", "127.0.0.1", g3, r3);
            assertTrue(waitUntil(5000, () ->
                    JettraConfigValidator.parseExplicitClusterNodes(readPropsQuietly(stateFile1)).size() == 3
                    && JettraConfigValidator.parseExplicitClusterNodes(readPropsQuietly(stateFile2)).size() == 3
                    && JettraConfigValidator.parseExplicitClusterNodes(readPropsQuietly(stateFile3)).size() == 3),
                    "Los 3 nodos deben reflejar los 3 miembros en <storage>/jettra-cluster/state/cluster-state.config");

            // EDIT node-03
            srv1.editClusterNode("node-03", "SECONDARY", "127.0.0.1", g3, r3Edited, "RUNNING");
            assertTrue(waitUntil(5000, () -> {
                var n3On1 = JettraConfigValidator.findNodeInCluster(
                        JettraConfigValidator.parseExplicitClusterNodes(readPropsQuietly(stateFile1)), "node-03");
                var n3On2 = JettraConfigValidator.findNodeInCluster(
                        JettraConfigValidator.parseExplicitClusterNodes(readPropsQuietly(stateFile2)), "node-03");
                var n3On3 = JettraConfigValidator.findNodeInCluster(
                        JettraConfigValidator.parseExplicitClusterNodes(readPropsQuietly(stateFile3)), "node-03");
                return n3On1 != null && n3On1.restPort() == r3Edited
                        && n3On2 != null && n3On2.restPort() == r3Edited
                        && n3On3 != null && n3On3.restPort() == r3Edited;
            }), "EDIT debe replicarse en tiempo real a <storage>/jettra-cluster/state/cluster-state.config de todos los nodos");

            // STOP node-03
            srv1.stopClusterNode("node-03");
            assertTrue(waitUntil(5000, () -> {
                Map<String, String> st1 = JettraConfigValidator.parseClusterNodeStatuses(readPropsQuietly(stateFile1));
                Map<String, String> st2 = JettraConfigValidator.parseClusterNodeStatuses(readPropsQuietly(stateFile2));
                return "STOPPED".equalsIgnoreCase(st1.get("node-03"))
                        && "STOPPED".equalsIgnoreCase(st2.get("node-03"));
            }), "STOP debe reflejarse en <storage>/jettra-cluster/state/cluster-state.config de PRIMARY y SECONDARY");

            srv3.stop();
            srv3 = null;

            // REMOVE node-03
            srv1.removeClusterNode("node-03");
            assertTrue(waitUntil(5000, () ->
                    JettraConfigValidator.findNodeInCluster(
                            JettraConfigValidator.parseExplicitClusterNodes(readPropsQuietly(stateFile1)), "node-03") == null
                    && JettraConfigValidator.findNodeInCluster(
                            JettraConfigValidator.parseExplicitClusterNodes(readPropsQuietly(stateFile2)), "node-03") == null),
                    "REMOVE debe eliminar node-03 de <storage>/jettra-cluster/state/cluster-state.config en todos los nodos");

            // 4. SECONDARY reinicia CON cluster-state.config desactualizado -> verifica nodos, toma del PRIMARY activo y reemplaza archivo local
            srv2.stop();
            srv2 = null;
            assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g2, 3000));
            assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", r2, 3000));

            Files.writeString(stateFile2, String.format("""
                    cluster.state.version=1
                    cluster.node.1.id=node-01
                    cluster.node.1.role=PRIMARY
                    cluster.node.1.ip=127.0.0.1
                    cluster.node.1.grpc.port=%d
                    cluster.node.1.rest.port=%d
                    cluster.node.1.status=RUNNING
                    cluster.node.2.id=node-02
                    cluster.node.2.role=SECONDARY
                    cluster.node.2.ip=127.0.0.1
                    cluster.node.2.grpc.port=%d
                    cluster.node.2.rest.port=%d
                    cluster.node.2.status=RUNNING
                    cluster.node.3.id=node-stale-99
                    cluster.node.3.role=SECONDARY
                    cluster.node.3.ip=127.0.0.1
                    cluster.node.3.grpc.port=59999
                    cluster.node.3.rest.port=69999
                    cluster.node.3.status=RUNNING
                    """, g1, r1, g2, r2), StandardCharsets.UTF_8);

            System.setProperty("microprofile.config.file", mp2.toAbsolutePath().toString());
            JettraStoreConfig cfg2Restart = JettraStoreConfig.load();
            srv2 = new JettraStoreServer(cfg2Restart);
            srv2.start();

            assertEquals(ClusterNode.Role.SECONDARY, srv2.getConfig().getNodeRole(),
                    "SECONDARY que reinicia con archivo existente debe mantenerse SECONDARY al detectar PRIMARY activo");
            assertTrue(waitUntil(5000, () -> {
                List<JettraConfigValidator.ClusterNodeInfo> nodesOn2 =
                        JettraConfigValidator.parseExplicitClusterNodes(readPropsQuietly(stateFile2));
                return JettraConfigValidator.findNodeInCluster(nodesOn2, "node-stale-99") == null
                        && JettraConfigValidator.findNodeInCluster(nodesOn2, "node-01") != null
                        && JettraConfigValidator.findNodeInCluster(nodesOn2, "node-02") != null;
            }), "SECONDARY con archivo previo debe reemplazar su cluster-state.config local con el del PRIMARY activo");

            // 5. PRIMARY arranca CON cluster-state.config existente donde figura otro nodo que ya es PRIMARY activo
            //    -> debe detectar el PRIMARY activo, obtener su cluster-state.config y guardarlo en su directorio local
            Files.createDirectories(stateDir4);
            Files.writeString(stateFile4, String.format("""
                    cluster.state.version=1
                    cluster.node.1.id=node-04
                    cluster.node.1.role=PRIMARY
                    cluster.node.1.ip=127.0.0.1
                    cluster.node.1.grpc.port=%d
                    cluster.node.1.rest.port=%d
                    cluster.node.1.status=RUNNING
                    cluster.node.2.id=node-01
                    cluster.node.2.role=SECONDARY
                    cluster.node.2.ip=127.0.0.1
                    cluster.node.2.grpc.port=%d
                    cluster.node.2.rest.port=%d
                    cluster.node.2.status=RUNNING
                    """, g4, r4, g1, r1), StandardCharsets.UTF_8);

            Path mp4 = writeMicroProfileWithoutStateDir(root.resolve("cfg4"), "node-04", "PRIMARY", g4, r4, s4);
            System.setProperty("microprofile.config.file", mp4.toAbsolutePath().toString());
            JettraStoreConfig cfg4 = JettraStoreConfig.load();
            assertEquals(stateDir4.toString(), Path.of(cfg4.getClusterStateConfigDir()).toAbsolutePath().normalize().toString());

            srv4 = new JettraStoreServer(cfg4);
            srv4.start();

            assertEquals(ClusterNode.Role.SECONDARY, srv4.getConfig().getNodeRole(),
                    "PRIMARY que arranca con archivo existente y detecta un PRIMARY activo debe conciliarse como SECONDARY");
            assertTrue(waitUntil(5000, () -> {
                List<JettraConfigValidator.ClusterNodeInfo> nodesOn4 =
                        JettraConfigValidator.parseExplicitClusterNodes(readPropsQuietly(stateFile4));
                var n1On4 = JettraConfigValidator.findNodeInCluster(nodesOn4, "node-01");
                var n2On4 = JettraConfigValidator.findNodeInCluster(nodesOn4, "node-02");
                var n4On4 = JettraConfigValidator.findNodeInCluster(nodesOn4, "node-04");
                return n1On4 != null && "PRIMARY".equalsIgnoreCase(n1On4.role())
                        && n2On4 != null
                        && n4On4 != null && "SECONDARY".equalsIgnoreCase(n4On4.role());
            }), "PRIMARY que encuentra otro PRIMARY activo debe reemplazar su cluster-state.config local con el del clúster activo");
        } finally {
            if (srv4 != null) try { srv4.stop(); } catch (Exception ignored) {}
            if (srv3 != null) try { srv3.stop(); } catch (Exception ignored) {}
            if (srv2 != null) try { srv2.stop(); } catch (Exception ignored) {}
            if (srv1 != null) try { srv1.stop(); } catch (Exception ignored) {}
            restoreProp("microprofile.config.file", prevMp);
            restoreProp("cluster.config.path", prevCfg);
            restoreProp("jettra.storage.path", prevStorage);
            restoreProp("jettra.cluster_state_config_dir", prevStateDir);
            JettraTestCleanup.deleteRecursively(root);
        }

        assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g1, 3000));
        assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", r1, 3000));
        assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g2, 3000));
        assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", r2, 3000));
        assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g3, 3000));
        assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", r3, 3000));
        assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g4, 3000));
        assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", r4, 3000));
    }

    @Test
    @DisplayName("RF-90: microprofile-config.properties por defecto y Dockerfile ya no exigen jettra.cluster_state_config_dir y crean jettra-cluster/state bajo jettra.storage.path")
    public void testDefaultsAndDockerfileUseStorageSubdir() throws Exception {
        Path mpDefault = Path.of("src/main/resources/META-INF/microprofile-config.properties");
        assertTrue(Files.exists(mpDefault), "Debe existir META-INF/microprofile-config.properties");
        Properties defaultProps = JettraConfigValidator.loadProperties(mpDefault);
        assertNull(defaultProps.getProperty("jettra.cluster_state_config_dir"),
                "META-INF/microprofile-config.properties no debe requerir jettra.cluster_state_config_dir");
        assertNotNull(defaultProps.getProperty("jettra.storage.path"),
                "META-INF/microprofile-config.properties debe definir jettra.storage.path");

        Path tmp = Files.createTempDirectory("jettra_rf90_gen_");
        try {
            Path generated = tmp.resolve("microprofile-config.properties");
            JettraConfigValidator.generateDefaultMicroProfileConfig(generated);
            Properties genProps = JettraConfigValidator.loadProperties(generated);
            assertNull(genProps.getProperty("jettra.cluster_state_config_dir"),
                    "generateDefaultMicroProfileConfig no debe requerir jettra.cluster_state_config_dir");
            assertNotNull(genProps.getProperty("jettra.storage.path"));
        } finally {
            JettraTestCleanup.deleteRecursively(tmp);
        }

        String dockerfile = Files.readString(Path.of("Dockerfile"), StandardCharsets.UTF_8);
        assertTrue(dockerfile.contains("/jettra/data/jettra-cluster/state"),
                "Dockerfile debe pre-crear /jettra/data/jettra-cluster/state");
        assertTrue(dockerfile.contains("${STORAGE_DIR}/jettra-cluster/state"),
                "Dockerfile debe derivar STATE_DIR como ${STORAGE_DIR}/jettra-cluster/state");
        assertFalse(dockerfile.contains("JETTRA_CLUSTER_STATE_CONFIG_DIR=/jettra/cluster-state"),
                "Dockerfile no debe forzar ENV JETTRA_CLUSTER_STATE_CONFIG_DIR=/jettra/cluster-state");
    }

    @Test
    @DisplayName("cluster-state.config solo se transmite al conectar, editar o remover nodos (nunca en latidos ni envíos sin cambios)")
    public void testPrimaryAndSecondaryReceiveClusterStateConfigViaSync() throws Exception {
        String prevMp = System.getProperty("microprofile.config.file");
        String prevCfg = System.getProperty("cluster.config.path");
        String prevStorage = System.getProperty("jettra.storage.path");
        String prevStateDir = System.getProperty("jettra.cluster_state_config_dir");

        Path root = Files.createTempDirectory("jettra_cluster_state_delivery_");
        int g1 = freePort(), r1 = freePort();
        int g2 = freePort(), r2 = freePort();
        int g3 = freePort(), r3 = freePort();

        JettraStoreServer srv1 = null;
        JettraStoreServer srv2 = null;
        try {
            System.clearProperty("cluster.config.path");
            System.clearProperty("jettra.storage.path");
            System.clearProperty("jettra.cluster_state_config_dir");

            Path storage1 = root.resolve("node1-storage");
            Path storage2 = root.resolve("node2-storage");
            Path stateFile1 = storage1.resolve("jettra-cluster").resolve("state").resolve("cluster-state.config");
            Path stateFile2 = storage2.resolve("jettra-cluster").resolve("state").resolve("cluster-state.config");

            Path mp1 = writeMicroProfileWithoutStateDir(root.resolve("mp1"), "node-01", "PRIMARY", g1, r1, storage1);
            Path mp2 = writeMicroProfileWithoutStateDir(root.resolve("mp2"), "node-02", "SECONDARY", g2, r2, storage2);

            System.setProperty("microprofile.config.file", mp1.toString());
            srv1 = new JettraStoreServer(JettraStoreConfig.load());
            srv1.start();

            System.setProperty("microprofile.config.file", mp2.toString());
            srv2 = new JettraStoreServer(JettraStoreConfig.load());
            srv2.start();
            assertTrue(srv2.getConfig().isStandbyMode(), "node-02 debe iniciar en STANDBY sin cluster-state.config");

            // 1. Al conectar/añadir node-02 -> PRIMARY y SECONDARY reciben cluster-state.config
            List<JettraConfigValidator.ClusterNodeInfo> twoNodes = List.of(
                new JettraConfigValidator.ClusterNodeInfo("node-01", "PRIMARY", "127.0.0.1", g1, r1, ""),
                new JettraConfigValidator.ClusterNodeInfo("node-02", "SECONDARY", "127.0.0.1", g2, r2, "")
            );
            byte[] twoNodesBytes = JettraConfigValidator.buildCanonicalClusterStateBytes(
                twoNodes, Map.of("node-01", "RUNNING", "node-02", "RUNNING"), null, 1L, "jettra-driver-admin");

            var syncFrame1 = io.jettra.store.cluster.JettraRaftFrame.syncClusterConfig(1L, "jettra-driver-admin", twoNodesBytes);
            try (java.net.Socket s = new java.net.Socket("127.0.0.1", g1);
                 var bos = new java.io.BufferedOutputStream(s.getOutputStream(), 8192);
                 var bis = new java.io.BufferedInputStream(s.getInputStream(), 8192)) {
                io.jettra.store.cluster.JettraClusterProtocol.writeFrame(bos, syncFrame1);
                var resp = io.jettra.store.cluster.JettraClusterProtocol.readFrame(bis);
                assertNotNull(resp);
                assertEquals(io.jettra.store.cluster.JettraRaftFrame.TYPE_ACK, resp.frameType());
            }

            assertTrue(waitUntil(3000, () -> Files.exists(stateFile1)
                && JettraConfigValidator.parseExplicitClusterNodes(readPropsQuietly(stateFile1)).size() == 2),
                "PRIMARY debe persistir cluster-state.config con los 2 nodos");
            assertTrue(waitUntil(3000, () -> Files.exists(stateFile2)
                && JettraConfigValidator.parseExplicitClusterNodes(readPropsQuietly(stateFile2)).size() == 2),
                "SECONDARY debe recibir y persistir cluster-state.config desde PRIMARY");
            assertFalse(srv2.getConfig().isStandbyMode(), "SECONDARY debe salir de STANDBY tras recibir cluster-state.config");

            // Esperar a que termine la primera detección de peerRecoveryListener
            Thread.sleep(350);
            long syncCountBaseline = srv2.getTransportServer().getClusterConfigSyncReceivedCount();

            // 2. Durante latidos en estado estable (sin conectar/remover/editar) y al enviar datos idénticos (no-op),
            //    NO debe retransmitirse cluster-state.config hacia SECONDARY.
            Thread.sleep(500);
            try (java.net.Socket s = new java.net.Socket("127.0.0.1", g1);
                 var bos = new java.io.BufferedOutputStream(s.getOutputStream(), 8192);
                 var bis = new java.io.BufferedInputStream(s.getInputStream(), 8192)) {
                io.jettra.store.cluster.JettraClusterProtocol.writeFrame(bos, syncFrame1);
                var resp = io.jettra.store.cluster.JettraClusterProtocol.readFrame(bis);
                assertNotNull(resp);
                assertEquals(io.jettra.store.cluster.JettraRaftFrame.TYPE_ACK, resp.frameType());
            }
            Thread.sleep(200);
            assertEquals(syncCountBaseline, srv2.getTransportServer().getClusterConfigSyncReceivedCount(),
                "No debe transmitirse cluster-state.config en latidos ni cuando no hay cambios de topología");

            // 3. Al editar/añadir datos del clúster desde cliente externo (Explorer/Shell/Driver) ->
            //    PRIMARY se actualiza primero, emite evento NODE_ADDED y replica a SECONDARY.
            List<io.jettra.store.cluster.ClusterLiveEvent> capturedEvents = new java.util.concurrent.CopyOnWriteArrayList<>();
            java.util.function.Consumer<io.jettra.store.cluster.ClusterLiveEvent> evtListener = capturedEvents::add;
            io.jettra.store.cluster.JettraClusterEventBus.getInstance().subscribe(evtListener);
            try {
                List<JettraConfigValidator.ClusterNodeInfo> threeNodes = List.of(
                    new JettraConfigValidator.ClusterNodeInfo("node-01", "PRIMARY", "127.0.0.1", g1, r1, ""),
                    new JettraConfigValidator.ClusterNodeInfo("node-02", "SECONDARY", "127.0.0.1", g2, r2, ""),
                    new JettraConfigValidator.ClusterNodeInfo("node-03", "SECONDARY", "127.0.0.1", g3, r3, "")
                );
                byte[] threeNodesBytes = JettraConfigValidator.buildCanonicalClusterStateBytes(
                    threeNodes, Map.of("node-01", "RUNNING", "node-02", "RUNNING", "node-03", "STOPPED"), null, 1L, "jettra-explorer-config");
                var syncFrame3 = io.jettra.store.cluster.JettraRaftFrame.syncClusterConfig(1L, "jettra-explorer-config", threeNodesBytes);
                try (java.net.Socket s = new java.net.Socket("127.0.0.1", g2);
                     var bos = new java.io.BufferedOutputStream(s.getOutputStream(), 8192);
                     var bis = new java.io.BufferedInputStream(s.getInputStream(), 8192)) {
                    io.jettra.store.cluster.JettraClusterProtocol.writeFrame(bos, syncFrame3);
                    var resp = io.jettra.store.cluster.JettraClusterProtocol.readFrame(bis);
                    assertNotNull(resp);
                    assertEquals(io.jettra.store.cluster.JettraRaftFrame.TYPE_ACK, resp.frameType());
                }
                assertTrue(waitUntil(3000, () ->
                    JettraConfigValidator.parseExplicitClusterNodes(readPropsQuietly(stateFile1)).size() == 3),
                    "PRIMARY debe recibir y persistir cluster-state.config al añadir node-03");
                assertTrue(waitUntil(3000, () ->
                    JettraConfigValidator.parseExplicitClusterNodes(readPropsQuietly(stateFile2)).size() == 3),
                    "SECONDARY debe recibir cluster-state.config actualizado al añadir node-03");
                assertTrue(capturedEvents.stream().anyMatch(e ->
                    io.jettra.store.cluster.ClusterLiveEvent.TYPE_NODE_ADDED.equals(e.type())
                    && "node-03".equalsIgnoreCase(e.sourceNodeId())),
                    "Debe emitirse evento NODE_ADDED para node-03");

                // 3b. Editar información de node-03 (nuevo puerto REST) desde cliente externo (Shell/Driver) ->
                //     PRIMARY se actualiza primero, emite NODE_EDITED y replica a SECONDARY.
                int editedRest3 = freePort();
                List<JettraConfigValidator.ClusterNodeInfo> editedThreeNodes = List.of(
                    new JettraConfigValidator.ClusterNodeInfo("node-01", "PRIMARY", "127.0.0.1", g1, r1, ""),
                    new JettraConfigValidator.ClusterNodeInfo("node-02", "SECONDARY", "127.0.0.1", g2, r2, ""),
                    new JettraConfigValidator.ClusterNodeInfo("node-03", "SECONDARY", "127.0.0.1", g3, editedRest3, "")
                );
                byte[] editedBytes = JettraConfigValidator.buildCanonicalClusterStateBytes(
                    editedThreeNodes, Map.of("node-01", "RUNNING", "node-02", "RUNNING", "node-03", "STOPPED"), null, 1L, "jettra-shell");
                var editFrame = io.jettra.store.cluster.JettraRaftFrame.syncClusterConfig(1L, "jettra-shell", editedBytes);
                try (java.net.Socket s = new java.net.Socket("127.0.0.1", g1);
                     var bos = new java.io.BufferedOutputStream(s.getOutputStream(), 8192);
                     var bis = new java.io.BufferedInputStream(s.getInputStream(), 8192)) {
                    io.jettra.store.cluster.JettraClusterProtocol.writeFrame(bos, editFrame);
                    var resp = io.jettra.store.cluster.JettraClusterProtocol.readFrame(bis);
                    assertNotNull(resp);
                    assertEquals(io.jettra.store.cluster.JettraRaftFrame.TYPE_ACK, resp.frameType());
                }
                assertTrue(waitUntil(3000, () -> {
                    var n3On2 = JettraConfigValidator.findNodeInCluster(
                        JettraConfigValidator.parseExplicitClusterNodes(readPropsQuietly(stateFile2)), "node-03");
                    return n3On2 != null && n3On2.restPort() == editedRest3;
                }), "SECONDARY debe recibir el puerto REST editado de node-03 desde PRIMARY");
                assertTrue(capturedEvents.stream().anyMatch(e ->
                    io.jettra.store.cluster.ClusterLiveEvent.TYPE_NODE_EDITED.equals(e.type())
                    && "node-03".equalsIgnoreCase(e.sourceNodeId())),
                    "Debe emitirse evento NODE_EDITED para node-03");

                // 4. Al remover un nodo (node-03) -> PRIMARY actualiza primero, emite NODE_REMOVED y replica a SECONDARY
                final JettraStoreServer finalSrv2 = srv2;
                long beforeRemoveCount = finalSrv2.getTransportServer().getClusterConfigSyncReceivedCount();
                srv1.removeClusterNode("node-03");
                assertTrue(waitUntil(3000, () ->
                    JettraConfigValidator.parseExplicitClusterNodes(readPropsQuietly(stateFile2)).size() == 2
                    && finalSrv2.getTransportServer().getClusterConfigSyncReceivedCount() > beforeRemoveCount),
                    "SECONDARY debe recibir cluster-state.config actualizado al remover un nodo");
                assertTrue(capturedEvents.stream().anyMatch(e ->
                    io.jettra.store.cluster.ClusterLiveEvent.TYPE_NODE_REMOVED.equals(e.type())
                    && "node-03".equalsIgnoreCase(e.sourceNodeId())),
                    "Debe emitirse evento NODE_REMOVED para node-03");
            } finally {
                io.jettra.store.cluster.JettraClusterEventBus.getInstance().unsubscribe(evtListener);
            }
        } finally {
            if (srv2 != null) try { srv2.stop(); } catch (Exception ignored) {}
            if (srv1 != null) try { srv1.stop(); } catch (Exception ignored) {}
            restoreProp("microprofile.config.file", prevMp);
            restoreProp("cluster.config.path", prevCfg);
            restoreProp("jettra.storage.path", prevStorage);
            restoreProp("jettra.cluster_state_config_dir", prevStateDir);
            JettraTestCleanup.deleteRecursively(root);
        }
    }

    @Test
    @DisplayName("Garantía de PRIMARY activo: nunca permite un PRIMARY STOPPED con nodos SECONDARY RUNNING en cluster-state.config")
    public void testAlwaysGuaranteesActiveRunningPrimaryInClusterState() throws Exception {
        Path tmp = Files.createTempDirectory("jettra_active_primary_invariant_");
        try {
            Path stateFile = tmp.resolve("cluster-state.config");
            List<JettraConfigValidator.ClusterNodeInfo> nodes = List.of(
                new JettraConfigValidator.ClusterNodeInfo("node-01", "PRIMARY", "127.0.0.1", 50001, 60001, ""),
                new JettraConfigValidator.ClusterNodeInfo("node-02", "SECONDARY", "127.0.0.1", 50002, 60002, ""),
                new JettraConfigValidator.ClusterNodeInfo("node-03", "SECONDARY", "127.0.0.1", 50003, 60003, "")
            );

            // Caso 1: Se construye un estado donde PRIMARY está STOPPED y SECONDARYs están RUNNING
            byte[] bytes = JettraConfigValidator.buildCanonicalClusterStateBytes(
                nodes,
                Map.of("node-01", "STOPPED", "node-02", "RUNNING", "node-03", "RUNNING"),
                null, 2L, "test");
            JettraConfigValidator.writeClusterConfigAtomically(stateFile, bytes);

            Properties p = JettraConfigValidator.loadProperties(stateFile);
            List<JettraConfigValidator.ClusterNodeInfo> parsed = JettraConfigValidator.parseExplicitClusterNodes(p);
            Map<String, String> st = JettraConfigValidator.parseClusterNodeStatuses(p);

            var n1 = JettraConfigValidator.findNodeInCluster(parsed, "node-01");
            var n2 = JettraConfigValidator.findNodeInCluster(parsed, "node-02");
            var n3 = JettraConfigValidator.findNodeInCluster(parsed, "node-03");
            assertNotNull(n1);
            assertNotNull(n2);
            assertNotNull(n3);
            assertEquals("SECONDARY", n1.role(), "El PRIMARY detenido debe degradarse a SECONDARY");
            assertEquals("STOPPED", st.get("node-01"));
            assertEquals("PRIMARY", n2.role(), "Un SECONDARY RUNNING debe promoverse automáticamente a PRIMARY");
            assertEquals("RUNNING", st.get("node-02"));
            assertEquals("SECONDARY", n3.role());

            // Caso 2: Detener el nuevo PRIMARY (node-02) vía updateNodeStatusInStateFile debe promover node-03
            byte[] afterStopN2 = JettraConfigValidator.updateNodeStatusInStateFile(stateFile, "node-02", "STOPPED", "test");
            assertNotNull(afterStopN2);
            Properties p2 = JettraConfigValidator.loadProperties(stateFile);
            List<JettraConfigValidator.ClusterNodeInfo> parsed2 = JettraConfigValidator.parseExplicitClusterNodes(p2);
            Map<String, String> st2 = JettraConfigValidator.parseClusterNodeStatuses(p2);

            assertEquals("SECONDARY", JettraConfigValidator.findNodeInCluster(parsed2, "node-02").role());
            assertEquals("PRIMARY", JettraConfigValidator.findNodeInCluster(parsed2, "node-03").role(),
                "node-03 debe asumir automáticamente el rol PRIMARY al detenerse node-02");
            assertEquals("RUNNING", st2.get("node-03"));
        } finally {
            JettraTestCleanup.deleteRecursively(tmp);
        }
    }
}
