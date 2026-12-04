package io.jettra.store.core;

import io.jettra.store.JettraStoreServer;
import io.jettra.store.JettraTestCleanup;
import io.jettra.store.cluster.ClusterNode;
import io.jettra.store.cluster.JettraClusterProtocol;
import io.jettra.store.cluster.JettraClusterTransportServer;
import io.jettra.store.cluster.JettraRaftFrame;
import io.jettra.store.security.JettraSecurityManager;
import io.jettra.test.annotation.AfterAll;
import io.jettra.test.annotation.BeforeAll;
import io.jettra.test.annotation.DisplayName;
import io.jettra.test.annotation.Test;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import static io.jettra.test.core.JettraAssert.*;

/**
 * Pruebas integrales de replicación en tiempo real de {@code cluster-state.config}:
 * - Cada nodo guarda su copia en el directorio definido en {@code jettra.cluster_state_config_dir}
 *   de su archivo {@code config/microprofile-config.properties}.
 * - Siempre se toma desde el nodo {@code PRIMARY} activo (incluyendo auto-sanación en tiempo real vía heartbeat).
 * - Todos los cambios en el clúster (añadir, editar, detener, remover) se actualizan en el {@code PRIMARY}
 *   (incluso si la solicitud llega a un {@code SECONDARY}) y se replican en tiempo real a todos los nodos de la red.
 */
public class ClusterStatePrimaryRealTimeReplicationTest {

    private static JettraClusterStateBackupManager.BackupHandle stateBackup;

    @BeforeAll
    static void backupState() {
        stateBackup = JettraClusterStateBackupManager.protectConfigured();
    }

    @AfterAll
    static void restoreState() {
        try {
            JettraStoreServer.stopAllActiveServers();
            assertEquals(0, JettraStoreServer.getActiveServerCount());
            assertEquals(0, JettraClusterTransportServer.getActiveTransportCount());
        } finally {
            if (stateBackup != null) {
                stateBackup.close();
                stateBackup = null;
            }
        }
    }

    private static int freePort() throws Exception {
        try (ServerSocket ss = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            return ss.getLocalPort();
        }
    }

    private static Properties loadNodeMicroProfile(Path mpFile) {
        return JettraConfigValidator.loadProperties(mpFile);
    }

    private static Properties readStateProps(Path stateFile) throws Exception {
        Properties props = new Properties();
        try (var is = Files.newInputStream(stateFile)) {
            props.load(is);
        }
        return props;
    }

    private static boolean waitUntil(long timeoutMs, java.util.concurrent.Callable<Boolean> condition) throws Exception {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            try {
                if (Boolean.TRUE.equals(condition.call())) {
                    return true;
                }
            } catch (Exception ignored) {}
            Thread.sleep(60);
        }
        try {
            return Boolean.TRUE.equals(condition.call());
        } catch (Exception ignored) {
            return false;
        }
    }

    @Test
    @DisplayName("Cada nodo almacena cluster-state.config en jettra.cluster_state_config_dir desde config/microprofile-config.properties, toma siempre del PRIMARY y replica add/edit/stop/remove en tiempo real")
    public void testPerNodeStateDirPrimaryAuthoritativeAndAllClusterMutationsReplicatedRealTime() throws Exception {
        Path tmp = Files.createTempDirectory("jettra_rt_state_sync_");
        int g1 = freePort(), r1 = freePort();
        int g2 = freePort(), r2 = freePort();
        int g3 = freePort(), r3 = freePort();
        int g4 = freePort(), r4 = freePort();
        int r4Edited = freePort();

        Path n1CfgFile = tmp.resolve("node-01/config/microprofile-config.properties");
        Path n2CfgFile = tmp.resolve("node-02/config/microprofile-config.properties");
        Path n3CfgFile = tmp.resolve("node-03/config/microprofile-config.properties");
        Files.createDirectories(n1CfgFile.getParent());
        Files.createDirectories(n2CfgFile.getParent());
        Files.createDirectories(n3CfgFile.getParent());

        Path stateDir1 = tmp.resolve("node-01/state");
        Path stateDir2 = tmp.resolve("node-02/state");
        Path stateDir3 = tmp.resolve("node-03/state");

        Files.writeString(n1CfgFile, String.format("""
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
                """, g1, r1, tmp.resolve("node-01/data"), stateDir1), StandardCharsets.UTF_8);

        Files.writeString(n2CfgFile, String.format("""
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
                """, g2, r2, g1, tmp.resolve("node-02/data"), stateDir2), StandardCharsets.UTF_8);

        Files.writeString(n3CfgFile, String.format("""
                cluster.node.id=node-03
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
                """, g3, r3, g1, tmp.resolve("node-03/data"), stateDir3), StandardCharsets.UTF_8);

        JettraStoreServer n1 = null, n2 = null, n3 = null;
        try {
            // 1. Iniciar PRIMARY (node-01) leyendo jettra.cluster_state_config_dir de su config/microprofile-config.properties
            n1 = new JettraStoreServer(new JettraStoreConfig(loadNodeMicroProfile(n1CfgFile)));
            n1.start();

            Path stateFile1 = stateDir1.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME);
            Path stateFile2 = stateDir2.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME);
            Path stateFile3 = stateDir3.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME);

            assertTrue(Files.isDirectory(stateDir1) && Files.exists(stateFile1),
                    "PRIMARY debe crear su directorio jettra.cluster_state_config_dir y guardar cluster-state.config");

            // 2. Iniciar node-02 y node-03 SIN cluster-state.config local -> deben tomarlo del PRIMARY
            n2 = new JettraStoreServer(new JettraStoreConfig(loadNodeMicroProfile(n2CfgFile)));
            n2.start();
            n3 = new JettraStoreServer(new JettraStoreConfig(loadNodeMicroProfile(n3CfgFile)));
            n3.start();

            assertTrue(waitUntil(3000, () -> Files.exists(stateFile2) && Files.exists(stateFile3)
                    && JettraConfigValidator.parseExplicitClusterNodes(readStateProps(stateFile1)).size() == 3
                    && JettraConfigValidator.parseExplicitClusterNodes(readStateProps(stateFile2)).size() == 3
                    && JettraConfigValidator.parseExplicitClusterNodes(readStateProps(stateFile3)).size() == 3),
                    "Todos los nodos deben converger a los 3 nodos tomando cluster-state.config del PRIMARY");

            // 3. AÑADIR: añadir node-04 en PRIMARY -> se actualiza en PRIMARY y se replica a node-02 y node-03 en tiempo real
            byte[] afterAdd = n1.addClusterNode("node-04", "SECONDARY", "127.0.0.1", g4, r4);
            assertNotNull(afterAdd);

            assertTrue(waitUntil(3000, () -> {
                var p1 = JettraConfigValidator.parseExplicitClusterNodes(readStateProps(stateFile1));
                var p2 = JettraConfigValidator.parseExplicitClusterNodes(readStateProps(stateFile2));
                var p3 = JettraConfigValidator.parseExplicitClusterNodes(readStateProps(stateFile3));
                return JettraConfigValidator.findNodeInCluster(p1, "node-04") != null
                        && JettraConfigValidator.findNodeInCluster(p2, "node-04") != null
                        && JettraConfigValidator.findNodeInCluster(p3, "node-04") != null;
            }), "AÑADIR node-04 en PRIMARY debe replicarse en tiempo real a node-02 y node-03");

            // 4. EDITAR: editar node-04 enviando el cambio desde SECONDARY (node-02) -> debe delegarse al PRIMARY
            //    y replicarse desde el PRIMARY hacia node-01, node-02 y node-03 en tiempo real
            byte[] afterEdit = n2.editClusterNode("node-04", "SECONDARY", "127.0.0.1", g4, r4Edited, "RUNNING");
            assertNotNull(afterEdit);

            assertTrue(waitUntil(3000, () -> {
                var c1 = JettraConfigValidator.findNodeInCluster(
                        JettraConfigValidator.parseExplicitClusterNodes(readStateProps(stateFile1)), "node-04");
                var c2 = JettraConfigValidator.findNodeInCluster(
                        JettraConfigValidator.parseExplicitClusterNodes(readStateProps(stateFile2)), "node-04");
                var c3 = JettraConfigValidator.findNodeInCluster(
                        JettraConfigValidator.parseExplicitClusterNodes(readStateProps(stateFile3)), "node-04");
                return c1 != null && c1.restPort() == r4Edited
                        && c2 != null && c2.restPort() == r4Edited
                        && c3 != null && c3.restPort() == r4Edited;
            }), "EDITAR node-04 (vía SECONDARY->PRIMARY) debe actualizarse en PRIMARY y replicarse a todos los nodos");

            // 5. DETENER: detener node-04 en PRIMARY -> estado STOPPED replicado a todos los nodos
            byte[] afterStop = n1.stopClusterNode("node-04");
            assertNotNull(afterStop);

            assertTrue(waitUntil(3000, () -> {
                var s1 = JettraConfigValidator.parseClusterNodeStatuses(readStateProps(stateFile1));
                var s2 = JettraConfigValidator.parseClusterNodeStatuses(readStateProps(stateFile2));
                var s3 = JettraConfigValidator.parseClusterNodeStatuses(readStateProps(stateFile3));
                return "STOPPED".equalsIgnoreCase(s1.get("node-04"))
                        && "STOPPED".equalsIgnoreCase(s2.get("node-04"))
                        && "STOPPED".equalsIgnoreCase(s3.get("node-04"));
            }), "DETENER node-04 debe actualizar status=STOPPED en PRIMARY y replicarse a todos los nodos");

            // 6. REMOVER: remover node-04 en PRIMARY -> desaparece de PRIMARY, node-02 y node-03 en tiempo real
            byte[] afterRemove = n1.removeClusterNode("node-04");
            assertNotNull(afterRemove);

            assertTrue(waitUntil(3000, () -> {
                var p1 = JettraConfigValidator.parseExplicitClusterNodes(readStateProps(stateFile1));
                var p2 = JettraConfigValidator.parseExplicitClusterNodes(readStateProps(stateFile2));
                var p3 = JettraConfigValidator.parseExplicitClusterNodes(readStateProps(stateFile3));
                return JettraConfigValidator.findNodeInCluster(p1, "node-04") == null
                        && JettraConfigValidator.findNodeInCluster(p2, "node-04") == null
                        && JettraConfigValidator.findNodeInCluster(p3, "node-04") == null
                        && p1.size() == 3 && p2.size() == 3 && p3.size() == 3;
            }), "REMOVER node-04 en PRIMARY debe replicarse en tiempo real a todos los nodos");

            // 7. AUTO-SANACIÓN EN TIEMPO REAL VÍA HEARTBEAT:
            //    Si el archivo cluster-state.config de node-03 se elimina del disco, el siguiente heartbeat del PRIMARY
            //    debe detectar la ausencia/divergencia y descargarlo de nuevo directamente desde el PRIMARY.
            Files.deleteIfExists(stateFile3);
            assertFalse(Files.exists(stateFile3));

            assertTrue(waitUntil(3000, () -> Files.exists(stateFile3)
                    && Files.size(stateFile3) > 0
                    && JettraConfigValidator.computeClusterStateSignature(Files.readAllBytes(stateFile1))
                            .equals(JettraConfigValidator.computeClusterStateSignature(Files.readAllBytes(stateFile3)))),
                    "Si cluster-state.config de un SECONDARY se borra o diverge, debe restaurarse automáticamente desde el PRIMARY en tiempo real");

            // 8. DETECCIÓN DE PARADA DE NODO SECONDARY: al detener node-03 limpiamente,
            //    PRIMARY actualiza node-03=STOPPED y lo replica a node-02 en tiempo real.
            n3.stop();
            n3 = null;

            assertTrue(waitUntil(3000, () -> {
                var s1 = JettraConfigValidator.parseClusterNodeStatuses(readStateProps(stateFile1));
                var s2 = JettraConfigValidator.parseClusterNodeStatuses(readStateProps(stateFile2));
                return "STOPPED".equalsIgnoreCase(s1.get("node-03"))
                        && "STOPPED".equalsIgnoreCase(s2.get("node-03"));
            }), "Al detener node-03, PRIMARY debe marcarlo STOPPED y replicarlo en tiempo real a node-02");
        } finally {
            if (n3 != null) try { n3.stop(); } catch (Exception ignored) {}
            if (n2 != null) try { n2.stop(); } catch (Exception ignored) {}
            if (n1 != null) try { n1.stop(); } catch (Exception ignored) {}
            JettraTestCleanup.deleteRecursively(tmp);
        }
        assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g1, 2000));
        assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", r1, 2000));
        assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g2, 2000));
        assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", r2, 2000));
        assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g3, 2000));
        assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", r3, 2000));
    }

    @Test
    @DisplayName("Edición enviada por cliente externo (REST /api/v1/cluster/nodes o Raft TYPE_SYNC_CLUSTER_CONFIG) a un SECONDARY se enruta al PRIMARY y se replica con versión incrementada a toda la red")
    public void testExternalClientEditSentToSecondaryRoutesThroughPrimaryAndReplicates() throws Exception {
        Path tmp = Files.createTempDirectory("jettra_rt_sec_fwd_");
        int g1 = freePort(), r1 = freePort();
        int g2 = freePort(), r2 = freePort();
        int g3 = freePort(), r3 = freePort();
        int g5 = freePort(), r5 = freePort(), r5Edited = freePort();

        Path d1 = tmp.resolve("d1-state"), d2 = tmp.resolve("d2-state"), d3 = tmp.resolve("d3-state");
        var topo = List.of(
                new JettraConfigValidator.ClusterNodeInfo("node-01", "PRIMARY", "127.0.0.1", g1, r1, tmp.resolve("n1-data").toString()),
                new JettraConfigValidator.ClusterNodeInfo("node-02", "SECONDARY", "127.0.0.1", g2, r2, tmp.resolve("n2-data").toString()),
                new JettraConfigValidator.ClusterNodeInfo("node-03", "SECONDARY", "127.0.0.1", g3, r3, tmp.resolve("n3-data").toString())
        );
        byte[] initBytes = JettraConfigValidator.buildCanonicalClusterStateBytes(
                topo, Map.of("node-01", "RUNNING", "node-02", "RUNNING", "node-03", "RUNNING"), null, 1L, "init");
        Files.createDirectories(d1); Files.createDirectories(d2); Files.createDirectories(d3);
        Path sf1 = d1.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME);
        Path sf2 = d2.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME);
        Path sf3 = d3.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME);
        JettraConfigValidator.writeClusterConfigAtomically(sf1, initBytes);
        JettraConfigValidator.writeClusterConfigAtomically(sf2, initBytes);
        JettraConfigValidator.writeClusterConfigAtomically(sf3, initBytes);

        Properties p1 = new Properties();
        p1.setProperty("cluster.node.id", "node-01"); p1.setProperty("cluster.node.role", "PRIMARY");
        p1.setProperty("cluster.node.ip", "127.0.0.1"); p1.setProperty("cluster.node.grpc.port", String.valueOf(g1));
        p1.setProperty("cluster.node.rest.port", String.valueOf(r1)); p1.setProperty("cluster.multinode.active", "on");
        p1.setProperty("jettra.storage.path", tmp.resolve("n1-data").toString());
        p1.setProperty("jettra.cluster_state_config_dir", d1.toString());
        p1.setProperty("jettra.storage.mode", "JVM_RAM"); p1.setProperty("jettrapolice.active", "false");

        Properties p2 = new Properties();
        p2.setProperty("cluster.node.id", "node-02"); p2.setProperty("cluster.node.role", "SECONDARY");
        p2.setProperty("cluster.node.ip", "127.0.0.1"); p2.setProperty("cluster.node.grpc.port", String.valueOf(g2));
        p2.setProperty("cluster.node.rest.port", String.valueOf(r2)); p2.setProperty("cluster.multinode.active", "on");
        p2.setProperty("jettra.storage.path", tmp.resolve("n2-data").toString());
        p2.setProperty("jettra.cluster_state_config_dir", d2.toString());
        p2.setProperty("jettra.storage.mode", "JVM_RAM"); p2.setProperty("jettrapolice.active", "false");

        Properties p3 = new Properties();
        p3.setProperty("cluster.node.id", "node-03"); p3.setProperty("cluster.node.role", "SECONDARY");
        p3.setProperty("cluster.node.ip", "127.0.0.1"); p3.setProperty("cluster.node.grpc.port", String.valueOf(g3));
        p3.setProperty("cluster.node.rest.port", String.valueOf(r3)); p3.setProperty("cluster.multinode.active", "on");
        p3.setProperty("jettra.storage.path", tmp.resolve("n3-data").toString());
        p3.setProperty("jettra.cluster_state_config_dir", d3.toString());
        p3.setProperty("jettra.storage.mode", "JVM_RAM"); p3.setProperty("jettrapolice.active", "false");

        JettraStoreServer n1 = null, n2 = null, n3 = null;
        try {
            n1 = new JettraStoreServer(new JettraStoreConfig(p1, JettraConfigValidator.loadProperties(sf1)));
            n1.start();
            n2 = new JettraStoreServer(new JettraStoreConfig(p2, JettraConfigValidator.loadProperties(sf2)));
            n2.start();
            n3 = new JettraStoreServer(new JettraStoreConfig(p3, JettraConfigValidator.loadProperties(sf3)));
            n3.start();

            // 1. Enviar POST /api/v1/cluster/nodes (ADD node-05) al puerto REST del SECONDARY (node-02)
            String tokenOnN2 = n2.getSecurityManager().authenticate("admin", JettraSecurityManager.DEFAULT_ADMIN_PASS);
            HttpClient http = HttpClient.newHttpClient();
            HttpResponse<String> addResp = http.send(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + r2 + "/api/v1/cluster/nodes"))
                            .header("Authorization", "Bearer " + tokenOnN2)
                            .header("Content-Type", "application/json")
                            .POST(HttpRequest.BodyPublishers.ofString(String.format(
                                    "{\"id\":\"node-05\",\"role\":\"SECONDARY\",\"ip\":\"127.0.0.1\",\"grpcPort\":%d,\"restPort\":%d}",
                                    g5, r5)))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(200, addResp.statusCode(), "POST /api/v1/cluster/nodes en SECONDARY debe reenviarse a PRIMARY: " + addResp.body());

            assertTrue(waitUntil(3000, () ->
                    JettraConfigValidator.findNodeInCluster(JettraConfigValidator.parseExplicitClusterNodes(readStateProps(sf1)), "node-05") != null
                    && JettraConfigValidator.findNodeInCluster(JettraConfigValidator.parseExplicitClusterNodes(readStateProps(sf2)), "node-05") != null
                    && JettraConfigValidator.findNodeInCluster(JettraConfigValidator.parseExplicitClusterNodes(readStateProps(sf3)), "node-05") != null),
                    "Alta enviada a SECONDARY debe aplicarse en PRIMARY y replicarse a node-01, node-02 y node-03");

            // 2. Enviar trama Raft TYPE_SYNC_CLUSTER_CONFIG (edición manual sin incrementar version) al SECONDARY (node-02)
            String currentContent = Files.readString(sf1, StandardCharsets.UTF_8);
            long versionBeforeEdit = JettraConfigValidator.parseClusterStateVersion(readStateProps(sf1));
            String editedContent = currentContent.replace("= " + r5, "= " + r5Edited);
            byte[] editedBytes = editedContent.getBytes(StandardCharsets.UTF_8);

            try (Socket s = new Socket()) {
                s.connect(new InetSocketAddress("127.0.0.1", g2), 1000);
                s.setSoTimeout(3000);
                try (var bos = new BufferedOutputStream(s.getOutputStream(), 8192);
                     var bis = new BufferedInputStream(s.getInputStream(), 8192)) {
                    JettraClusterProtocol.writeFrame(bos, JettraRaftFrame.syncClusterConfig(1L, "external-editor", editedBytes));
                    JettraRaftFrame ack = JettraClusterProtocol.readFrame(bis);
                    assertNotNull(ack);
                    assertNotEquals(JettraRaftFrame.TYPE_NACK, ack.frameType(), "Edición enviada al SECONDARY debe reenviarse y aceptarse en PRIMARY");
                }
            }

            assertTrue(waitUntil(3000, () -> {
                Properties rp1 = readStateProps(sf1);
                Properties rp2 = readStateProps(sf2);
                Properties rp3 = readStateProps(sf3);
                var c1 = JettraConfigValidator.findNodeInCluster(JettraConfigValidator.parseExplicitClusterNodes(rp1), "node-05");
                var c2 = JettraConfigValidator.findNodeInCluster(JettraConfigValidator.parseExplicitClusterNodes(rp2), "node-05");
                var c3 = JettraConfigValidator.findNodeInCluster(JettraConfigValidator.parseExplicitClusterNodes(rp3), "node-05");
                long v1 = JettraConfigValidator.parseClusterStateVersion(rp1);
                long v2 = JettraConfigValidator.parseClusterStateVersion(rp2);
                long v3 = JettraConfigValidator.parseClusterStateVersion(rp3);
                return c1 != null && c1.restPort() == r5Edited
                        && c2 != null && c2.restPort() == r5Edited
                        && c3 != null && c3.restPort() == r5Edited
                        && v1 > versionBeforeEdit && v1 == v2 && v2 == v3;
            }), "Edición sin bump de versión enviada a SECONDARY debe incrementar cluster.state.version en PRIMARY y replicarse exactamente a todos los nodos");
        } finally {
            if (n3 != null) try { n3.stop(); } catch (Exception ignored) {}
            if (n2 != null) try { n2.stop(); } catch (Exception ignored) {}
            if (n1 != null) try { n1.stop(); } catch (Exception ignored) {}
            JettraTestCleanup.deleteRecursively(tmp);
        }
        assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g1, 2000));
        assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", r1, 2000));
        assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g2, 2000));
        assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", r2, 2000));
        assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g3, 2000));
        assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", r3, 2000));
    }
}
