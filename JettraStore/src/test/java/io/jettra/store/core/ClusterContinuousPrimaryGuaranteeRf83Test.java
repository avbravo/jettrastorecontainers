package io.jettra.store.core;

import io.jettra.store.JettraStoreServer;
import io.jettra.store.JettraTestCleanup;
import io.jettra.store.cluster.ClusterNode;
import io.jettra.test.annotation.AfterAll;
import io.jettra.test.annotation.BeforeAll;
import io.jettra.test.annotation.DisplayName;
import io.jettra.test.annotation.Test;

import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static io.jettra.test.core.JettraAssert.*;

/**
 * Pruebas unitarias y de integración con JettraTest para RF-83:
 * Garantía de liderazgo PRIMARY continuo y prevención del escenario en que
 * todos los nodos queden simultáneamente en SECONDARY.
 */
public class ClusterContinuousPrimaryGuaranteeRf83Test {

    private static JettraClusterStateBackupManager.BackupHandle backupHandle;

    @BeforeAll
    static void protectStateBeforeSuite() {
        backupHandle = JettraClusterStateBackupManager.protectConfigured();
    }

    @AfterAll
    static void restoreStateAfterSuite() {
        try {
            JettraStoreServer.stopAllActiveServers();
        } finally {
            if (backupHandle != null) {
                backupHandle.close();
                backupHandle = null;
            }
        }
    }

    private static int findFreePort() throws Exception {
        try (ServerSocket socket = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            return socket.getLocalPort();
        }
    }

    private static Properties baseProps(
            String nodeId, String role, int grpcPort, int restPort, Path storageDir, Path stateDir) {
        Properties p = new Properties();
        p.setProperty("cluster.node.id", nodeId);
        p.setProperty("cluster.node.role", role);
        p.setProperty("jettra.node.ip", "127.0.0.1");
        p.setProperty("jettra.network.grpc.port", String.valueOf(grpcPort));
        p.setProperty("jettra.network.rest.port", String.valueOf(restPort));
        p.setProperty("jettra.storage.path", storageDir.toAbsolutePath().toString());
        p.setProperty("jettra.cluster_state_config_dir", stateDir.toAbsolutePath().toString());
        p.setProperty("jettra.storage.mode", "JVM_RAM");
        p.setProperty("cluster.multinode.active", "on");
        p.setProperty("jettrapolice.active", "false");
        return p;
    }

    private static List<JettraConfigValidator.ClusterNodeInfo> threeNodeTopology(
            Path root, int g1, int r1, int g2, int r2, int g3, int r3,
            String role1, String role2, String role3) {
        return List.of(
                new JettraConfigValidator.ClusterNodeInfo("node-01", role1, "127.0.0.1", g1, r1, root.resolve("n1-data").toString()),
                new JettraConfigValidator.ClusterNodeInfo("node-02", role2, "127.0.0.1", g2, r2, root.resolve("n2-data").toString()),
                new JettraConfigValidator.ClusterNodeInfo("node-03", role3, "127.0.0.1", g3, r3, root.resolve("n3-data").toString())
        );
    }

    private static int countPrimaries(List<JettraStoreServer> servers) {
        int c = 0;
        for (JettraStoreServer s : servers) {
            if (s != null && s.isRunning() && s.getConfig().getNodeRole() == ClusterNode.Role.PRIMARY) {
                c++;
            }
        }
        return c;
    }

    @Test
    @DisplayName("RF-83.1: Arranque simultáneo de 3 nodos todos como SECONDARY converge determinísticamente a exactamente 1 PRIMARY y 2 SECONDARY")
    public void testSimultaneousStartAllSecondaryConvergesToSinglePrimary() throws Exception {
        Path tempRoot = Files.createTempDirectory("jettra_rf83_sim_sec_");
        int g1 = findFreePort(), r1 = findFreePort();
        int g2 = findFreePort(), r2 = findFreePort();
        int g3 = findFreePort(), r3 = findFreePort();

        JettraStoreServer s1 = null, s2 = null, s3 = null;
        try {
            var nodesAllSec = threeNodeTopology(tempRoot, g1, r1, g2, r2, g3, r3, "SECONDARY", "SECONDARY", "SECONDARY");
            Map<String, String> statuses = Map.of("node-01", "RUNNING", "node-02", "RUNNING", "node-03", "RUNNING");
            byte[] allSecState = JettraConfigValidator.buildCanonicalClusterStateBytes(nodesAllSec, statuses, null, 1L, "rf83-init");

            Path d1 = tempRoot.resolve("s1-state"), d2 = tempRoot.resolve("s2-state"), d3 = tempRoot.resolve("s3-state");
            Files.createDirectories(d1); Files.createDirectories(d2); Files.createDirectories(d3);
            JettraConfigValidator.writeClusterConfigAtomically(d1.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME), allSecState);
            JettraConfigValidator.writeClusterConfigAtomically(d2.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME), allSecState);
            JettraConfigValidator.writeClusterConfigAtomically(d3.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME), allSecState);

            s1 = new JettraStoreServer(new JettraStoreConfig(
                    baseProps("node-01", "SECONDARY", g1, r1, tempRoot.resolve("n1-data"), d1),
                    JettraConfigValidator.loadProperties(d1.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME))));
            s2 = new JettraStoreServer(new JettraStoreConfig(
                    baseProps("node-02", "SECONDARY", g2, r2, tempRoot.resolve("n2-data"), d2),
                    JettraConfigValidator.loadProperties(d2.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME))));
            s3 = new JettraStoreServer(new JettraStoreConfig(
                    baseProps("node-03", "SECONDARY", g3, r3, tempRoot.resolve("n3-data"), d3),
                    JettraConfigValidator.loadProperties(d3.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME))));

            CountDownLatch gate = new CountDownLatch(1);
            AtomicReference<Throwable> startErr = new AtomicReference<>();
            JettraStoreServer ref1 = s1, ref2 = s2, ref3 = s3;
            Thread t1 = Thread.ofVirtual().start(() -> {
                try { gate.await(); ref1.start(); } catch (Throwable t) { startErr.compareAndSet(null, t); }
            });
            Thread t2 = Thread.ofVirtual().start(() -> {
                try { gate.await(); ref2.start(); } catch (Throwable t) { startErr.compareAndSet(null, t); }
            });
            Thread t3 = Thread.ofVirtual().start(() -> {
                try { gate.await(); ref3.start(); } catch (Throwable t) { startErr.compareAndSet(null, t); }
            });
            gate.countDown();
            t1.join(5000); t2.join(5000); t3.join(5000);
            assertNull(startErr.get(), "No debe haber errores al iniciar nodos simultáneamente");

            List<JettraStoreServer> active = List.of(s1, s2, s3);
            long deadline = System.currentTimeMillis() + 6000;
            boolean converged = false;
            while (System.currentTimeMillis() < deadline) {
                if (countPrimaries(active) == 1) {
                    // Verificar estabilidad durante 500ms tras converger
                    Thread.sleep(500);
                    if (countPrimaries(active) == 1) {
                        converged = true;
                        break;
                    }
                }
                Thread.sleep(150);
            }
            assertTrue(converged,
                    "RF-83: arranque simultáneo sin PRIMARY debe converger y mantenerse en exactamente 1 PRIMARY (actual="
                            + countPrimaries(active) + ")");
        } finally {
            if (s3 != null) try { s3.stop(); } catch (Exception ignored) {}
            if (s2 != null) try { s2.stop(); } catch (Exception ignored) {}
            if (s1 != null) try { s1.stop(); } catch (Exception ignored) {}
            JettraTestCleanup.deleteRecursively(tempRoot);
        }
        assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g1, 2000));
        assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g2, 2000));
        assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g3, 2000));
    }

    @Test
    @DisplayName("RF-83.2: Conflicto simultáneo dual-PRIMARY y recuperación desde estado anómalo todos-SECONDARY garantizan único PRIMARY")
    public void testDualPrimaryConflictNeverDemotesBothToSecondaryAndAllSecondarySelfHeals() throws Exception {
        Path tempRoot = Files.createTempDirectory("jettra_rf83_split_heal_");
        int g1 = findFreePort(), r1 = findFreePort();
        int g2 = findFreePort(), r2 = findFreePort();

        JettraStoreServer n1 = null, n2 = null;
        try {
            var topo = List.of(
                    new JettraConfigValidator.ClusterNodeInfo("node-01", "PRIMARY", "127.0.0.1", g1, r1, tempRoot.resolve("n1-data").toString()),
                    new JettraConfigValidator.ClusterNodeInfo("node-02", "SECONDARY", "127.0.0.1", g2, r2, tempRoot.resolve("n2-data").toString())
            );
            Map<String, String> statuses = Map.of("node-01", "RUNNING", "node-02", "RUNNING");
            byte[] initBytes = JettraConfigValidator.buildCanonicalClusterStateBytes(topo, statuses, null, 1L, "rf83-dual");

            Path d1 = tempRoot.resolve("d1-state"), d2 = tempRoot.resolve("d2-state");
            Files.createDirectories(d1); Files.createDirectories(d2);
            JettraConfigValidator.writeClusterConfigAtomically(d1.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME), initBytes);
            JettraConfigValidator.writeClusterConfigAtomically(d2.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME), initBytes);

            n1 = new JettraStoreServer(new JettraStoreConfig(
                    baseProps("node-01", "PRIMARY", g1, r1, tempRoot.resolve("n1-data"), d1),
                    JettraConfigValidator.loadProperties(d1.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME))));
            n1.start();

            n2 = new JettraStoreServer(new JettraStoreConfig(
                    baseProps("node-02", "SECONDARY", g2, r2, tempRoot.resolve("n2-data"), d2),
                    JettraConfigValidator.loadProperties(d2.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME))));
            n2.start();

            // 1. Simular split-brain cruzado con mismo término (1): antes ambos se degradaban a SECONDARY
            n2.getConfig().setNodeRole(ClusterNode.Role.PRIMARY);
            n1.handleNewLeaderPromoted("node-02", 1L);
            n2.handleNewLeaderPromoted("node-01", 1L);

            long dualDeadline = System.currentTimeMillis() + 4000;
            while (System.currentTimeMillis() < dualDeadline && countPrimaries(List.of(n1, n2)) != 1) {
                Thread.sleep(100);
            }
            assertEquals(1, countPrimaries(List.of(n1, n2)),
                    "RF-83: resolución de conflicto dual-PRIMARY jamás debe degradar a ambos nodos a SECONDARY");

            // 2. Forzar anomalía extrema donde todos quedan en SECONDARY y verificar auto-curación del watchdog
            n1.getConfig().setNodeRole(ClusterNode.Role.SECONDARY);
            n2.getConfig().setNodeRole(ClusterNode.Role.SECONDARY);

            long healDeadline = System.currentTimeMillis() + 5000;
            while (System.currentTimeMillis() < healDeadline && countPrimaries(List.of(n1, n2)) != 1) {
                Thread.sleep(150);
            }
            assertEquals(1, countPrimaries(List.of(n1, n2)),
                    "RF-83: ante anomalía de todos los nodos en SECONDARY, el supervisor debe restaurar exactamente 1 PRIMARY activo");
        } finally {
            if (n2 != null) try { n2.stop(); } catch (Exception ignored) {}
            if (n1 != null) try { n1.stop(); } catch (Exception ignored) {}
            JettraTestCleanup.deleteRecursively(tempRoot);
        }
        assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g1, 2000));
        assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g2, 2000));
    }

    @Test
    @DisplayName("RF-83.3: Caídas encadenadas de PRIMARY y recuperación/reinicio conservan siempre 1 PRIMARY activo mientras haya nodos sanos")
    public void testCascadingPrimaryFailuresAndRecoveryMaintainContinuousPrimary() throws Exception {
        Path tempRoot = Files.createTempDirectory("jettra_rf83_cascade_");
        int g1 = findFreePort(), r1 = findFreePort();
        int g2 = findFreePort(), r2 = findFreePort();
        int g3 = findFreePort(), r3 = findFreePort();

        JettraStoreServer n1 = null, n2 = null, n3 = null, n1Restarted = null;
        try {
            var topo = threeNodeTopology(tempRoot, g1, r1, g2, r2, g3, r3, "PRIMARY", "SECONDARY", "SECONDARY");
            Map<String, String> statuses = Map.of("node-01", "RUNNING", "node-02", "RUNNING", "node-03", "RUNNING");
            byte[] initBytes = JettraConfigValidator.buildCanonicalClusterStateBytes(topo, statuses, null, 1L, "rf83-cascade");

            Path d1 = tempRoot.resolve("d1-state"), d2 = tempRoot.resolve("d2-state"), d3 = tempRoot.resolve("d3-state");
            Files.createDirectories(d1); Files.createDirectories(d2); Files.createDirectories(d3);
            JettraConfigValidator.writeClusterConfigAtomically(d1.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME), initBytes);
            JettraConfigValidator.writeClusterConfigAtomically(d2.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME), initBytes);
            JettraConfigValidator.writeClusterConfigAtomically(d3.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME), initBytes);

            n1 = new JettraStoreServer(new JettraStoreConfig(
                    baseProps("node-01", "PRIMARY", g1, r1, tempRoot.resolve("n1-data"), d1),
                    JettraConfigValidator.loadProperties(d1.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME))));
            n1.start();

            n2 = new JettraStoreServer(new JettraStoreConfig(
                    baseProps("node-02", "SECONDARY", g2, r2, tempRoot.resolve("n2-data"), d2),
                    JettraConfigValidator.loadProperties(d2.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME))));
            n2.start();

            n3 = new JettraStoreServer(new JettraStoreConfig(
                    baseProps("node-03", "SECONDARY", g3, r3, tempRoot.resolve("n3-data"), d3),
                    JettraConfigValidator.loadProperties(d3.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME))));
            n3.start();

            assertEquals(ClusterNode.Role.PRIMARY, n1.getConfig().getNodeRole());
            assertEquals(ClusterNode.Role.SECONDARY, n2.getConfig().getNodeRole());
            assertEquals(ClusterNode.Role.SECONDARY, n3.getConfig().getNodeRole());

            // 1. Cae el PRIMARY inicial (node-01) -> debe quedar exactamente 1 PRIMARY entre node-02 y node-03
            n1.stop();
            n1 = null;

            long firstFailoverDeadline = System.currentTimeMillis() + 6000;
            while (System.currentTimeMillis() < firstFailoverDeadline && countPrimaries(List.of(n2, n3)) != 1) {
                Thread.sleep(150);
            }
            assertEquals(1, countPrimaries(List.of(n2, n3)),
                    "Tras caída de node-01 debe existir exactamente 1 PRIMARY activo entre los supervivientes");

            // 2. Cae también el segundo PRIMARY -> el último nodo activo (node-03 o node-02) debe asumir PRIMARY
            JettraStoreServer secondPrimary = (n2.getConfig().getNodeRole() == ClusterNode.Role.PRIMARY) ? n2 : n3;
            JettraStoreServer lastSurvivor = (secondPrimary == n2) ? n3 : n2;
            secondPrimary.stop();
            if (secondPrimary == n2) n2 = null; else n3 = null;

            long secondFailoverDeadline = System.currentTimeMillis() + 6000;
            while (System.currentTimeMillis() < secondFailoverDeadline
                    && lastSurvivor.getConfig().getNodeRole() != ClusterNode.Role.PRIMARY) {
                Thread.sleep(150);
            }
            assertEquals(ClusterNode.Role.PRIMARY, lastSurvivor.getConfig().getNodeRole(),
                    "El último nodo activo disponible debe asumir liderazgo PRIMARY");

            // 3. Reiniciar node-01 -> debe incorporarse como SECONDARY sin desplazar al PRIMARY activo
            n1Restarted = new JettraStoreServer(new JettraStoreConfig(
                    baseProps("node-01", "PRIMARY", g1, r1, tempRoot.resolve("n1-data"), d1),
                    JettraConfigValidator.loadProperties(d1.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME))));
            n1Restarted.start();

            long rejoinDeadline = System.currentTimeMillis() + 3000;
            while (System.currentTimeMillis() < rejoinDeadline
                    && countPrimaries(List.of(lastSurvivor, n1Restarted)) != 1) {
                Thread.sleep(100);
            }
            assertEquals(ClusterNode.Role.PRIMARY, lastSurvivor.getConfig().getNodeRole(),
                    "El PRIMARY activo debe conservar liderazgo al reconectarse node-01");
            assertEquals(ClusterNode.Role.SECONDARY, n1Restarted.getConfig().getNodeRole(),
                    "El nodo reconectado debe operar como SECONDARY manteniendo 1 único PRIMARY");
        } finally {
            if (n1Restarted != null) try { n1Restarted.stop(); } catch (Exception ignored) {}
            if (n3 != null) try { n3.stop(); } catch (Exception ignored) {}
            if (n2 != null) try { n2.stop(); } catch (Exception ignored) {}
            if (n1 != null) try { n1.stop(); } catch (Exception ignored) {}
            JettraTestCleanup.deleteRecursively(tempRoot);
        }
        assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g1, 2000));
        assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g2, 2000));
        assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g3, 2000));
    }
}
