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
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;

import static io.jettra.test.core.JettraAssert.*;

/**
 * Pruebas integrales de RF-82 para JettraStore:
 * - Acción-A Regla 1: SECONDARY iniciado sin PRIMARY activo asume rol PRIMARY.
 * - Acción-A Regla 2: PRIMARY iniciado cuando ya existe otro PRIMARY activo pasa a SECONDARY y sincroniza estado.
 * - Acción-A Alternativa-1: sin cluster-state.config previo, genera desde cluster.config y concilia según presencia de PRIMARY.
 * - Acción-A Alternativa-2: con cluster-state.config existente, sincroniza con PRIMARY activo (como SECONDARY) o asume PRIMARY si no hay líder activo.
 * - Acción-C: generación de copias secuenciales cluster-state.config.1, cluster-state.config.2, ... antes de reemplazar cluster-state.config.
 */
public class ClusterStartupRoleResolutionRf82Test {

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

    @Test
    @DisplayName("RF-82 Alternativa-1 y Regla 2: PRIMARY segundo nodo con cluster.config detecta PRIMARY activo, cambia a SECONDARY, sincroniza y crea .1")
    public void testAlternative1SecondPrimaryDemotesToSecondaryAndCreatesSequentialBackup() throws Exception {
        Path tempRoot = Files.createTempDirectory("jettra_rf82_alt1_regla2_");
        int g1 = findFreePort(), r1 = findFreePort();
        int g2 = findFreePort(), r2 = findFreePort();

        JettraStoreServer n1 = null;
        JettraStoreServer n2 = null;
        try {
            Path clusterCfg = tempRoot.resolve("cluster.config");
            Files.writeString(clusterCfg, String.format("""
                    cluster.name = rf82-alt1-cluster
                    cluster.node.1.id = node-01
                    cluster.node.1.role = PRIMARY
                    cluster.node.1.ip = 127.0.0.1
                    cluster.node.1.grpc.port = %d
                    cluster.node.1.rest.port = %d
                    cluster.node.2.id = node-02
                    cluster.node.2.role = PRIMARY
                    cluster.node.2.ip = 127.0.0.1
                    cluster.node.2.grpc.port = %d
                    cluster.node.2.rest.port = %d
                    """, g1, r1, g2, r2), StandardCharsets.UTF_8);

            // 1. node-01 arranca primero SIN cluster-state.config previo (Alternativa-1 -> consolida PRIMARY)
            Path n1StateDir = tempRoot.resolve("n1-state");
            Path n1StateFile = n1StateDir.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME);
            assertFalse(Files.exists(n1StateFile));

            Properties clusterProps1 = JettraConfigValidator.loadProperties(clusterCfg);
            n1 = new JettraStoreServer(new JettraStoreConfig(
                    baseProps("node-01", "PRIMARY", g1, r1, tempRoot.resolve("n1-data"), n1StateDir),
                    clusterProps1));
            n1.setClusterConfigFilePath(clusterCfg);
            n1.start();

            assertEquals(ClusterNode.Role.PRIMARY, n1.getConfig().getNodeRole(),
                    "Sin otro PRIMARY activo, node-01 debe consolidar rol PRIMARY");
            assertTrue(Files.exists(n1StateFile) && Files.size(n1StateFile) > 0,
                    "Alternativa-1 debe generar cluster-state.config desde cluster.config");

            // 2. node-02 arranca también configurado como PRIMARY y SIN cluster-state.config (solo cluster.config)
            Path n2StateDir = tempRoot.resolve("n2-state");
            Path n2StateFile = n2StateDir.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME);
            assertFalse(Files.exists(n2StateFile));

            Properties clusterProps2 = JettraConfigValidator.loadProperties(clusterCfg);
            n2 = new JettraStoreServer(new JettraStoreConfig(
                    baseProps("node-02", "PRIMARY", g2, r2, tempRoot.resolve("n2-data"), n2StateDir),
                    clusterProps2));
            n2.setClusterConfigFilePath(clusterCfg);
            n2.start();

            // Regla 2 + Alternativa-1 paso 3: node-02 debe convertirse en SECONDARY, sincronizar y respaldar semilla en .1
            assertEquals(ClusterNode.Role.SECONDARY, n2.getConfig().getNodeRole(),
                    "RF-82 Regla 2: si ya existe un PRIMARY activo, el nuevo nodo iniciado como PRIMARY debe convertirse en SECONDARY");
            assertTrue(Files.exists(n2StateFile), "node-02 debe almacenar cluster-state.config sincronizado");
            assertTrue(Files.exists(n2StateDir.resolve("cluster-state.config.1")),
                    "RF-82 Acción-C: al reemplazar cluster-state.config generado de semilla con el del PRIMARY, debe crear cluster-state.config.1");

            var n2Nodes = JettraConfigValidator.parseExplicitClusterNodes(JettraConfigValidator.loadProperties(n2StateFile));
            assertEquals("PRIMARY", JettraConfigValidator.findNodeInCluster(n2Nodes, "node-01").role());
            assertEquals("SECONDARY", JettraConfigValidator.findNodeInCluster(n2Nodes, "node-02").role());
        } finally {
            if (n2 != null) try { n2.stop(); } catch (Exception ignored) {}
            if (n1 != null) try { n1.stop(); } catch (Exception ignored) {}
            JettraTestCleanup.deleteRecursively(tempRoot);
        }
        assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g1, 2000));
        assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", r1, 2000));
        assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g2, 2000));
        assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", r2, 2000));
    }

    @Test
    @DisplayName("RF-82 Alternativa-2, Regla 1 y Acción-C: SECONDARY sin PRIMARY activo asume PRIMARY y genera copias .1 y .2; luego nodo reconectado pasa a SECONDARY")
    public void testAlternative2AndRule1SecondaryPromotesWhenNoPrimaryAndSequentialBackupsGrow() throws Exception {
        Path tempRoot = Files.createTempDirectory("jettra_rf82_alt2_regla1_");
        int g1 = findFreePort(), r1 = findFreePort();
        int g2 = findFreePort(), r2 = findFreePort();

        JettraStoreServer n2 = null;
        JettraStoreServer n1Restarted = null;
        try {
            // Preparar cluster-state.config previo en node-02 donde node-01 figuraba como PRIMARY (pero node-01 está apagado)
            Path n2StateDir = tempRoot.resolve("n2-state");
            Path n2StateFile = n2StateDir.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME);
            Files.createDirectories(n2StateDir);

            java.util.List<JettraConfigValidator.ClusterNodeInfo> prevNodes = java.util.List.of(
                    new JettraConfigValidator.ClusterNodeInfo("node-01", "PRIMARY", "127.0.0.1", g1, r1, tempRoot.resolve("n1-data").toString()),
                    new JettraConfigValidator.ClusterNodeInfo("node-02", "SECONDARY", "127.0.0.1", g2, r2, tempRoot.resolve("n2-data").toString())
            );
            java.util.Map<String, String> prevStatuses = new java.util.LinkedHashMap<>();
            prevStatuses.put("node-01", "RUNNING");
            prevStatuses.put("node-02", "RUNNING");
            byte[] initialBytes = JettraConfigValidator.buildCanonicalClusterStateBytes(
                    prevNodes, prevStatuses, null, 1L, "initial-seed");
            JettraConfigValidator.writeClusterConfigAtomically(n2StateFile, initialBytes);
            assertFalse(Files.exists(n2StateDir.resolve("cluster-state.config.1")));

            // 1. Iniciar node-02 como SECONDARY con cluster-state.config existente y SIN PRIMARY activo
            Properties n2StateProps = JettraConfigValidator.loadProperties(n2StateFile);
            n2 = new JettraStoreServer(new JettraStoreConfig(
                    baseProps("node-02", "SECONDARY", g2, r2, tempRoot.resolve("n2-data"), n2StateDir),
                    n2StateProps));
            n2.start();

            // Regla 1 + Alternativa-2 paso 3: node-02 debe asumir PRIMARY y generar cluster-state.config.1
            assertEquals(ClusterNode.Role.PRIMARY, n2.getConfig().getNodeRole(),
                    "RF-82 Regla 1: SECONDARY sin PRIMARY activo en clúster debe asumir rol PRIMARY");
            assertTrue(Files.exists(n2StateDir.resolve("cluster-state.config.1")),
                    "RF-82 Acción-C: al actualizar cluster-state.config existente debe crearse cluster-state.config.1");

            var updatedNodesAfterPromo = JettraConfigValidator.parseExplicitClusterNodes(JettraConfigValidator.loadProperties(n2StateFile));
            var updatedStatusesAfterPromo = JettraConfigValidator.parseClusterNodeStatuses(JettraConfigValidator.loadProperties(n2StateFile));
            assertEquals("PRIMARY", JettraConfigValidator.findNodeInCluster(updatedNodesAfterPromo, "node-02").role());
            assertEquals("SECONDARY", JettraConfigValidator.findNodeInCluster(updatedNodesAfterPromo, "node-01").role());
            assertEquals("STOPPED", updatedStatusesAfterPromo.get("node-01"));

            // 2. Ahora node-01 (con cluster-state.config previo donde él era PRIMARY) arranca mientras node-02 ya es PRIMARY activo
            Path n1StateDir = tempRoot.resolve("n1-state");
            Path n1StateFile = n1StateDir.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME);
            Files.createDirectories(n1StateDir);
            JettraConfigValidator.writeClusterConfigAtomically(n1StateFile, initialBytes);

            Properties n1OldProps = JettraConfigValidator.loadProperties(n1StateFile);
            n1Restarted = new JettraStoreServer(new JettraStoreConfig(
                    baseProps("node-01", "PRIMARY", g1, r1, tempRoot.resolve("n1-data"), n1StateDir),
                    n1OldProps));
            n1Restarted.start();

            // Alternativa-2 paso 2 + Regla 2: node-01 se conecta al PRIMARY activo (node-02), descarga estado, inicia como SECONDARY y genera respaldo .1
            assertEquals(ClusterNode.Role.SECONDARY, n1Restarted.getConfig().getNodeRole(),
                    "RF-82 Alternativa-2 / Regla 2: el antiguo PRIMARY al reiniciar con otro PRIMARY activo debe iniciar como SECONDARY");
            assertTrue(Files.exists(n1StateDir.resolve("cluster-state.config.1")),
                    "RF-82 Acción-C: node-01 debe respaldar su cluster-state.config previo como cluster-state.config.1");
            // Y node-02 al procesar la unión de node-01 actualiza su cluster-state.config, generando cluster-state.config.2
            assertTrue(Files.exists(n2StateDir.resolve("cluster-state.config.2")),
                    "RF-82 Acción-C: nueva actualización de cluster-state.config en node-02 debe generar cluster-state.config.2 de forma incremental");

            var n1SyncedNodes = JettraConfigValidator.parseExplicitClusterNodes(JettraConfigValidator.loadProperties(n1StateFile));
            assertEquals("PRIMARY", JettraConfigValidator.findNodeInCluster(n1SyncedNodes, "node-02").role());
            assertEquals("SECONDARY", JettraConfigValidator.findNodeInCluster(n1SyncedNodes, "node-01").role());
        } finally {
            if (n1Restarted != null) try { n1Restarted.stop(); } catch (Exception ignored) {}
            if (n2 != null) try { n2.stop(); } catch (Exception ignored) {}
            JettraTestCleanup.deleteRecursively(tempRoot);
        }
        assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g1, 2000));
        assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", r1, 2000));
        assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g2, 2000));
        assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", r2, 2000));
    }
}
