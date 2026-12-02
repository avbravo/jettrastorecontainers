package io.jettra.store.explorer;

import io.jettra.store.JettraStoreServer;
import io.jettra.store.core.JettraClusterStateBackupManager;
import io.jettra.store.core.JettraConfigValidator;
import io.jettra.store.core.JettraStoreConfig;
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
import java.util.Properties;

/**
 * Pruebas JettraTest para RF-32 en JettraStoreExplorer:
 * - Persistencia atómica en <jettra.cluster_state_config_dir>/cluster-state.config desde JettraStorePlugin
 * - Sincronización/replicación hacia PRIMARY y SECONDARY sin alterar cluster.config estático
 * - Lectura prioritaria desde el estado persistente del PRIMARY en fetchPrimaryClusterConfig()
 */
public class ClusterStateExplorerTest {

    private static JettraClusterStateBackupManager.BackupHandle suiteStateBackup;

    @BeforeAll
    public static void backupConfiguredState() {
        suiteStateBackup = JettraClusterStateBackupManager.protectConfigured();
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
    @DisplayName("RF-32: JettraStorePlugin guarda y sincroniza cluster-state.config en PRIMARY/SECONDARY sin alterar cluster.config")
    public void testExplorerSavesAndReplicatesClusterStateWithoutModifyingStaticSeed() throws Exception {
        Path tmp = Files.createTempDirectory("jettra_rf32_explorer_");
        Path staticSeed = tmp.resolve("cluster.config");
        Path state1 = tmp.resolve("state1");
        Path state2 = tmp.resolve("state2");
        Path explorerState = tmp.resolve("explorer-state");

        String prevStateProp = System.getProperty("jettra.cluster_state_config_dir");
        String prevClusterProp = System.getProperty("cluster.config.path");

        int g1 = freePort(), r1 = freePort();
        int g2 = freePort(), r2 = freePort();
        int g3 = freePort(), r3 = freePort();

        String seedContent = "cluster.name=rf32-explorer-cluster\n"
                + "cluster.node.1.id=node-01\ncluster.node.1.role=PRIMARY\ncluster.node.1.ip=127.0.0.1\ncluster.node.1.grpc.port=" + g1 + "\ncluster.node.1.rest.port=" + r1 + "\n"
                + "cluster.node.2.id=node-02\ncluster.node.2.role=SECONDARY\ncluster.node.2.ip=127.0.0.1\ncluster.node.2.grpc.port=" + g2 + "\ncluster.node.2.rest.port=" + r2 + "\n";
        Files.writeString(staticSeed, seedContent, StandardCharsets.UTF_8);

        JettraStoreServer n1 = null;
        JettraStoreServer n2 = null;
        JettraStorePlugin plugin = JettraStorePlugin.getInstance();
        var originalNodes = new java.util.ArrayList<>(plugin.getServerNodes());
        try {
            Properties seedProps = new Properties();
            try (var in = Files.newInputStream(staticSeed)) { seedProps.load(in); }

            System.setProperty("jettra.cluster_state_config_dir", explorerState.toAbsolutePath().toString());
            System.setProperty("cluster.config.path", staticSeed.toAbsolutePath().toString());

            n1 = new JettraStoreServer(new JettraStoreConfig(nodeProps("node-01", "PRIMARY", g1, r1, tmp.resolve("d1"), state1), seedProps, new Properties()));
            n1.setClusterStateFilePath(state1.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME));
            n1.setClusterConfigFilePath(staticSeed);
            n1.start();

            n2 = new JettraStoreServer(new JettraStoreConfig(nodeProps("node-02", "SECONDARY", g2, r2, tmp.resolve("d2"), state2), seedProps, new Properties()));
            n2.setClusterStateFilePath(state2.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME));
            n2.setClusterConfigFilePath(staticSeed);
            n2.start();

            String updatedState = seedContent
                    + "cluster.node.3.id=node-03\n"
                    + "cluster.node.3.role=SECONDARY\n"
                    + "cluster.node.3.ip=127.0.0.1\n"
                    + "cluster.node.3.grpc.port=" + g3 + "\n"
                    + "cluster.node.3.rest.port=" + r3 + "\n"
                    + "cluster.node.3.status=STOPPED\n";

            var report = plugin.saveClusterConfigContent(updatedState, true);
            JettraAssert.assertTrue(report.success(), "saveClusterConfigContent debe guardar en cluster-state.config: " + report.message());

            Path explorerStateFile = explorerState.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME);
            JettraAssert.assertTrue(Files.exists(explorerStateFile), "Explorer debe persistir cluster-state.config");
            JettraAssert.assertTrue(Files.readString(explorerStateFile, StandardCharsets.UTF_8).contains("node-03"),
                    "cluster-state.config debe contener node-03");

            // Verificar que el PRIMARY persistió y fetchPrimaryClusterConfig lee la topología actualizada
            var snap = plugin.fetchPrimaryClusterConfig();
            JettraAssert.assertTrue(snap.valid(), "Snapshot del PRIMARY debe ser válido");
            JettraAssert.assertTrue(snap.content().contains("node-03"), "fetchPrimaryClusterConfig debe incluir node-03");

            // cluster.config estático jamás se altera
            JettraAssert.assertEquals(seedContent, Files.readString(staticSeed, StandardCharsets.UTF_8),
                    "cluster.config estático debe permanecer sin modificaciones");
        } finally {
            plugin.restoreServerNodes(originalNodes);
            if (n2 != null) try { n2.stop(); } catch (Exception ignored) {}
            if (n1 != null) try { n1.stop(); } catch (Exception ignored) {}
            if (prevStateProp == null) System.clearProperty("jettra.cluster_state_config_dir");
            else System.setProperty("jettra.cluster_state_config_dir", prevStateProp);
            if (prevClusterProp == null) System.clearProperty("cluster.config.path");
            else System.setProperty("cluster.config.path", prevClusterProp);
            JettraExplorerTestCleanup.deleteRecursively(tmp);
        }
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g1, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", r1, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g2, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", r2, 2000));
    }

    @Test
    @DisplayName("Al iniciar sesión en JettraStoreExplorer se sincroniza cluster-state.config en tiempo real desde el PRIMARY")
    public void testSyncClusterStateOnLoginFetchesLivePrimaryState() throws Exception {
        Path tmp = Files.createTempDirectory("jettra_login_sync_");
        Path staticSeed = tmp.resolve("cluster.config");
        Path state1 = tmp.resolve("state1");
        Path explorerState = tmp.resolve("explorer-login-state");

        String prevStateProp = System.getProperty("jettra.cluster_state_config_dir");
        String prevClusterProp = System.getProperty("cluster.config.path");

        int g1 = freePort(), r1 = freePort();
        int g2 = freePort(), r2 = freePort();

        String liveClusterState = "cluster.name=login-realtime-cluster\n"
                + "cluster.node.1.id=node-01\ncluster.node.1.role=PRIMARY\ncluster.node.1.ip=127.0.0.1\ncluster.node.1.grpc.port=" + g1 + "\ncluster.node.1.rest.port=" + r1 + "\n"
                + "cluster.node.2.id=node-02\ncluster.node.2.role=SECONDARY\ncluster.node.2.ip=127.0.0.1\ncluster.node.2.grpc.port=" + g2 + "\ncluster.node.2.rest.port=" + r2 + "\n";
        Files.writeString(staticSeed, liveClusterState, StandardCharsets.UTF_8);

        JettraStoreServer n1 = null;
        JettraStorePlugin plugin = JettraStorePlugin.getInstance();
        var originalNodes = new java.util.ArrayList<>(plugin.getServerNodes());
        try {
            Properties seedProps = new Properties();
            try (var in = Files.newInputStream(staticSeed)) { seedProps.load(in); }

            System.setProperty("jettra.cluster_state_config_dir", explorerState.toAbsolutePath().toString());
            System.setProperty("cluster.config.path", staticSeed.toAbsolutePath().toString());

            n1 = new JettraStoreServer(new JettraStoreConfig(nodeProps("node-01", "PRIMARY", g1, r1, tmp.resolve("d1"), state1), seedProps, new Properties()));
            n1.setClusterStateFilePath(state1.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME));
            n1.setClusterConfigFilePath(staticSeed);
            n1.start();

            // Simular estado inicial en Explorer con solo el nodo PRIMARY conocido y sin archivo cluster-state.config local
            var seedOnlyPrimary = new io.jettra.store.explorer.model.ServerNodeInfo(
                    "node-01", "node-01", "PRIMARY", "127.0.0.1", g1,
                    10.0f, 256, 2048, 512, 1000, 0, 10000, 0.5f, 4, true);
            seedOnlyPrimary.setRestPort(r1);
            plugin.restoreServerNodes(java.util.List.of(seedOnlyPrimary));

            Path explorerStateFile = explorerState.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME);
            JettraAssert.assertFalse(Files.exists(explorerStateFile), "Antes del login no debe existir cluster-state.config local");

            boolean synced = plugin.syncClusterStateOnLogin();
            JettraAssert.assertTrue(synced, "syncClusterStateOnLogin debe sincronizar desde el PRIMARY activo");
            JettraAssert.assertTrue(Files.exists(explorerStateFile), "El login debe persistir cluster-state.config en tiempo real");
            String persisted = Files.readString(explorerStateFile, StandardCharsets.UTF_8);
            JettraAssert.assertTrue(persisted.contains("node-01") && persisted.contains("node-02"),
                    "cluster-state.config sincronizado al iniciar sesión debe contener node-01 y node-02");
            JettraAssert.assertNotNull(plugin.getNodeById("node-02"),
                    "Los nodos en memoria de Explorer deben incluir node-02 tras la sincronización de login");

            // Verificar que App.handleLoginPost invoca syncClusterStateOnLogin()
            String appSource = Files.readString(
                    Path.of("src/main/java/io/jettra/store/explorer/App.java"), StandardCharsets.UTF_8);
            JettraAssert.assertTrue(appSource.contains("plugin.syncClusterStateOnLogin()"),
                    "App.handleLoginPost debe invocar plugin.syncClusterStateOnLogin()");
        } finally {
            plugin.restoreServerNodes(originalNodes);
            if (n1 != null) try { n1.stop(); } catch (Exception ignored) {}
            if (prevStateProp == null) System.clearProperty("jettra.cluster_state_config_dir");
            else System.setProperty("jettra.cluster_state_config_dir", prevStateProp);
            if (prevClusterProp == null) System.clearProperty("cluster.config.path");
            else System.setProperty("cluster.config.path", prevClusterProp);
            JettraExplorerTestCleanup.deleteRecursively(tmp);
        }
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g1, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", r1, 2000));
    }

    @Test
    @DisplayName("JettraStoreExplorer detiene realmente el nodo PRIMARY y lo refleja inmediatamente como OFFLINE/INACTIVE")
    public void testShutdownPrimaryNodeStopsServerAndMarksOffline() throws Exception {
        Path tmp = Files.createTempDirectory("jettra_primary_shutdown_");
        Path state1 = tmp.resolve("state1");
        Path explorerState = tmp.resolve("explorer-state");

        String prevStateProp = System.getProperty("jettra.cluster_state_config_dir");
        String prevClusterProp = System.getProperty("cluster.config.path");
        int g1 = freePort(), r1 = freePort();
        Path staticSeed = tmp.resolve("cluster.config");
        Files.writeString(staticSeed,
                "cluster.name=single-primary-shutdown\n"
                        + "cluster.node.1.id=node-01\ncluster.node.1.role=PRIMARY\ncluster.node.1.ip=127.0.0.1\n"
                        + "cluster.node.1.grpc.port=" + g1 + "\ncluster.node.1.rest.port=" + r1 + "\n",
                StandardCharsets.UTF_8);

        JettraStoreServer n1 = null;
        JettraStorePlugin plugin = JettraStorePlugin.getInstance();
        var originalNodes = new java.util.ArrayList<>(plugin.getServerNodes());
        try {
            Properties seedProps = new Properties();
            try (var in = Files.newInputStream(staticSeed)) { seedProps.load(in); }
            System.setProperty("jettra.cluster_state_config_dir", explorerState.toAbsolutePath().toString());
            System.setProperty("cluster.config.path", staticSeed.toAbsolutePath().toString());
            n1 = new JettraStoreServer(new JettraStoreConfig(
                    nodeProps("node-01", "PRIMARY", g1, r1, tmp.resolve("d1"), state1), seedProps, new Properties()));
            n1.setClusterStateFilePath(state1.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME));
            n1.setClusterConfigFilePath(staticSeed);
            n1.start();

            var primaryInfo = new io.jettra.store.explorer.model.ServerNodeInfo(
                    "node-01", "node-01", "PRIMARY", "127.0.0.1", g1,
                    10.0f, 256, 2048, 512, 1000, 0, 10000, 0.5f, 4, false);
            primaryInfo.setRestPort(r1);
            plugin.restoreServerNodes(java.util.List.of(primaryInfo));

            plugin.refreshAllNodeStatuses(true);
            JettraAssert.assertTrue(plugin.getNodeById("node-01").isActive(),
                    "Antes de detenerlo, el nodo PRIMARY debe mostrarse ACTIVE/ONLINE");

            var outcome = plugin.shutdownNode("node-01");
            JettraAssert.assertTrue(outcome.success(), "shutdownNode debe reportar éxito: " + outcome.message());
            JettraAssert.assertTrue(outcome.offlineVerified(),
                    "El puerto TCP del nodo PRIMARY debe cerrarse realmente tras shutdownNode: " + outcome.message());
            JettraAssert.assertFalse(plugin.getNodeById("node-01").isActive(),
                    "Tras shutdownNode, el nodo PRIMARY debe figurar INACTIVE/OFFLINE");

            // Confirmar que tras un refresco completo sigue figurando OFFLINE/DISCONNECTED
            plugin.refreshAllNodeStatuses(true);
            var afterRefresh = plugin.getNodeById("node-01");
            JettraAssert.assertFalse(afterRefresh.isActive(),
                    "Tras refreshAllNodeStatuses(true), el PRIMARY detenido debe permanecer OFFLINE (actual: "
                            + afterRefresh.getHost() + ":" + afterRefresh.getPort() + " state=" + afterRefresh.getRaftState() + ")");
            JettraAssert.assertEquals("DISCONNECTED", afterRefresh.getRaftState());
        } finally {
            plugin.restoreServerNodes(originalNodes);
            if (n1 != null) try { n1.stop(); } catch (Exception ignored) {}
            if (prevStateProp == null) System.clearProperty("jettra.cluster_state_config_dir");
            else System.setProperty("jettra.cluster_state_config_dir", prevStateProp);
            if (prevClusterProp == null) System.clearProperty("cluster.config.path");
            else System.setProperty("cluster.config.path", prevClusterProp);
            JettraExplorerTestCleanup.deleteRecursively(tmp);
        }
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g1, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", r1, 2000));
    }

    @Test
    @DisplayName("Detener PRIMARY desde JettraStoreExplorer promueve automáticamente el siguiente nodo elegible a PRIMARY (failover)")
    public void testShutdownPrimaryPromotesSecondaryToPrimaryAndIgnoresStaleDockerFallback() throws Exception {
        Path tmp = Files.createTempDirectory("jettra_primary_failover_");
        Path staticSeed = tmp.resolve("cluster.config");
        Path state1 = tmp.resolve("state1");
        Path state2 = tmp.resolve("state2");
        Path explorerState = tmp.resolve("explorer-state");

        String prevStateProp = System.getProperty("jettra.cluster_state_config_dir");
        String prevClusterProp = System.getProperty("cluster.config.path");

        int g1 = freePort(), r1 = freePort();
        int g2 = freePort(), r2 = freePort();

        String seedContent = "cluster.name=primary-failover-cluster\n"
                + "cluster.node.1.id=node-01\ncluster.node.1.role=PRIMARY\ncluster.node.1.ip=127.0.0.1\ncluster.node.1.grpc.port=" + g1 + "\ncluster.node.1.rest.port=" + r1 + "\n"
                + "cluster.node.2.id=node-02\ncluster.node.2.role=SECONDARY\ncluster.node.2.ip=127.0.0.1\ncluster.node.2.grpc.port=" + g2 + "\ncluster.node.2.rest.port=" + r2 + "\n";
        Files.writeString(staticSeed, seedContent, StandardCharsets.UTF_8);

        JettraStoreServer n1 = null;
        JettraStoreServer n2 = null;
        JettraStorePlugin plugin = JettraStorePlugin.getInstance();
        var originalNodes = new java.util.ArrayList<>(plugin.getServerNodes());
        var prevDockerController = plugin.getLifecycleManager().getDockerController();
        try {
            Properties seedProps = new Properties();
            try (var in = Files.newInputStream(staticSeed)) { seedProps.load(in); }

            System.setProperty("jettra.cluster_state_config_dir", explorerState.toAbsolutePath().toString());
            System.setProperty("cluster.config.path", staticSeed.toAbsolutePath().toString());

            // Simular un entorno Docker donde stopContainer devuelve true sobre un contenedor viejo/ajeno sin cerrar g1:
            // shutdownNode debe verificar el cierre real del puerto y continuar con Raft/REST para detener el PRIMARY real.
            plugin.getLifecycleManager().setDockerController(new io.jettra.store.explorer.plugin.NodeLifecycleManager.DockerContainerControl() {
                @Override public boolean isDockerEnvironment() { return true; }
                @Override public java.util.Optional<String> findContainer(io.jettra.store.explorer.model.ServerNodeInfo node) { return java.util.Optional.of("stale-exited-container"); }
                @Override public java.util.Optional<String> findRunningContainer(io.jettra.store.explorer.model.ServerNodeInfo node) { return java.util.Optional.of("stale-container-no-port-close"); }
                @Override public boolean stopContainer(String containerNameOrId, int timeoutSeconds) { return true; }
                @Override public boolean startContainer(String containerNameOrId) { return false; }
            });

            n1 = new JettraStoreServer(new JettraStoreConfig(nodeProps("node-01", "PRIMARY", g1, r1, tmp.resolve("d1"), state1), seedProps, new Properties()));
            n1.setClusterStateFilePath(state1.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME));
            n1.setClusterConfigFilePath(staticSeed);
            n1.start();

            n2 = new JettraStoreServer(new JettraStoreConfig(nodeProps("node-02", "SECONDARY", g2, r2, tmp.resolve("d2"), state2), seedProps, new Properties()));
            n2.setClusterStateFilePath(state2.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME));
            n2.setClusterConfigFilePath(staticSeed);
            n2.start();

            var info1 = new io.jettra.store.explorer.model.ServerNodeInfo(
                    "node-01", "node-01", "PRIMARY", "127.0.0.1", g1,
                    10.0f, 256, 2048, 512, 1000, 0, 10000, 0.5f, 4, false);
            info1.setRestPort(r1);
            var info2 = new io.jettra.store.explorer.model.ServerNodeInfo(
                    "node-02", "node-02", "SECONDARY", "127.0.0.1", g2,
                    10.0f, 256, 2048, 512, 1000, 0, 10000, 0.5f, 4, false);
            info2.setRestPort(r2);
            plugin.restoreServerNodes(java.util.List.of(info1, info2));

            plugin.refreshAllNodeStatuses(true);
            JettraAssert.assertTrue(plugin.getNodeById("node-01").isActive(), "node-01 PRIMARY debe iniciar ACTIVE");
            JettraAssert.assertTrue(plugin.getNodeById("node-02").isActive(), "node-02 SECONDARY debe iniciar ACTIVE");

            // Detener el nodo PRIMARY desde JettraStoreExplorer
            var outcome = plugin.shutdownNode("node-01");
            JettraAssert.assertTrue(outcome.success(), "shutdownNode sobre PRIMARY debe tener éxito: " + outcome.message());
            JettraAssert.assertTrue(outcome.offlineVerified(),
                    "El puerto TCP del PRIMARY debe cerrarse realmente incluso si Docker no lo cerró: " + outcome.message());
            JettraAssert.assertFalse(plugin.getNodeById("node-01").isActive(), "node-01 debe quedar INACTIVE");

            // Verificar promoción automática de node-02 a PRIMARY/LEADER tras failover
            plugin.refreshAllNodeStatuses(true);
            var newPrimary = plugin.getPrimaryNode();
            JettraAssert.assertNotNull(newPrimary, "Debe existir un nuevo nodo PRIMARY tras el failover");
            JettraAssert.assertEquals("node-02", newPrimary.getId(),
                    "node-02 debe ser promovido automáticamente a PRIMARY tras detener node-01");
            JettraAssert.assertTrue(newPrimary.isActive(), "El nuevo PRIMARY (node-02) debe estar ACTIVE");
            JettraAssert.assertEquals("LEADER", newPrimary.getRaftState());
            JettraAssert.assertFalse(plugin.getNodeById("node-01").isActive(),
                    "node-01 debe permanecer INACTIVE tras refreshAllNodeStatuses");
        } finally {
            plugin.getLifecycleManager().setDockerController(prevDockerController);
            plugin.restoreServerNodes(originalNodes);
            if (n2 != null) try { n2.stop(); } catch (Exception ignored) {}
            if (n1 != null) try { n1.stop(); } catch (Exception ignored) {}
            if (prevStateProp == null) System.clearProperty("jettra.cluster_state_config_dir");
            else System.setProperty("jettra.cluster_state_config_dir", prevStateProp);
            if (prevClusterProp == null) System.clearProperty("cluster.config.path");
            else System.setProperty("cluster.config.path", prevClusterProp);
            JettraExplorerTestCleanup.deleteRecursively(tmp);
        }
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g1, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", r1, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g2, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", r2, 2000));
    }

    @Test
    @DisplayName("ClusterFluxView omite botón Ver Datos y usa diálogos JettraFlux Modal para Apagar y Expulsar nodos inactivos")
    public void testClusterFluxViewRemovesVerDatosAndUsesJettraFluxModals() throws Exception {
        JettraStorePlugin plugin = JettraStorePlugin.getInstance();
        var originalNodes = new java.util.ArrayList<>(plugin.getServerNodes());
        try {
            var activeNode2 = new io.jettra.store.explorer.model.ServerNodeInfo(
                    "node-02", "node-02", "SECONDARY", "127.0.0.1", 50002,
                    10.0f, 256, 2048, 512, 1000, 0, 10000, 0.5f, 4, true);
            var inactiveNode3 = new io.jettra.store.explorer.model.ServerNodeInfo(
                    "node-03", "node-03", "SECONDARY", "127.0.0.1", 50003,
                    10.0f, 256, 2048, 512, 1000, 0, 10000, 0.5f, 4, false);
            plugin.restoreServerNodes(java.util.List.of(activeNode2, inactiveNode3));

            io.jettra.server.flux.FluxRenderer renderer = new io.jettra.server.flux.FluxRenderer();
            String html = renderer.render(new io.jettra.store.explorer.pages.cluster.ClusterFluxView().build(), "Cluster");

            JettraAssert.assertFalse(html.contains("Ver Datos"), "El botón 'Ver Datos' debe haberse eliminado de /cluster");
            JettraAssert.assertFalse(html.contains("Expulsar (Detener primero)"), "No debe renderizarse el botón bloqueado con alert()");
            JettraAssert.assertTrue(html.contains("shutdownNodeModal"), "Debe existir el diálogo JettraFlux Modal de confirmación de apagado");
            JettraAssert.assertTrue(html.contains("removeNodeModal"), "Debe existir el diálogo JettraFlux Modal de confirmación de expulsión");
            JettraAssert.assertTrue(html.contains("Confirmar Apagado"), "El modal de apagado debe contener el botón Confirmar Apagado");
            JettraAssert.assertTrue(html.contains("Confirmar Expulsión"), "El modal de expulsión debe contener el botón Confirmar Expulsión");
            JettraAssert.assertTrue(html.contains("openRemoveNodeModal('node-02'") && html.contains("openRemoveNodeModal('node-03'"),
                    "Los nodos no-PRIMARY deben invocar el modal JettraFlux openRemoveNodeModal");
            JettraAssert.assertTrue(html.contains("node-remove-btn-node-02") && html.contains("node-remove-btn-node-03"),
                    "Cada nodo elegible debe incluir su botón Expulsar controlable dinámicamente");
            // Verificar que el bloque <script> no contiene comillas mal escapadas que rompan el parseo JS
            JettraAssert.assertFalse(html.contains("openRemoveNodeModal(''"),
                    "El JavaScript renderizado no debe tener comillas rotas en openRemoveNodeModal");
            JettraAssert.assertTrue(html.contains("function shutdownNode(")
                    && html.contains("function openRemoveNodeModal(")
                    && html.contains("function pollClusterLiveStatus("),
                    "El script de /cluster debe declarar shutdownNode, openRemoveNodeModal y pollClusterLiveStatus");
        } finally {
            plugin.restoreServerNodes(originalNodes);
        }
    }

    @Test
    @DisplayName("RF-60: Vista 3D /real renderiza WebComponent jettra-cluster-graph-3d y /map permanece intacta")
    public void testReal3DViewAndMapNonRegression() throws Exception {
        io.jettra.server.flux.FluxRenderer renderer = new io.jettra.server.flux.FluxRenderer();

        String realHtml = renderer.render(new io.jettra.store.explorer.pages.real.RealTimeGraph3DFluxView().build(), "Grafo 3D");
        JettraAssert.assertTrue(realHtml.contains("jettra-cluster-graph-3d"),
                "/real debe definir y montar el WebComponent jettra-cluster-graph-3d");
        JettraAssert.assertTrue(realHtml.contains("/api/cluster/real/telemetry"),
                "/real debe consultar /api/cluster/real/telemetry en tiempo real");
        JettraAssert.assertTrue(realHtml.contains("real-node-inspector") && realHtml.contains("real-process-feed"),
                "/real debe incluir el inspector de nodo y el panel de procesos activos");

        // No regresión de /map
        String mapHtml = renderer.render(new io.jettra.store.explorer.pages.map.TransferMapFluxView().build(), "Mapa");
        JettraAssert.assertTrue(mapHtml != null && !mapHtml.isBlank(),
                "La vista existente /map (TransferMapFluxView) debe seguir renderizándose intacta");
    }

    @Test
    @DisplayName("Failover encadenado en 3 nodos: detener node-01 promueve a node-02 y detener node-02 promueve a node-03 como PRIMARY")
    public void testChainedPrimaryFailoverNode01ToNode02ToNode03() throws Exception {
        Path tmp = Files.createTempDirectory("jettra_chained_failover_");
        Path staticSeed = tmp.resolve("cluster.config");
        Path s1 = tmp.resolve("s1"), s2 = tmp.resolve("s2"), s3 = tmp.resolve("s3");
        Path explorerState = tmp.resolve("explorer-state");

        String prevStateProp = System.getProperty("jettra.cluster_state_config_dir");
        String prevClusterProp = System.getProperty("cluster.config.path");

        int g1 = freePort(), r1 = freePort();
        int g2 = freePort(), r2 = freePort();
        int g3 = freePort(), r3 = freePort();

        String seedContent = "cluster.name=chained-failover-cluster\n"
                + "cluster.node.1.id=node-01\ncluster.node.1.role=PRIMARY\ncluster.node.1.ip=127.0.0.1\ncluster.node.1.grpc.port=" + g1 + "\ncluster.node.1.rest.port=" + r1 + "\n"
                + "cluster.node.2.id=node-02\ncluster.node.2.role=SECONDARY\ncluster.node.2.ip=127.0.0.1\ncluster.node.2.grpc.port=" + g2 + "\ncluster.node.2.rest.port=" + r2 + "\n"
                + "cluster.node.3.id=node-03\ncluster.node.3.role=SECONDARY\ncluster.node.3.ip=127.0.0.1\ncluster.node.3.grpc.port=" + g3 + "\ncluster.node.3.rest.port=" + r3 + "\n";
        Files.writeString(staticSeed, seedContent, StandardCharsets.UTF_8);

        JettraStoreServer n1 = null, n2 = null, n3 = null;
        JettraStorePlugin plugin = JettraStorePlugin.getInstance();
        var originalNodes = new java.util.ArrayList<>(plugin.getServerNodes());
        try {
            Properties seedProps = new Properties();
            try (var in = Files.newInputStream(staticSeed)) { seedProps.load(in); }

            System.setProperty("jettra.cluster_state_config_dir", explorerState.toAbsolutePath().toString());
            System.setProperty("cluster.config.path", staticSeed.toAbsolutePath().toString());

            n1 = new JettraStoreServer(new JettraStoreConfig(nodeProps("node-01", "PRIMARY", g1, r1, tmp.resolve("d1"), s1), seedProps, new Properties()));
            n1.setClusterStateFilePath(s1.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME));
            n1.setClusterConfigFilePath(staticSeed);
            n1.start();

            n2 = new JettraStoreServer(new JettraStoreConfig(nodeProps("node-02", "SECONDARY", g2, r2, tmp.resolve("d2"), s2), seedProps, new Properties()));
            n2.setClusterStateFilePath(s2.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME));
            n2.start();

            n3 = new JettraStoreServer(new JettraStoreConfig(nodeProps("node-03", "SECONDARY", g3, r3, tmp.resolve("d3"), s3), seedProps, new Properties()));
            n3.setClusterStateFilePath(s3.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME));
            n3.start();

            var info1 = new io.jettra.store.explorer.model.ServerNodeInfo("node-01", "node-01", "PRIMARY", "127.0.0.1", g1, 10.0f, 256, 2048, 512, 1000, 0, 10000, 0.5f, 4, false);
            info1.setRestPort(r1);
            var info2 = new io.jettra.store.explorer.model.ServerNodeInfo("node-02", "node-02", "SECONDARY", "127.0.0.1", g2, 10.0f, 256, 2048, 512, 1000, 0, 10000, 0.5f, 4, false);
            info2.setRestPort(r2);
            var info3 = new io.jettra.store.explorer.model.ServerNodeInfo("node-03", "node-03", "SECONDARY", "127.0.0.1", g3, 10.0f, 256, 2048, 512, 1000, 0, 10000, 0.5f, 4, false);
            info3.setRestPort(r3);
            plugin.restoreServerNodes(java.util.List.of(info1, info2, info3));
            plugin.refreshAllNodeStatuses(true);

            // 1. Detener node-01 (PRIMARY) -> node-02 debe convertirse en PRIMARY
            var out1 = plugin.shutdownNode("node-01");
            JettraAssert.assertTrue(out1.offlineVerified(), "node-01 debe detenerse: " + out1.message());
            plugin.refreshAllNodeStatuses(true);
            JettraAssert.assertEquals("node-02", plugin.getPrimaryNode().getId(), "Tras detener node-01, node-02 debe ser PRIMARY");
            JettraAssert.assertEquals(io.jettra.store.cluster.ClusterNode.Role.PRIMARY, n2.getConfig().getNodeRole(),
                    "Servidor real node-02 debe haber promovido su rol a PRIMARY");

            // 2. Detener node-02 (nuevo PRIMARY) -> node-03 debe convertirse en PRIMARY (no quedar todos en SECONDARY)
            var out2 = plugin.shutdownNode("node-02");
            JettraAssert.assertTrue(out2.offlineVerified(), "node-02 debe detenerse: " + out2.message());
            plugin.refreshAllNodeStatuses(true);

            JettraAssert.assertEquals(io.jettra.store.cluster.ClusterNode.Role.PRIMARY, n3.getConfig().getNodeRole(),
                    "Servidor real node-03 debe promoverse a PRIMARY tras detener node-02");
            var finalPrimary = plugin.getPrimaryNode();
            JettraAssert.assertNotNull(finalPrimary, "Debe existir un nodo PRIMARY tras detener node-01 y node-02");
            JettraAssert.assertEquals("node-03", finalPrimary.getId(), "node-03 debe ser el nuevo PRIMARY en Explorer");
            JettraAssert.assertTrue(finalPrimary.isActive(), "node-03 debe estar ACTIVE");
            JettraAssert.assertEquals("LEADER", finalPrimary.getRaftState());
        } finally {
            plugin.restoreServerNodes(originalNodes);
            if (n3 != null) try { n3.stop(); } catch (Exception ignored) {}
            if (n2 != null) try { n2.stop(); } catch (Exception ignored) {}
            if (n1 != null) try { n1.stop(); } catch (Exception ignored) {}
            if (prevStateProp == null) System.clearProperty("jettra.cluster_state_config_dir");
            else System.setProperty("jettra.cluster_state_config_dir", prevStateProp);
            if (prevClusterProp == null) System.clearProperty("cluster.config.path");
            else System.setProperty("cluster.config.path", prevClusterProp);
            JettraExplorerTestCleanup.deleteRecursively(tmp);
        }
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g1, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g2, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g3, 2000));
    }

    @Test
    @DisplayName("RF-57: Instalar example_factura_db desde Explorer persiste todos los buckets, 85 registros e índices en PRIMARY")
    public void testInstallExampleFacturaDbPersistsAllBucketsRecordsAndIndexesToServer() throws Exception {
        Path tmp = Files.createTempDirectory("jettra_rf57_example_");
        Path state1 = tmp.resolve("state1");
        Path staticSeed = tmp.resolve("cluster.config");
        Path isolatedStorage = tmp.resolve("client-storage");
        Files.createDirectories(isolatedStorage);
        String prevStateProp = System.getProperty("jettra.cluster_state_config_dir");
        String prevClusterProp = System.getProperty("cluster.config.path");
        String prevStorageProp = System.getProperty("jettra.storage.path");

        int g1 = freePort(), r1 = freePort();
        String seed = "cluster.name=rf57-cluster\n"
                + "cluster.node.1.id=node-01\ncluster.node.1.role=PRIMARY\ncluster.node.1.ip=127.0.0.1\n"
                + "cluster.node.1.grpc.port=" + g1 + "\ncluster.node.1.rest.port=" + r1 + "\n";
        Files.writeString(staticSeed, seed, StandardCharsets.UTF_8);

        JettraStoreServer n1 = null;
        JettraStorePlugin plugin = JettraStorePlugin.getInstance();
        var originalNodes = new java.util.ArrayList<>(plugin.getServerNodes());
        boolean hadExampleBefore = false;
        try {
            Properties seedProps = new Properties();
            try (var in = Files.newInputStream(staticSeed)) { seedProps.load(in); }
            System.setProperty("jettra.cluster_state_config_dir", state1.toAbsolutePath().toString());
            System.setProperty("cluster.config.path", staticSeed.toAbsolutePath().toString());

            n1 = new JettraStoreServer(new JettraStoreConfig(
                    nodeProps("node-01", "PRIMARY", g1, r1, tmp.resolve("d1"), state1), seedProps, new Properties()));
            n1.setClusterStateFilePath(state1.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME));
            n1.setClusterConfigFilePath(staticSeed);
            n1.start();

            var primaryNode = new io.jettra.store.explorer.model.ServerNodeInfo(
                    "node-01", "node-01", "PRIMARY", "127.0.0.1", g1,
                    10.0f, 256, 2048, 512, 1000, 0, 10000, 0.5f, 4, true);
            primaryNode.setRestPort(r1);
            plugin.restoreServerNodes(java.util.List.of(primaryNode));

            hadExampleBefore = plugin.getBucket("example_factura_db", "Facturas") != null;
            JettraAssert.assertTrue(plugin.installExampleDatabase("example_factura_db"),
                    "installExampleDatabase debe instalar example_factura_db correctamente");

            // Verificar directamente en el servidor PRIMARY
            var serverDb = n1.getOrCreateDatabaseInternal("example_factura_db", false);
            JettraAssert.assertNotNull(serverDb);
            JettraAssert.assertEquals(5, serverDb.getAllBucketNames().size(), "Debe haber 5 buckets reales en el servidor");
            JettraAssert.assertEquals(25L, serverDb.getDocumentEngineIfPresent("Facturas").count());
            JettraAssert.assertEquals(15L, serverDb.getDocumentEngineIfPresent("Clientes").count());
            JettraAssert.assertEquals(15, serverDb.getKeyValueEngine("BalanceCache").size());
            JettraAssert.assertEquals(15L, serverDb.getDocumentEngineIfPresent("CustomerRecords").count());
            JettraAssert.assertEquals(15L, serverDb.getDocumentEngineIfPresent("DomainEntities").count());
            JettraAssert.assertTrue(serverDb.getIndexManager().listIndexes(null).size() >= 6,
                    "Debe incluir los índices secundarios definidos en example_factura_db");

            // Verificar lectura remota desde cliente aislado (simulando JettraStoreShell)
            System.setProperty("jettra.storage.path", isolatedStorage.toAbsolutePath().toString());
            try (io.jettra.driver.JettraClient remoteClient =
                         io.jettra.driver.JettraClient.connect("127.0.0.1", g1, "admin", "admin-jettra")) {
                var synced = remoteClient.refreshDatabaseFromCluster("example_factura_db", "127.0.0.1", g1);
                JettraAssert.assertNotNull(synced);
                JettraAssert.assertEquals(25L, synced.getDocumentEngineIfPresent("Facturas").count());
                JettraAssert.assertEquals(15L, synced.getDocumentEngineIfPresent("Clientes").count());
                JettraAssert.assertEquals(15, synced.getKeyValueEngine("BalanceCache").size());
                JettraAssert.assertEquals(15L, synced.getDocumentEngineIfPresent("CustomerRecords").count());
                JettraAssert.assertEquals(15L, synced.getDocumentEngineIfPresent("DomainEntities").count());
                JettraAssert.assertTrue(synced.getEffectiveMemTableUsedBytes() > 0L,
                        "MemTable efectiva reportada no debe ser 0 bytes");
            }
        } finally {
            if (!hadExampleBefore) {
                try { plugin.uninstallExampleDatabase("example_factura_db"); } catch (Exception ignored) {}
            } else if (n1 != null) {
                try { n1.dropDatabase("example_factura_db"); } catch (Exception ignored) {}
            }
            plugin.restoreServerNodes(originalNodes);
            if (n1 != null) try { n1.stop(); } catch (Exception ignored) {}
            if (prevStateProp == null) System.clearProperty("jettra.cluster_state_config_dir");
            else System.setProperty("jettra.cluster_state_config_dir", prevStateProp);
            if (prevClusterProp == null) System.clearProperty("cluster.config.path");
            else System.setProperty("cluster.config.path", prevClusterProp);
            if (prevStorageProp == null) System.clearProperty("jettra.storage.path");
            else System.setProperty("jettra.storage.path", prevStorageProp);
            JettraExplorerTestCleanup.deleteRecursively(tmp);
        }
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g1, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", r1, 2000));
    }
}
