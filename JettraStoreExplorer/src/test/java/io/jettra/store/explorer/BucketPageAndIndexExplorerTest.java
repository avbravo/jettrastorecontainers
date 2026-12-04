package io.jettra.store.explorer;

import io.jettra.store.JettraStoreServer;
import io.jettra.store.core.JettraBucketSchema;
import io.jettra.store.core.JettraClusterStateBackupManager;
import io.jettra.store.core.JettraStoreConfig;
import io.jettra.store.core.StorageMode;
import io.jettra.store.explorer.model.EngineBucketInfo;
import io.jettra.store.explorer.pages.databases.DatabasesFluxView;
import io.jettra.store.explorer.pages.explorer.RecordExplorerFluxView;
import io.jettra.store.explorer.plugin.JettraStorePlugin;
import io.jettra.test.annotation.AfterAll;
import io.jettra.test.annotation.BeforeAll;
import io.jettra.test.annotation.DisplayName;
import io.jettra.test.annotation.Test;
import io.jettra.test.core.JettraAssert;

import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Properties;

/**
 * Pruebas JettraTest para RF-59 en JettraStoreExplorer:
 * - Sincronización de métricas de páginas .jettra y directorio de bucket en EngineBucketInfo.
 * - Renderizado de conteo de páginas .jettra en DatabasesFluxView y RecordExplorerFluxView.
 */
public class BucketPageAndIndexExplorerTest {

    private static JettraClusterStateBackupManager.BackupHandle suiteStateBackup;
    private static Path tempTestDir;
    private static String prevStoragePath;
    private static String prevStateDir;
    private static String prevClusterNodesFile;
    private static String prevConnFile;
    private static String prevConnDir;
    private static String prevConnJsonFile;
    private static String prevClusterCfgPath;

    @BeforeAll
    public static void backupConfiguredState() throws Exception {
        suiteStateBackup = JettraClusterStateBackupManager.protectConfigured();
        prevStoragePath = System.getProperty("jettra.storage.path");
        prevStateDir = System.getProperty("jettra.cluster_state_config_dir");
        prevClusterNodesFile = System.getProperty("jettra.explorer.cluster.nodes.file");
        prevConnFile = System.getProperty("jettra.connection.config.file");
        prevConnDir = System.getProperty("jettra.explorer.connections.dir");
        prevConnJsonFile = System.getProperty("jettra.explorer.connections.file");
        prevClusterCfgPath = System.getProperty("cluster.config.path");

        tempTestDir = Files.createTempDirectory("jettra-rf59-explorer-");
        System.setProperty("jettra.storage.path", tempTestDir.resolve("data").toAbsolutePath().toString());
        System.setProperty("jettra.cluster_state_config_dir", tempTestDir.resolve("state").toAbsolutePath().toString());
        System.setProperty("jettra.explorer.cluster.nodes.file",
                tempTestDir.resolve("config/explorer-nodes.properties").toAbsolutePath().toString());
        System.setProperty("jettra.connection.config.file",
                tempTestDir.resolve("config/connection.properties").toAbsolutePath().toString());
        System.setProperty("jettra.explorer.connections.dir",
                tempTestDir.resolve("conecction").toAbsolutePath().toString());
        System.setProperty("jettra.explorer.connections.file",
                tempTestDir.resolve("config/connections.json").toAbsolutePath().toString());
    }

    @AfterAll
    public static void restoreConfiguredState() {
        try {
            JettraStorePlugin plugin = JettraStorePlugin.getInstance();
            plugin.stopClusterHeartbeatMonitor();
            JettraExplorerTestCleanup.cleanAll(plugin, tempTestDir);
            JettraStoreServer.stopAllActiveServers();
            JettraAssert.assertEquals(0, JettraStoreServer.getActiveServerCount());
            JettraAssert.assertEquals(0, io.jettra.store.cluster.JettraClusterTransportServer.getActiveTransportCount());
        } finally {
            restoreProp("jettra.storage.path", prevStoragePath);
            restoreProp("jettra.cluster_state_config_dir", prevStateDir);
            restoreProp("jettra.explorer.cluster.nodes.file", prevClusterNodesFile);
            restoreProp("jettra.connection.config.file", prevConnFile);
            restoreProp("jettra.explorer.connections.dir", prevConnDir);
            restoreProp("jettra.explorer.connections.file", prevConnJsonFile);
            restoreProp("cluster.config.path", prevClusterCfgPath);
            try {
                JettraStorePlugin.getInstance().reloadRuntimeConfiguration();
            } catch (Exception ignored) {}
            if (suiteStateBackup != null) {
                suiteStateBackup.close();
                suiteStateBackup = null;
            }
            if (tempTestDir != null) {
                try (var s = Files.walk(tempTestDir)) {
                    s.sorted(Comparator.reverseOrder()).forEach(p -> {
                        try { Files.deleteIfExists(p); } catch (Exception ignored) {}
                    });
                } catch (Exception ignored) {}
            }
        }
    }

    private static void restoreProp(String key, String value) {
        if (value == null) System.clearProperty(key);
        else System.setProperty(key, value);
    }

    private static int findFreePort() throws Exception {
        try (ServerSocket s = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            return s.getLocalPort();
        }
    }

    @Test
    @DisplayName("RF-59: EngineBucketInfo y vistas Flux reflejan páginas .jettra e índices persistidos")
    public void testExplorerDisplaysJettraPagesAndBucketDirectory() throws Exception {
        Path storageDir = Files.createDirectories(tempTestDir.resolve("data"));
        Path stateDir = Files.createDirectories(tempTestDir.resolve("state"));
        int grpcPort = findFreePort();
        int restPort = findFreePort();

        Properties sProps = new Properties();
        sProps.setProperty("jettra.storage.path", storageDir.toAbsolutePath().toString());
        sProps.setProperty("jettra.storage.mode", StorageMode.OFF_HEAP.getCode());
        sProps.setProperty("jettra.cluster_state_config_dir", stateDir.toAbsolutePath().toString());
        sProps.setProperty("cluster.multinode.active", "off");
        sProps.setProperty("cluster.node.id", "node-exp-rf59");
        sProps.setProperty("cluster.node.role", "PRIMARY");
        sProps.setProperty("cluster.node.grpc.port", String.valueOf(grpcPort));
        sProps.setProperty("cluster.node.rest.port", String.valueOf(restPort));
        sProps.setProperty("cluster.node.ip", "127.0.0.1");
        sProps.setProperty("jettra.security.enabled", "false");
        sProps.setProperty("jettra.samples.autoload", "false");

        Path cfgDir = Files.createDirectories(tempTestDir.resolve("config"));
        Path clusterCfg = cfgDir.resolve("cluster.config");
        var topo = List.of(new io.jettra.store.core.JettraConfigValidator.ClusterNodeInfo(
                "node-exp-rf59", "PRIMARY", "127.0.0.1", grpcPort, restPort, storageDir.toAbsolutePath().toString()));
        byte[] stateBytes = io.jettra.store.core.JettraConfigValidator.buildCanonicalClusterStateBytes(
                topo, Map.of("node-exp-rf59", "RUNNING"), null, 1L, "rf59-exp");
        io.jettra.store.core.JettraConfigValidator.writeClusterConfigAtomically(clusterCfg, stateBytes);
        io.jettra.store.core.JettraConfigValidator.writeClusterConfigAtomically(
                stateDir.resolve(io.jettra.store.core.JettraConfigValidator.CLUSTER_STATE_FILENAME), stateBytes);
        System.setProperty("cluster.config.path", clusterCfg.toAbsolutePath().toString());
        Files.writeString(cfgDir.resolve("connection.properties"),
                "cluster.ip.nodes=127.0.0.1:" + grpcPort + "\nusername=admin\nmultinode=false\n");

        JettraStoreServer server = new JettraStoreServer(new JettraStoreConfig(sProps, new Properties(), sProps));
        server.start();
        String dbName = "almacen_rf59_db";
        JettraStorePlugin plugin = JettraStorePlugin.getInstance();
        try {
            plugin.reloadRuntimeConfiguration();
            plugin.applyAndSaveClusterConnection("127.0.0.1:" + grpcPort, "admin", false);
            plugin.setExplorerServerEndpoint("127.0.0.1", grpcPort);

            var db = server.getOrCreateDatabase(dbName);
            db.createBucket("DOCUMENT", "Lotes", JettraBucketSchema.StructureType.NONE, List.of());
            db.getIndexManager().createIndex("Lotes", "idx_lote_codigo", "codigo", "AUTO_INCREMENT", true, db.getDocumentEngine("Lotes"));
            db.insertBucketRecord("DOCUMENT", "Lotes", "L-1", Map.of("producto", "Cable", "stock", 50));

            JettraAssert.assertTrue(plugin.syncDatabaseContentsFromDriver(dbName));

            EngineBucketInfo bucketInfo = plugin.findBucketExact(dbName, "Lotes");
            JettraAssert.assertNotNull(bucketInfo);
            JettraAssert.assertTrue(bucketInfo.getPageCount() >= 1, "Debe reportar >= 1 página .jettra");
            JettraAssert.assertTrue(bucketInfo.getPageBytes() > 0L);
            JettraAssert.assertTrue(bucketInfo.getBucketDirectoryPath().contains("Lotes"));
            JettraAssert.assertFalse(bucketInfo.getIndexes().isEmpty());

            io.jettra.server.flux.FluxRenderer renderer = new io.jettra.server.flux.FluxRenderer();
            String explorerHtml = renderer.render(
                    new RecordExplorerFluxView(dbName, "Lotes", "records", "", null, null, null,
                            false, false, false, false, null, 1, 10).build(),
                    "Explorer RF-59");
            JettraAssert.assertTrue(explorerHtml.contains("pág .jettra"), explorerHtml);

            String dbHtml = renderer.render(
                    new DatabasesFluxView(dbName, null, null, null, null,
                            true, false, null, null, null, null, true, null).build(),
                    "Bases de Datos RF-59");
            JettraAssert.assertTrue(dbHtml.contains("pág .jettra"), dbHtml);
        } finally {
            try { plugin.deleteDatabase(dbName); } catch (Exception ignored) {}
            server.stop();
        }
    }
}
