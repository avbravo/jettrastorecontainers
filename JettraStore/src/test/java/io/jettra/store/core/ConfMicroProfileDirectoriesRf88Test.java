package io.jettra.store.core;

import io.jettra.store.JettraStoreServer;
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
import java.util.concurrent.TimeUnit;

/**
 * Pruebas JettraTest para RF-88:
 * Revisión automática de {@code /conf/microprofile-config.properties} / {@code conf/microprofile-config.properties}
 * y creación automática de {@code jettra.storage.path} y {@code jettra.cluster_state_config_dir}
 * (incluyendo expansión de {@code ~}) en cada instancia de JettraStore que se ejecute.
 */
public class ConfMicroProfileDirectoriesRf88Test {

    private static JettraClusterStateBackupManager.BackupHandle stateBackup;

    @BeforeAll
    static void protectState() {
        stateBackup = JettraClusterStateBackupManager.protectConfigured();
    }

    @AfterAll
    static void cleanup() {
        try {
            JettraStoreServer.stopAllActiveServers();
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
        if (prev == null) System.clearProperty(key);
        else System.setProperty(key, prev);
    }

    private static void deleteTree(Path root) {
        if (root == null || !Files.exists(root)) return;
        try (var walk = Files.walk(root)) {
            walk.sorted(Comparator.reverseOrder()).forEach(p -> {
                try {
                    p.toFile().setWritable(true, false);
                    Files.deleteIfExists(p);
                } catch (Exception ignored) {}
            });
        } catch (Exception ignored) {}
    }

    @Test
    @DisplayName("RF-88.1: Instancias de JettraStore con conf/microprofile-config.properties crean ~/jettra-storage-01/data y ~/jettra-cluster-state-01/ automáticamente")
    public void testConfMicroProfileAutoCreatesDirectoriesPerNodeInstance() throws Exception {
        Path tmp = Files.createTempDirectory("jettra_rf88_conf_");
        Path fakeHome = Files.createDirectories(tmp.resolve("home"));
        Path node01Dir = Files.createDirectories(tmp.resolve("nodo-01"));
        Path node01ConfDir = Files.createDirectories(node01Dir.resolve("conf"));
        Path node01ConfMp = node01ConfDir.resolve("microprofile-config.properties");
        Path node01ClusterCfg = node01ConfDir.resolve("cluster.config");

        int g1 = freePort(), r1 = freePort();
        Files.writeString(node01ClusterCfg, String.format("""
                cluster.node.1.id=node-01
                cluster.node.1.role=PRIMARY
                cluster.node.1.ip=127.0.0.1
                cluster.node.1.grpc.port=%d
                cluster.node.1.rest.port=%d
                """, g1, r1), StandardCharsets.UTF_8);

        Files.writeString(node01ConfMp, String.format("""
                cluster.node.id=node-01
                cluster.node.role=PRIMARY
                cluster.node.ip=127.0.0.1
                cluster.node.grpc.port=%d
                cluster.node.rest.port=%d
                cluster.multinode.active=off
                jettrapolice.active=false
                jettra.storage.path = ~/jettra-storage-01/data
                jettra.cluster_state_config_dir=~/jettra-cluster-state-01/
                """, g1, r1), StandardCharsets.UTF_8);

        Path expectedStorage01 = fakeHome.resolve("jettra-storage-01/data");
        Path expectedState01 = fakeHome.resolve("jettra-cluster-state-01");
        JettraAssert.assertFalse(Files.exists(expectedStorage01));
        JettraAssert.assertFalse(Files.exists(expectedState01));

        // 1. Verificar en proceso hijo JVM ejecutado desde nodo-01 (sin -Dmicroprofile.config.file)
        //    para comprobar descubrimiento automático de conf/microprofile-config.properties al iniciar JettraStore
        String javaBin = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        String cp = System.getProperty("java.class.path");
        ProcessBuilder pb = new ProcessBuilder(
                javaBin,
                "--enable-preview",
                "--enable-native-access=ALL-UNNAMED",
                "-Duser.home=" + fakeHome.toAbsolutePath(),
                "-cp", cp,
                BootCheckMain.class.getName(),
                "node01"
        );
        pb.directory(node01Dir.toFile());
        pb.redirectErrorStream(true);
        Process proc = pb.start();
        String procOutput = new String(proc.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        boolean finished = proc.waitFor(20, TimeUnit.SECONDS);
        if (!finished) {
            proc.destroyForcibly();
            JettraAssert.fail("Timeout ejecutando verificación de arranque RF-88: " + procOutput);
        }
        JettraAssert.assertEquals(0, proc.exitValue(), "Aranque con conf/microprofile-config.properties falló:\n" + procOutput);
        JettraAssert.assertTrue(Files.isDirectory(expectedStorage01),
                "Debe crear automáticamente ~/jettra-storage-01/data desde conf/microprofile-config.properties:\n" + procOutput);
        JettraAssert.assertTrue(Files.isDirectory(expectedState01),
                "Debe crear automáticamente ~/jettra-cluster-state-01/ desde conf/microprofile-config.properties:\n" + procOutput);
        JettraAssert.assertTrue(Files.exists(expectedState01.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME)),
                "Debe persistir cluster-state.config dentro de ~/jettra-cluster-state-01/");

        // 2. Segunda instancia independiente (nodo-02) usando ensureConfiguredDirectoriesFromConfFile + JettraStoreServer.start()
        String prevUserHome = System.getProperty("user.home");
        String prevMp = System.getProperty("microprofile.config.file");
        String prevCfg = System.getProperty("cluster.config.path");
        String prevStorageSys = System.getProperty("jettra.storage.path");
        String prevStateSys = System.getProperty("jettra.cluster_state_config_dir");

        Path node02ConfDir = Files.createDirectories(tmp.resolve("nodo-02/conf"));
        Path node02ConfMp = node02ConfDir.resolve("microprofile-config.properties");
        Path node02ClusterCfg = node02ConfDir.resolve("cluster.config");
        int g2 = freePort(), r2 = freePort();

        JettraStoreServer server2 = null;
        try {
            System.setProperty("user.home", fakeHome.toAbsolutePath().toString());
            System.clearProperty("jettra.storage.path");
            System.clearProperty("jettra.cluster_state_config_dir");

            Files.writeString(node02ClusterCfg, String.format("""
                    cluster.node.1.id=node-02
                    cluster.node.1.role=PRIMARY
                    cluster.node.1.ip=127.0.0.1
                    cluster.node.1.grpc.port=%d
                    cluster.node.1.rest.port=%d
                    """, g2, r2), StandardCharsets.UTF_8);

            Files.writeString(node02ConfMp, String.format("""
                    cluster.node.id=node-02
                    cluster.node.role=PRIMARY
                    cluster.node.ip=127.0.0.1
                    cluster.node.grpc.port=%d
                    cluster.node.rest.port=%d
                    cluster.multinode.active=off
                    jettrapolice.active=false
                    jettra.storage.path = ~/jettra-storage-02/data
                    jettra.cluster_state_config_dir=~/jettra-cluster-state-02/
                    """, g2, r2), StandardCharsets.UTF_8);

            System.setProperty("microprofile.config.file", node02ConfMp.toAbsolutePath().toString());
            System.setProperty("cluster.config.path", node02ClusterCfg.toAbsolutePath().toString());

            Path expectedStorage02 = fakeHome.resolve("jettra-storage-02/data");
            Path expectedState02 = fakeHome.resolve("jettra-cluster-state-02");
            JettraAssert.assertFalse(Files.exists(expectedStorage02));
            JettraAssert.assertFalse(Files.exists(expectedState02));

            JettraConfigValidator.validateAndBootstrapOrHalt(false);
            JettraStoreConfig cfg2 = JettraStoreConfig.load();
            server2 = new JettraStoreServer(cfg2);
            server2.start();

            JettraAssert.assertTrue(Files.isDirectory(expectedStorage02),
                    "Cada instancia de JettraStore debe crear ~/jettra-storage-02/data si no existe");
            JettraAssert.assertTrue(Files.isDirectory(expectedState02),
                    "Cada instancia de JettraStore debe crear ~/jettra-cluster-state-02/ si no existe");
            JettraAssert.assertTrue(Files.exists(expectedState02.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME)));
        } finally {
            if (server2 != null) try { server2.stop(); } catch (Exception ignored) {}
            restoreProp("user.home", prevUserHome);
            restoreProp("microprofile.config.file", prevMp);
            restoreProp("cluster.config.path", prevCfg);
            restoreProp("jettra.storage.path", prevStorageSys);
            restoreProp("jettra.cluster_state_config_dir", prevStateSys);
            deleteTree(tmp);
        }
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g1, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", r1, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g2, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", r2, 2000));
    }

    /**
     * Subproceso de apoyo para arrancar JettraStore con conf/microprofile-config.properties en directorio aislado.
     */
    public static final class BootCheckMain {
        public static void main(String[] args) throws Exception {
            JettraConfigValidator.validateAndBootstrapOrHalt(false);
            JettraStoreConfig cfg = JettraStoreConfig.load();
            JettraStoreServer server = new JettraStoreServer(cfg);
            server.start();
            server.stop();
        }
    }
}
