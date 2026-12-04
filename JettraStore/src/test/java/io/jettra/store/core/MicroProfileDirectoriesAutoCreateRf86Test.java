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
import java.util.Properties;

/**
 * Pruebas JettraTest para RF-86:
 * Creación automática e idempotente de {@code jettra.storage.path} y
 * {@code jettra.cluster_state_config_dir} desde {@code microprofile-config.properties},
 * tolerancia a valores vacíos y rechazo controlado ante rutas inválidas o sin permisos.
 */
public class MicroProfileDirectoriesAutoCreateRf86Test {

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
        if (prev == null) {
            System.clearProperty(key);
        } else {
            System.setProperty(key, prev);
        }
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
    @DisplayName("RF-86.1: Crea automáticamente directorios anidados de jettra.storage.path y jettra.cluster_state_config_dir desde microprofile-config.properties")
    public void testAutoCreatesMissingDirectoriesFromMicroProfileConfig() throws Exception {
        Path tmp = Files.createTempDirectory("jettra_rf86_create_");
        Path mpDir = Files.createDirectories(tmp.resolve("config"));
        Path mpFile = mpDir.resolve("microprofile-config.properties");
        Path clusterSeed = mpDir.resolve("cluster.config");

        Path missingStorage = tmp.resolve("nested/storage/node01/data");
        Path missingState = tmp.resolve("nested/state/node01/cluster");
        int g1 = freePort();
        int r1 = freePort();

        String prevMp = System.getProperty("microprofile.config.file");
        String prevCfg = System.getProperty("cluster.config.path");
        String prevStorageSys = System.getProperty("jettra.storage.path");
        String prevStateSys = System.getProperty("jettra.cluster_state_config_dir");

        JettraStoreServer server = null;
        try {
            System.clearProperty("jettra.storage.path");
            System.clearProperty("jettra.cluster_state_config_dir");

            Files.writeString(clusterSeed, String.format("""
                    cluster.node.1.id=rf86-node-01
                    cluster.node.1.role=PRIMARY
                    cluster.node.1.ip=127.0.0.1
                    cluster.node.1.grpc.port=%d
                    cluster.node.1.rest.port=%d
                    """, g1, r1), StandardCharsets.UTF_8);

            Files.writeString(mpFile, String.format("""
                    cluster.node.id=rf86-node-01
                    cluster.node.role=PRIMARY
                    cluster.node.ip=127.0.0.1
                    cluster.node.grpc.port=%d
                    cluster.node.rest.port=%d
                    cluster.multinode.active=off
                    jettrapolice.active=false
                    jettra.storage.path=%s
                    jettra.cluster_state_config_dir=%s
                    """, g1, r1, missingStorage.toAbsolutePath(), missingState.toAbsolutePath()), StandardCharsets.UTF_8);

            System.setProperty("microprofile.config.file", mpFile.toAbsolutePath().toString());
            System.setProperty("cluster.config.path", clusterSeed.toAbsolutePath().toString());

            JettraAssert.assertFalse(Files.exists(missingStorage), "El directorio storage no debe existir antes del arranque");
            JettraAssert.assertFalse(Files.exists(missingState), "El directorio state no debe existir antes del arranque");

            JettraConfigValidator.ValidationResult valRes = JettraConfigValidator.validateAndBootstrapOrHalt(false);
            JettraAssert.assertTrue(valRes.isValid(), valRes.getSummary());
            JettraAssert.assertTrue(Files.isDirectory(missingStorage), "jettra.storage.path debe crearse automáticamente");
            JettraAssert.assertTrue(Files.isDirectory(missingState), "jettra.cluster_state_config_dir debe crearse automáticamente");

            JettraStoreConfig cfg = JettraStoreConfig.load();
            JettraAssert.assertEquals(missingStorage.toAbsolutePath().normalize().toString(),
                    Path.of(cfg.getStoragePath()).toAbsolutePath().normalize().toString());
            JettraAssert.assertEquals(missingState.toAbsolutePath().normalize().toString(),
                    Path.of(cfg.getClusterStateConfigDir()).toAbsolutePath().normalize().toString());

            server = new JettraStoreServer(cfg);
            server.start();
            JettraAssert.assertTrue(Files.exists(missingState.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME)),
                    "Debe existir cluster-state.config dentro de jettra.cluster_state_config_dir");

            // Idempotencia: reiniciar cuando ambos directorios y datos ya existen conserva archivos previos
            Path marker = missingStorage.resolve("existing-marker.txt");
            Files.writeString(marker, "preserve-rf86", StandardCharsets.UTF_8);
            server.stop();
            server = null;

            JettraConfigValidator.ValidationResult valRes2 = JettraConfigValidator.validateAndBootstrapOrHalt(false);
            JettraAssert.assertTrue(valRes2.isValid(), "Segundo arranque con directorios existentes debe ser idempotente");
            JettraStoreConfig cfg2 = JettraStoreConfig.load();
            server = new JettraStoreServer(cfg2);
            server.start();
            JettraAssert.assertEquals("preserve-rf86", Files.readString(marker, StandardCharsets.UTF_8),
                    "El arranque idempotente no debe alterar archivos previos del almacenamiento");
        } finally {
            if (server != null) try { server.stop(); } catch (Exception ignored) {}
            restoreProp("microprofile.config.file", prevMp);
            restoreProp("cluster.config.path", prevCfg);
            restoreProp("jettra.storage.path", prevStorageSys);
            restoreProp("jettra.cluster_state_config_dir", prevStateSys);
            deleteTree(tmp);
        }
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g1, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", r1, 2000));
    }

    @Test
    @DisplayName("RF-86.2: Maneja valores vacíos sin NPE y rechaza rutas inválidas, archivos regulares o sin permisos")
    public void testEmptyValuesSafeAndInvalidOrUnwritablePathsRejected() throws Exception {
        Path tmp = Files.createTempDirectory("jettra_rf86_err_");
        String prevStorageSys = System.getProperty("jettra.storage.path");
        String prevStateSys = System.getProperty("jettra.cluster_state_config_dir");

        try {
            // 1. Valores vacíos/en blanco ignorados sin NullPointerException
            System.setProperty("jettra.storage.path", "   ");
            System.setProperty("jettra.cluster_state_config_dir", "");
            Properties blankMp = new Properties();
            blankMp.setProperty("jettra.storage.path", "  ");
            blankMp.setProperty("jettra.cluster_state_config_dir", "");

            Path safeStorage = JettraConfigValidator.ensureStoragePathDirExists(blankMp);
            Path safeState = JettraConfigValidator.ensureClusterStateConfigDirExists(blankMp);
            JettraAssert.assertTrue(Files.isDirectory(safeStorage));
            JettraAssert.assertTrue(Files.isDirectory(safeState));

            // 2. Conflicto con archivo regular existente en jettra.storage.path
            System.clearProperty("jettra.storage.path");
            System.clearProperty("jettra.cluster_state_config_dir");
            Path regularFile = tmp.resolve("not-a-directory.txt");
            Files.writeString(regularFile, "soy un archivo", StandardCharsets.UTF_8);

            Properties conflictStorageProps = new Properties();
            conflictStorageProps.setProperty("jettra.storage.path", regularFile.toAbsolutePath().toString());
            conflictStorageProps.setProperty("jettra.cluster_state_config_dir", tmp.resolve("ok-state").toAbsolutePath().toString());
            JettraAssert.assertThrows(JettraConfigurationException.class,
                    () -> new JettraStoreConfig(conflictStorageProps));

            // 3. Conflicto con archivo regular existente en jettra.cluster_state_config_dir
            Properties conflictStateProps = new Properties();
            conflictStateProps.setProperty("jettra.storage.path", tmp.resolve("ok-storage").toAbsolutePath().toString());
            conflictStateProps.setProperty("jettra.cluster_state_config_dir", regularFile.toAbsolutePath().toString());
            JettraAssert.assertThrows(JettraConfigurationException.class,
                    () -> new JettraStoreConfig(conflictStateProps));

            // 4. Ruta sintácticamente inválida (carácter NUL)
            Properties invalidPathProps = new Properties();
            invalidPathProps.setProperty("jettra.storage.path", tmp.toAbsolutePath() + "/bad\0path");
            invalidPathProps.setProperty("jettra.cluster_state_config_dir", tmp.resolve("ok-state-2").toAbsolutePath().toString());
            JettraAssert.assertThrows(JettraConfigurationException.class,
                    () -> new JettraStoreConfig(invalidPathProps));

            // 5. Permisos insuficientes (cuando el SO permita restringir permisos de directorio)
            Path readOnlyParent = Files.createDirectories(tmp.resolve("readonly-parent"));
            if (readOnlyParent.toFile().setWritable(false, false)) {
                try {
                    if (!Files.isWritable(readOnlyParent)) {
                        Properties unwritableProps = new Properties();
                        unwritableProps.setProperty("jettra.storage.path",
                                readOnlyParent.resolve("child-storage").toAbsolutePath().toString());
                        unwritableProps.setProperty("jettra.cluster_state_config_dir",
                                tmp.resolve("ok-state-3").toAbsolutePath().toString());
                        JettraAssert.assertThrows(JettraConfigurationException.class,
                                () -> new JettraStoreConfig(unwritableProps));
                    }
                } finally {
                    readOnlyParent.toFile().setWritable(true, false);
                }
            }
        } finally {
            restoreProp("jettra.storage.path", prevStorageSys);
            restoreProp("jettra.cluster_state_config_dir", prevStateSys);
            deleteTree(tmp);
        }
    }
}
