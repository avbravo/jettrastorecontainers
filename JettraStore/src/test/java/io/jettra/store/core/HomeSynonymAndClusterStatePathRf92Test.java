package io.jettra.store.core;

import io.jettra.store.JettraStoreServer;
import io.jettra.store.JettraTestCleanup;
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
import java.util.Properties;

import static io.jettra.test.core.JettraAssert.*;

/**
 * Pruebas JettraTest para #RF-92:
 * <ul>
 *   <li>ACCION-0: {@code $HOME} y {@code ${HOME}} actúan como sinónimos exactos de {@code ~}
 *       en {@code microprofile-config.properties}.</li>
 *   <li>ACCION-1: {@code script/create-nodes.sh} no crea {@code ~/jettra-cluster-state}.</li>
 *   <li>ACCION-2: Soporte completo de {@code jettra.clusterstate.path} en JettraStore,
 *       incremento sincronizado con {@code jettra.storage.path} en {@code create-nodes.sh}
 *       y documentación en {@code guide/book.md}.</li>
 * </ul>
 */
public class HomeSynonymAndClusterStatePathRf92Test {

    private static JettraClusterStateBackupManager.BackupHandle stateBackup;

    @BeforeAll
    public static void protectState() {
        stateBackup = JettraClusterStateBackupManager.protectConfigured();
    }

    @AfterAll
    public static void cleanup() {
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

    @Test
    @DisplayName("RF-92 ACCION-0 y ACCION-2: $HOME y ~ resuelven al mismo path en jettra.storage.path y jettra.clusterstate.path")
    public void testDollarHomeSynonymAndClusterStatePathRuntime() throws Exception {
        Path fakeHome = Files.createTempDirectory("jettra_rf92_home_");
        String prevHome = System.getProperty("user.home");
        String prevMp = System.getProperty("microprofile.config.file");
        String prevCfg = System.getProperty("cluster.config.path");
        String prevStorage = System.getProperty("jettra.storage.path");
        String prevStatePath = System.getProperty("jettra.clusterstate.path");
        String prevStateDir = System.getProperty("jettra.cluster_state_config_dir");

        int g1 = freePort();
        int r1 = freePort();
        JettraStoreServer server = null;

        try {
            System.setProperty("user.home", fakeHome.toAbsolutePath().toString());
            System.clearProperty("cluster.config.path");
            System.clearProperty("jettra.storage.path");
            System.clearProperty("jettra.clusterstate.path");
            System.clearProperty("jettra.cluster_state_config_dir");

            // ACCION-0: ~, $HOME y ${HOME} son sinónimos exactos
            Path expectedStorage = fakeHome.resolve("jettra-storage/data").toAbsolutePath().normalize();
            Path expectedClusterState = fakeHome.resolve("jettra-storage/jettra-cluster-state").toAbsolutePath().normalize();

            assertEquals(expectedStorage.toString(),
                    Path.of(JettraConfigValidator.expandPathPlaceholders("~/jettra-storage/data")).toAbsolutePath().normalize().toString());
            assertEquals(expectedStorage.toString(),
                    Path.of(JettraConfigValidator.expandPathPlaceholders("$HOME/jettra-storage/data")).toAbsolutePath().normalize().toString());
            assertEquals(expectedStorage.toString(),
                    Path.of(JettraConfigValidator.expandPathPlaceholders("${HOME}/jettra-storage/data")).toAbsolutePath().normalize().toString());
            assertEquals(expectedClusterState.toString(),
                    Path.of(JettraConfigValidator.expandPathPlaceholders("~/jettra-storage/jettra-cluster-state")).toAbsolutePath().normalize().toString());
            assertEquals(expectedClusterState.toString(),
                    Path.of(JettraConfigValidator.expandPathPlaceholders("$HOME/jettra-storage/jettra-cluster-state")).toAbsolutePath().normalize().toString());

            // Arranque real de JettraStore usando $HOME en jettra.storage.path y jettra.clusterstate.path
            Path mpDir = Files.createDirectories(fakeHome.resolve("node-cfg"));
            Path mpFile = mpDir.resolve("microprofile-config.properties");
            Files.writeString(mpFile, String.format("""
                    cluster.node.id=node-01
                    cluster.node.role=PRIMARY
                    cluster.node.ip=127.0.0.1
                    cluster.node.grpc.port=%d
                    cluster.node.rest.port=%d
                    cluster.multinode.active=on
                    jettrapolice.active=false
                    jettra.samples.autoload=false
                    jettra.storage.path=$HOME/jettra-storage/data
                    jettra.clusterstate.path=$HOME/jettra-storage/jettra-cluster-state
                    """, g1, r1), StandardCharsets.UTF_8);

            System.setProperty("microprofile.config.file", mpFile.toAbsolutePath().toString());
            JettraStoreConfig cfg = JettraStoreConfig.load();
            assertEquals(expectedStorage.toString(), Path.of(cfg.getStoragePath()).toAbsolutePath().normalize().toString(),
                    "jettra.storage.path con $HOME debe resolver al home del usuario");
            assertEquals(expectedClusterState.toString(), Path.of(cfg.getClusterStateConfigDir()).toAbsolutePath().normalize().toString(),
                    "jettra.clusterstate.path con $HOME debe resolver al home del usuario");

            server = new JettraStoreServer(cfg);
            server.start();

            Path stateFile = expectedClusterState.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME);
            assertTrue(Files.exists(stateFile) && Files.size(stateFile) > 0,
                    "cluster-state.config debe almacenarse en <jettra.clusterstate.path>/cluster-state.config");
            assertFalse(Files.exists(fakeHome.resolve("jettra-cluster-state")),
                    "No debe crearse ~/jettra-cluster-state cuando se usa jettra.clusterstate.path");
        } finally {
            if (server != null) try { server.stop(); } catch (Exception ignored) {}
            System.setProperty("user.home", prevHome);
            restoreProp("microprofile.config.file", prevMp);
            restoreProp("cluster.config.path", prevCfg);
            restoreProp("jettra.storage.path", prevStorage);
            restoreProp("jettra.clusterstate.path", prevStatePath);
            restoreProp("jettra.cluster_state_config_dir", prevStateDir);
            JettraTestCleanup.deleteRecursively(fakeHome);
        }
        assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g1, 3000));
        assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", r1, 3000));
    }

    @Test
    @DisplayName("RF-92 ACCION-1 y ACCION-2: create-nodes.sh no crea ~/jettra-cluster-state y aplica modo de path 1 y 2 a jettra.clusterstate.path")
    public void testCreateNodesScriptHandlesClusterStatePathAndNeverCreatesLegacyDir() throws Exception {
        Path fakeHomeMode2 = Files.createTempDirectory("jettra_rf92_nodes_m2_");
        Path fakeHomeMode1 = Files.createTempDirectory("jettra_rf92_nodes_m1_");
        try {
            // Modo 2: incrementar con el número de nodo
            ProcessBuilder pb2 = new ProcessBuilder(
                    "bash", "script/create-nodes.sh",
                    "--nodes", "2", "--port-mode", "2", "--ip-mode", "1", "--heap", "2", "--path-mode", "2");
            pb2.environment().put("HOME", fakeHomeMode2.toAbsolutePath().toString());
            pb2.redirectErrorStream(true);
            Process p2 = pb2.start();
            String out2 = new String(p2.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            assertEquals(0, p2.waitFor(), "create-nodes.sh --path-mode 2 debe finalizar con código 0:\n" + out2);

            assertFalse(Files.exists(fakeHomeMode2.resolve("jettra-cluster-state")),
                    "ACCION-1: create-nodes.sh NO debe crear ~/jettra-cluster-state");
            assertFalse(Files.exists(fakeHomeMode2.resolve("jettra-cluster-state-01")),
                    "ACCION-1: create-nodes.sh NO debe crear ~/jettra-cluster-state-01");
            assertFalse(Files.exists(fakeHomeMode2.resolve("jettra-cluster-state-02")),
                    "ACCION-1: create-nodes.sh NO debe crear ~/jettra-cluster-state-02");

            assertTrue(Files.isDirectory(fakeHomeMode2.resolve("jettra-storage-01/data")));
            assertTrue(Files.isDirectory(fakeHomeMode2.resolve("jettra-storage-01/jettra-cluster-state")));
            assertTrue(Files.isDirectory(fakeHomeMode2.resolve("jettra-storage-02/data")));
            assertTrue(Files.isDirectory(fakeHomeMode2.resolve("jettra-storage-02/jettra-cluster-state")));

            Properties n1Props2 = JettraConfigValidator.loadProperties(
                    fakeHomeMode2.resolve("jettra-node-01/config/microprofile-config.properties"));
            Properties n2Props2 = JettraConfigValidator.loadProperties(
                    fakeHomeMode2.resolve("jettra-node-02/config/microprofile-config.properties"));

            assertEquals("$HOME/jettra-storage-01/data", n1Props2.getProperty("jettra.storage.path"));
            assertEquals("$HOME/jettra-storage-01/jettra-cluster-state", n1Props2.getProperty("jettra.clusterstate.path"));
            assertNull(n1Props2.getProperty("jettra.cluster_state_config_dir"),
                    "create-nodes.sh no debe escribir la clave legada jettra.cluster_state_config_dir");

            assertEquals("$HOME/jettra-storage-02/data", n2Props2.getProperty("jettra.storage.path"));
            assertEquals("$HOME/jettra-storage-02/jettra-cluster-state", n2Props2.getProperty("jettra.clusterstate.path"));
            assertNull(n2Props2.getProperty("jettra.cluster_state_config_dir"));

            // Verificar que solo existan los directorios esperados bajo fakeHomeMode2 (ningún directorio extra)
            assertFalse(Files.exists(fakeHomeMode2.resolve("jettra-storage-01/data/jettra-cluster")));
            assertFalse(Files.exists(fakeHomeMode2.resolve("jettra-storage-02/data/jettra-cluster")));
            assertFalse(Files.exists(fakeHomeMode2.resolve("~")));
            assertFalse(Files.exists(fakeHomeMode2.resolve("$HOME")));

            // Modo 1: mantener el mismo path en todos los nodos
            ProcessBuilder pb1 = new ProcessBuilder(
                    "bash", "script/create-nodes.sh",
                    "--nodes", "2", "--port-mode", "1", "--ip-mode", "1", "--heap", "2", "--path-mode", "1");
            pb1.environment().put("HOME", fakeHomeMode1.toAbsolutePath().toString());
            pb1.redirectErrorStream(true);
            Process p1 = pb1.start();
            String out1 = new String(p1.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            assertEquals(0, p1.waitFor(), "create-nodes.sh --path-mode 1 debe finalizar con código 0:\n" + out1);

            assertFalse(Files.exists(fakeHomeMode1.resolve("jettra-cluster-state")),
                    "ACCION-1: create-nodes.sh --path-mode 1 NO debe crear ~/jettra-cluster-state");
            assertTrue(Files.isDirectory(fakeHomeMode1.resolve("jettra-storage/data")));
            assertTrue(Files.isDirectory(fakeHomeMode1.resolve("jettra-storage/jettra-cluster-state")));
            assertFalse(Files.exists(fakeHomeMode1.resolve("jettra-storage/data/jettra-cluster")));

            Properties n1Props1 = JettraConfigValidator.loadProperties(
                    fakeHomeMode1.resolve("jettra-node-01/config/microprofile-config.properties"));
            Properties n2Props1 = JettraConfigValidator.loadProperties(
                    fakeHomeMode1.resolve("jettra-node-02/config/microprofile-config.properties"));

            assertEquals("$HOME/jettra-storage/data", n1Props1.getProperty("jettra.storage.path"));
            assertEquals("$HOME/jettra-storage/jettra-cluster-state", n1Props1.getProperty("jettra.clusterstate.path"));
            assertEquals("$HOME/jettra-storage/data", n2Props1.getProperty("jettra.storage.path"));
            assertEquals("$HOME/jettra-storage/jettra-cluster-state", n2Props1.getProperty("jettra.clusterstate.path"));

            // Verificar documentación en JettraStore/guide/book.md y microprofile-config.properties por defecto
            Properties mpDefaults = JettraConfigValidator.loadProperties(
                    Path.of("src/main/resources/META-INF/microprofile-config.properties"));
            assertEquals("$HOME/jettra-storage/data", mpDefaults.getProperty("jettra.storage.path"));
            assertEquals("$HOME/jettra-storage/jettra-cluster-state", mpDefaults.getProperty("jettra.clusterstate.path"));

            String bookMd = Files.readString(Path.of("guide/book.md"), StandardCharsets.UTF_8);
            assertTrue(bookMd.contains("RF-92"), "guide/book.md debe documentar RF-92");
            assertTrue(bookMd.contains("jettra.clusterstate.path"), "guide/book.md debe documentar jettra.clusterstate.path");
            assertTrue(bookMd.contains("$HOME"), "guide/book.md debe documentar $HOME como sinónimo de ~");
        } finally {
            JettraTestCleanup.deleteRecursively(fakeHomeMode2);
            JettraTestCleanup.deleteRecursively(fakeHomeMode1);
        }
    }

    @Test
    @DisplayName("RF-94: start-node.sh revisa conf/microprofile-config.properties y garantiza que solo se creen jettra.storage.path y jettra.clusterstate.path")
    public void testStartNodeScriptChecksConfMicroProfileAndCreatesOnlyConfiguredDirs() throws Exception {
        Path sandbox = Files.createTempDirectory("jettra_rf94_start_");
        Path fakeHome = Files.createDirectories(sandbox.resolve("userhome"));
        Path workDir = Files.createDirectories(sandbox.resolve("workdir"));
        Path confDir = Files.createDirectories(workDir.resolve("conf"));
        Path fakeBin = Files.createDirectories(sandbox.resolve("bin"));
        Path capturedArgsFile = sandbox.resolve("captured-java-args.txt");

        int g1 = freePort();
        int r1 = freePort();
        String prevHome = System.getProperty("user.home");
        String prevMp = System.getProperty("microprofile.config.file");
        String prevCfg = System.getProperty("cluster.config.path");
        String prevStorage = System.getProperty("jettra.storage.path");
        String prevStatePath = System.getProperty("jettra.clusterstate.path");
        String prevStateDir = System.getProperty("jettra.cluster_state_config_dir");
        JettraStoreServer server = null;

        try {
            // Copiar start-node.sh real al workdir y preparar conf/microprofile-config.properties con $HOME
            Path startScriptCopy = workDir.resolve("start-node.sh");
            Files.copy(Path.of("script/start-node.sh"), startScriptCopy);
            startScriptCopy.toFile().setExecutable(true);

            Path confMp = confDir.resolve("microprofile-config.properties");
            Files.writeString(confMp, String.format("""
                    cluster.node.id=node-01
                    cluster.node.role=PRIMARY
                    cluster.node.ip=127.0.0.1
                    cluster.node.grpc.port=%d
                    cluster.node.rest.port=%d
                    cluster.multinode.active=on
                    jettrapolice.active=false
                    jettra.samples.autoload=false
                    jettra.storage.path =$HOME/jettra-storage/data
                    jettra.clusterstate.path =$HOME/jettra-storage/jettra-cluster-state
                    """, g1, r1), StandardCharsets.UTF_8);

            // Stub de java para capturar argumentos exactos tras la verificación de directorios de start-node.sh
            Path fakeJava = fakeBin.resolve("java");
            Files.writeString(fakeJava, "#!/bin/bash\nprintf '%s\\n' \"$@\" > \"" + capturedArgsFile.toAbsolutePath() + "\"\nexit 0\n",
                    StandardCharsets.UTF_8);
            fakeJava.toFile().setExecutable(true);

            ProcessBuilder pb = new ProcessBuilder("bash", startScriptCopy.toAbsolutePath().toString());
            pb.directory(workDir.toFile());
            pb.environment().put("HOME", fakeHome.toAbsolutePath().toString());
            pb.environment().put("PATH", fakeBin.toAbsolutePath() + ":" + System.getenv("PATH"));
            pb.environment().remove("JETTRA_STORAGE_PATH");
            pb.environment().remove("JETTRA_CLUSTERSTATE_PATH");
            pb.environment().remove("JETTRA_CLUSTER_STATE_CONFIG_DIR");
            pb.environment().remove("MICROPROFILE_CONFIG_FILE");
            pb.redirectErrorStream(true);

            Process proc = pb.start();
            String scriptOut = new String(proc.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            assertEquals(0, proc.waitFor(), "start-node.sh debe completarse correctamente:\n" + scriptOut);

            Path expectedStorage = fakeHome.resolve("jettra-storage/data").toAbsolutePath().normalize();
            Path expectedState = fakeHome.resolve("jettra-storage/jettra-cluster-state").toAbsolutePath().normalize();

            // 1. Verificar que start-node.sh leyó conf/microprofile-config.properties y pasó rutas expandidas
            String javaArgs = Files.readString(capturedArgsFile, StandardCharsets.UTF_8);
            assertTrue(javaArgs.contains("-Dmicroprofile.config.file=conf/microprofile-config.properties"),
                    "start-node.sh debe leer conf/microprofile-config.properties:\n" + javaArgs);
            assertTrue(javaArgs.contains("-Djettra.storage.path=" + expectedStorage),
                    "start-node.sh debe pasar -Djettra.storage.path expandido desde $HOME:\n" + javaArgs);
            assertTrue(javaArgs.contains("-Djettra.clusterstate.path=" + expectedState),
                    "start-node.sh debe pasar -Djettra.clusterstate.path expandido desde $HOME:\n" + javaArgs);

            // 2. Verificar que SOLO se crearon los directorios esperados bajo fakeHome
            java.util.Set<Path> expectedDirs = java.util.Set.of(
                    fakeHome.toAbsolutePath().normalize(),
                    fakeHome.resolve("jettra-storage").toAbsolutePath().normalize(),
                    expectedStorage,
                    expectedState
            );
            try (var stream = Files.walk(fakeHome)) {
                java.util.Set<Path> actualDirs = stream
                        .filter(Files::isDirectory)
                        .map(p -> p.toAbsolutePath().normalize())
                        .collect(java.util.stream.Collectors.toSet());
                assertEquals(expectedDirs, actualDirs,
                        "start-node.sh debe crear ÚNICAMENTE jettra.storage.path y jettra.clusterstate.path bajo $HOME");
            }

            // 3. Verificar también que el arranque real de JettraStoreServer con esas propiedades no cree carpetas extra
            System.setProperty("user.home", fakeHome.toAbsolutePath().toString());
            System.clearProperty("cluster.config.path");
            System.clearProperty("jettra.storage.path");
            System.clearProperty("jettra.clusterstate.path");
            System.clearProperty("jettra.cluster_state_config_dir");
            System.setProperty("microprofile.config.file", confMp.toAbsolutePath().toString());

            JettraStoreConfig cfg = JettraStoreConfig.load();
            server = new JettraStoreServer(cfg);
            server.start();
            assertTrue(Files.exists(expectedState.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME)),
                    "cluster-state.config debe crearse dentro de jettra.clusterstate.path");

            try (var stream = Files.walk(fakeHome)) {
                java.util.Set<Path> actualDirsAfterBoot = stream
                        .filter(Files::isDirectory)
                        .map(p -> p.toAbsolutePath().normalize())
                        .collect(java.util.stream.Collectors.toSet());
                assertEquals(expectedDirs, actualDirsAfterBoot,
                        "JettraStoreServer.start() NO debe crear directorios adicionales fuera de jettra.storage.path y jettra.clusterstate.path");
            }
        } finally {
            if (server != null) try { server.stop(); } catch (Exception ignored) {}
            System.setProperty("user.home", prevHome);
            restoreProp("microprofile.config.file", prevMp);
            restoreProp("cluster.config.path", prevCfg);
            restoreProp("jettra.storage.path", prevStorage);
            restoreProp("jettra.clusterstate.path", prevStatePath);
            restoreProp("jettra.cluster_state_config_dir", prevStateDir);
            JettraTestCleanup.deleteRecursively(sandbox);
        }
        assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g1, 3000));
        assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", r1, 3000));
    }

    @Test
    @DisplayName("RF-96: Imágenes Docker y docker-compose usan HOME=/jettra y jettra.clusterstate.path sin AccessDeniedException en /jettra-storage")
    public void testDockerImagesAndRootHomeProtectionRf96() throws Exception {
        // 1. Simular contenedor donde user.home="/" (no escribible por USER 1000:1000): nunca debe resolver a /jettra-storage/...
        String prevHome = System.getProperty("user.home");
        try {
            System.setProperty("user.home", "/");
            if (!Files.isWritable(Path.of("/"))) {
                String expanded = JettraConfigValidator.expandPathPlaceholders("$HOME/jettra-storage/jettra-cluster-state");
                Path resolved = Path.of(expanded).toAbsolutePath().normalize();
                assertFalse(resolved.toString().equals("/jettra-storage/jettra-cluster-state"),
                        "Con user.home='/' no escribible, $HOME/jettra-storage/jettra-cluster-state nunca debe resolver a /jettra-storage/jettra-cluster-state");
            }
        } finally {
            System.setProperty("user.home", prevHome);
        }

        // 2. Verificar JettraStore/Dockerfile
        String storeDockerfile = Files.readString(Path.of("Dockerfile"), StandardCharsets.UTF_8);
        assertTrue(storeDockerfile.contains("HOME=/jettra"), "Dockerfile debe definir ENV HOME=/jettra");
        assertTrue(storeDockerfile.contains("JETTRA_CLUSTERSTATE_PATH=/jettra/data/jettra-cluster-state"),
                "Dockerfile debe definir ENV JETTRA_CLUSTERSTATE_PATH=/jettra/data/jettra-cluster-state");
        assertTrue(storeDockerfile.contains("-Djettra.clusterstate.path=${STATE_DIR}"),
                "Dockerfile debe pasar -Djettra.clusterstate.path=${STATE_DIR}");
        assertFalse(storeDockerfile.contains("JETTRA_CLUSTER_STATE_CONFIG_DIR"),
                "Dockerfile no debe contener referencias a JETTRA_CLUSTER_STATE_CONFIG_DIR");
        assertFalse(storeDockerfile.contains("jettra.cluster_state_config_dir"),
                "Dockerfile no debe contener referencias a jettra.cluster_state_config_dir");

        // 2b. Validar que ENTRYPOINT de cada Dockerfile sea JSON estricto válido (exec-form) y script POSIX sh válido
        for (Path dfPath : java.util.List.of(
                Path.of("Dockerfile"),
                Path.of("../JettraStoreShell/Dockerfile"),
                Path.of("../JettraStoreExplorer/Dockerfile"))) {
            if (!Files.exists(dfPath)) continue;
            String dfContent = Files.readString(dfPath, StandardCharsets.UTF_8);
            int epIdx = dfContent.lastIndexOf("ENTRYPOINT ");
            assertTrue(epIdx >= 0, dfPath + " debe declarar ENTRYPOINT");
            String epJson = dfContent.substring(epIdx + "ENTRYPOINT ".length())
                    .replace("\\\r\n", "")
                    .replace("\\\n", "")
                    .trim();
            java.util.List<String> args = parseStrictJsonStringArray(epJson, dfPath.toString());
            assertTrue(args.size() >= 3 && "sh".equals(args.get(0)) && "-c".equals(args.get(1)),
                    dfPath + " ENTRYPOINT debe ser un arreglo JSON exec-form [\"sh\", \"-c\", \"...\"] válido");
            String shScript = args.get(2);
            Process shCheck = new ProcessBuilder("sh", "-n", "-c", shScript).redirectErrorStream(true).start();
            String shErr = new String(shCheck.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            assertEquals(0, shCheck.waitFor(), dfPath + " ENTRYPOINT debe tener sintaxis POSIX sh válida: " + shErr);
        }

        // 3. Verificar JettraStore/docker-compose.yml y docker-compose-test-cluster-nodes.yml
        for (Path composePath : java.util.List.of(
                Path.of("docker-compose.yml"),
                Path.of("docker-compose-test-cluster-nodes.yml"),
                Path.of("../docker-compose.yml"),
                Path.of("../docker-compose-single-node.yml"))) {
            if (!Files.exists(composePath)) continue;
            String yaml = Files.readString(composePath, StandardCharsets.UTF_8);
            assertTrue(yaml.contains("JETTRA_CLUSTERSTATE_PATH=/jettra/data/jettra-cluster-state"),
                    composePath + " debe definir JETTRA_CLUSTERSTATE_PATH=/jettra/data/jettra-cluster-state");
            assertTrue(yaml.contains("HOME=/jettra"),
                    composePath + " debe definir HOME=/jettra en los servicios JettraStore");
            assertFalse(yaml.contains("JETTRA_CLUSTER_STATE_CONFIG_DIR"),
                    composePath + " no debe contener referencias legadas a JETTRA_CLUSTER_STATE_CONFIG_DIR");
            assertFalse(yaml.contains("jettra.cluster_state_config_dir"),
                    composePath + " no debe contener referencias legadas a jettra.cluster_state_config_dir");
        }

        // 4. Verificar Dockerfiles de Shell y Explorer
        for (Path df : java.util.List.of(
                Path.of("../JettraStoreShell/Dockerfile"),
                Path.of("../JettraStoreExplorer/Dockerfile"))) {
            if (!Files.exists(df)) continue;
            String txt = Files.readString(df, StandardCharsets.UTF_8);
            assertTrue(txt.contains("JETTRA_CLUSTERSTATE_PATH=/app/cluster-state"), df + " debe usar JETTRA_CLUSTERSTATE_PATH");
            assertTrue(txt.contains("-Djettra.clusterstate.path="), df + " debe pasar -Djettra.clusterstate.path");
            assertFalse(txt.contains("JETTRA_CLUSTER_STATE_CONFIG_DIR"), df + " no debe contener JETTRA_CLUSTER_STATE_CONFIG_DIR");
        }

        // 5. Verificar documentación RF-96 y ausencia de clave legada en JettraStore/guide/book.md
        String bookMd = Files.readString(Path.of("guide/book.md"), StandardCharsets.UTF_8);
        assertTrue(bookMd.contains("RF-96"), "guide/book.md debe documentar RF-96");
        assertFalse(bookMd.contains("jettra.cluster_state_config_dir"),
                "guide/book.md no debe contener referencias a jettra.cluster_state_config_dir");
        assertFalse(bookMd.contains("JETTRA_CLUSTER_STATE_CONFIG_DIR"),
                "guide/book.md no debe contener referencias a JETTRA_CLUSTER_STATE_CONFIG_DIR");
    }

    private static java.util.List<String> parseStrictJsonStringArray(String json, String source) {
        int i = 0;
        int n = json.length();
        while (i < n && Character.isWhitespace(json.charAt(i))) i++;
        assertTrue(i < n && json.charAt(i) == '[', source + ": JSON debe iniciar con '['");
        i++;
        java.util.List<String> result = new java.util.ArrayList<>();
        while (i < n) {
            while (i < n && Character.isWhitespace(json.charAt(i))) i++;
            if (i < n && json.charAt(i) == ']') {
                return result;
            }
            assertTrue(i < n && json.charAt(i) == '"', source + ": Se esperaba '\"' en posición " + i);
            i++;
            StringBuilder sb = new StringBuilder();
            boolean closed = false;
            while (i < n) {
                char c = json.charAt(i++);
                if (c == '"') {
                    closed = true;
                    break;
                }
                if (c == '\\') {
                    assertTrue(i < n, source + ": Escape incompleto al final de cadena JSON");
                    char esc = json.charAt(i++);
                    switch (esc) {
                        case '"' -> sb.append('"');
                        case '\\' -> sb.append('\\');
                        case '/' -> sb.append('/');
                        case 'b' -> sb.append('\b');
                        case 'f' -> sb.append('\f');
                        case 'n' -> sb.append('\n');
                        case 'r' -> sb.append('\r');
                        case 't' -> sb.append('\t');
                        default -> fail(source + ": Secuencia de escape JSON inválida '\\" + esc + "' en ENTRYPOINT");
                    }
                } else {
                    sb.append(c);
                }
            }
            assertTrue(closed, source + ": Cadena JSON sin comilla de cierre");
            result.add(sb.toString());
            while (i < n && Character.isWhitespace(json.charAt(i))) i++;
            if (i < n && json.charAt(i) == ',') {
                i++;
            } else {
                assertTrue(i < n && json.charAt(i) == ']', source + ": Se esperaba ',' o ']' en posición " + i);
            }
        }
        fail(source + ": Arreglo JSON sin ']' de cierre");
        return result;
    }
}
