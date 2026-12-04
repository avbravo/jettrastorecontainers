package io.jettra.store.explorer;

import io.jettra.server.core.JettraServer;
import io.jettra.store.JettraStoreServer;
import io.jettra.store.core.JettraClusterStateBackupManager;
import io.jettra.store.core.JettraConfigValidator;
import io.jettra.store.core.JettraStoreConfig;
import io.jettra.store.core.StorageMode;
import io.jettra.store.explorer.model.ConnectionProfile;
import io.jettra.store.explorer.plugin.JettraStorePlugin;
import io.jettra.test.annotation.AfterAll;
import io.jettra.test.annotation.BeforeAll;
import io.jettra.test.annotation.DisplayName;
import io.jettra.test.annotation.Test;
import io.jettra.test.core.JettraAssert;

import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Properties;

/**
 * Pruebas JettraTest para RF-85 en JettraStoreExplorer:
 * Diálogo de confirmación JettraFlux/Flowbite/Vanilla JS al eliminar conexiones en /connections,
 * flujo de cancelar/confirmar, limpieza segura de sesión activa y manejo de errores.
 */
public class ConnectionDeleteConfirmRf85ExplorerTest {

    private static JettraClusterStateBackupManager.BackupHandle backupHandle;

    @BeforeAll
    static void protectState() {
        backupHandle = JettraClusterStateBackupManager.protectConfigured();
    }

    @AfterAll
    static void restoreState() {
        try {
            App.stopAllApplications();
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

    @Test
    @DisplayName("RF-85: Diálogo modal de confirmación al presionar Eliminar en /connections (Abrir, Cancelar, Confirmar y limpiar conexión activa)")
    public void testDeleteConnectionConfirmationModalAndActiveSessionCleanup() throws Exception {
        Path tmp = Files.createTempDirectory("jettra_rf85_conn_del_");
        int g1 = freePort(), r1 = freePort();
        int g2 = freePort();
        int webPort = freePort();

        JettraStoreServer n1 = null;
        JettraServer webServer = null;
        JettraStorePlugin plugin = JettraStorePlugin.getInstance();

        String prevCfg = System.getProperty("cluster.config.path");
        String prevState = System.getProperty("jettra.cluster_state_config_dir");
        String prevStorage = System.getProperty("jettra.storage.path");
        String prevConn = System.getProperty("jettra.connection.config.file");
        String prevConnFile = System.getProperty("jettra.explorer.connections.file");
        String prevNodesFile = System.getProperty("jettra.explorer.cluster.nodes.file");
        String prevConnDir = System.getProperty("jettra.explorer.connections.dir");

        try {
            var topo = List.of(
                    new JettraConfigValidator.ClusterNodeInfo("rf85-n1", "PRIMARY", "127.0.0.1", g1, r1, tmp.resolve("n1").toString())
            );
            byte[] stateBytes = JettraConfigValidator.buildCanonicalClusterStateBytes(
                    topo, Map.of("rf85-n1", "RUNNING"), null, 1L, "rf85-cluster");

            Path clusterCfgFile = tmp.resolve("cluster.config");
            JettraConfigValidator.writeClusterConfigAtomically(clusterCfgFile, stateBytes);
            Path d1 = tmp.resolve("d1"), expState = tmp.resolve("exp-state");
            Files.createDirectories(d1);
            Files.createDirectories(expState);
            JettraConfigValidator.writeClusterConfigAtomically(d1.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME), stateBytes);
            JettraConfigValidator.writeClusterConfigAtomically(expState.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME), stateBytes);
            Files.writeString(tmp.resolve("conecction.config"),
                    "cluster.ip.nodes=127.0.0.1:" + g1 + "\nusername=admin\nmultinode=false\n");

            System.setProperty("cluster.config.path", clusterCfgFile.toAbsolutePath().toString());
            System.setProperty("jettra.storage.path", tmp.resolve("exp-storage").toAbsolutePath().toString());
            System.setProperty("jettra.connection.config.file", tmp.resolve("conecction.config").toAbsolutePath().toString());
            System.setProperty("jettra.explorer.connections.file", tmp.resolve("connections.json").toAbsolutePath().toString());
            System.setProperty("jettra.explorer.cluster.nodes.file", tmp.resolve("cluster_nodes.json").toAbsolutePath().toString());
            System.setProperty("jettra.explorer.connections.dir", tmp.resolve("conn-profiles").toAbsolutePath().toString());

            Properties p = new Properties();
            p.setProperty("cluster.node.id", "rf85-n1");
            p.setProperty("cluster.node.role", "PRIMARY");
            p.setProperty("jettra.node.ip", "127.0.0.1");
            p.setProperty("jettra.network.grpc.port", String.valueOf(g1));
            p.setProperty("jettra.network.rest.port", String.valueOf(r1));
            p.setProperty("jettra.storage.path", tmp.resolve("n1").toAbsolutePath().toString());
            p.setProperty("jettra.cluster_state_config_dir", d1.toAbsolutePath().toString());
            p.setProperty("jettra.storage.mode", "OFF_HEAP");
            p.setProperty("cluster.multinode.active", "on");
            p.setProperty("jettrapolice.active", "false");

            System.setProperty("jettra.cluster_state_config_dir", d1.toAbsolutePath().toString());
            n1 = new JettraStoreServer(new JettraStoreConfig(p,
                    JettraConfigValidator.loadProperties(d1.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME))));
            n1.start();

            System.setProperty("jettra.cluster_state_config_dir", expState.toAbsolutePath().toString());
            plugin.reloadRuntimeConfiguration();
            plugin.loadConnections();
            for (var existing : List.copyOf(plugin.getConnectionProfiles())) {
                if (!"conn_local".equalsIgnoreCase(existing.getId())) {
                    plugin.deleteProfile(existing.getId());
                }
            }
            plugin.saveOrUpdateProfile(new ConnectionProfile("conn_active", "Cluster Activo Prod", "tcp://127.0.0.1:" + g1, "admin", "admin123", true), "conn_local");
            plugin.saveOrUpdateProfile(new ConnectionProfile("conn_backup", "Cluster Respaldo QA", "tcp://127.0.0.1:" + g2, "qa", "qapass", false));
            plugin.saveOrUpdateProfile(new ConnectionProfile("conn_standby", "Cluster Contingencia", "tcp://127.0.0.1:" + g2, "ops", "opspass", false));
            var connRes = plugin.connectProfile("conn_active");
            JettraAssert.assertTrue(connRes.success(), "Debe conectar conn_active: " + connRes.message());
            plugin.refreshAllNodeStatuses(true);
            JettraAssert.assertTrue(plugin.isClusterConnected(), "Debe estar conectado antes de probar eliminación");
            JettraAssert.assertTrue(plugin.canManageUsers(), "Usuarios debe estar habilitado con PRIMARY activo");

            webServer = App.startApplication(webPort, io.jettra.server.core.storage.StorageMode.OFF_HEAP);

            HttpClient http = HttpClient.newBuilder().followRedirects(HttpClient.Redirect.NEVER).build();
            HttpResponse<String> loginRes = http.send(HttpRequest.newBuilder()
                    .uri(URI.create("http://127.0.0.1:" + webPort + "/login"))
                    .header("Content-Type", "application/x-www-form-urlencoded")
                    .POST(HttpRequest.BodyPublishers.ofString("username=admin&password=admin123&connectionId=conn_active"))
                    .build(), HttpResponse.BodyHandlers.ofString());
            String cookie = loginRes.headers().firstValue("Set-Cookie").orElse("").split(";", 2)[0];
            JettraAssert.assertFalse(cookie.isBlank(), "Debe autenticar en Explorer");

            // 1. Verificar página /connections: modal JettraFlux/Flowbite/Vanilla JS y ausencia total de window.confirm / confirm()
            HttpResponse<String> connPage = http.send(HttpRequest.newBuilder()
                    .uri(URI.create("http://127.0.0.1:" + webPort + "/connections"))
                    .header("Cookie", cookie)
                    .GET().build(), HttpResponse.BodyHandlers.ofString());
            JettraAssert.assertEquals(200, connPage.statusCode());
            String html = connPage.body();
            JettraAssert.assertFalse(html.contains("return confirm(") || html.contains("window.confirm"),
                    "No debe utilizar window.confirm nativo en /connections");
            JettraAssert.assertTrue(html.contains("id=\"deleteConnectionModal\"") && html.contains("role=\"dialog\""),
                    "Debe incluir diálogo modal de confirmación JettraFlux/Flowbite");
            JettraAssert.assertTrue(html.contains("openDeleteConnectionModal") && html.contains("closeDeleteConnectionModal"),
                    "Debe incluir manejadores Vanilla JS para abrir y cerrar el modal");
            JettraAssert.assertTrue(html.contains("ev.key === 'Escape'") && html.contains("ev.target === modal"),
                    "Debe permitir cancelar/cerrar con tecla Esc o clic fuera del modal");
            JettraAssert.assertTrue(html.contains("id=\"confirmDeleteConnectionBtn\"") && html.contains("id=\"cancelDeleteConnectionBtn\""),
                    "Debe incluir botones Confirmar y Cancelar en el modal");
            JettraAssert.assertTrue(html.contains("data-conn-id=\"conn_backup\"")
                            && html.contains("data-conn-name=\"Cluster Respaldo QA\"")
                            && html.contains("data-conn-url=\"tcp://127.0.0.1:" + g2 + "\""),
                    "El botón Eliminar debe adjuntar los metadatos de la conexión para mostrar en el diálogo");

            // 2. Simular clic/apertura del diálogo de confirmación (?confirm_delete=conn_backup): muestra datos SIN eliminar aún
            HttpResponse<String> openDialogPage = http.send(HttpRequest.newBuilder()
                    .uri(URI.create("http://127.0.0.1:" + webPort + "/connections?confirm_delete=conn_backup"))
                    .header("Cookie", cookie)
                    .GET().build(), HttpResponse.BodyHandlers.ofString());
            JettraAssert.assertEquals(200, openDialogPage.statusCode());
            String openHtml = openDialogPage.body();
            JettraAssert.assertTrue(openHtml.contains("data-target-id=\"conn_backup\"")
                            && openHtml.contains("Cluster Respaldo QA")
                            && openHtml.contains("Esta acción no se puede deshacer"),
                    "Al abrir confirmación para conn_backup debe mostrar datos y advertencia irreversible");
            JettraAssert.assertNotNull(plugin.findConnectionProfile("conn_backup"),
                    "Abrir el diálogo de confirmación NO debe eliminar aún la conexión");

            // 3. Cancelar (recargar sin confirmar): la conexión conn_backup permanece intacta
            HttpResponse<String> afterCancelPage = http.send(HttpRequest.newBuilder()
                    .uri(URI.create("http://127.0.0.1:" + webPort + "/connections"))
                    .header("Cookie", cookie)
                    .GET().build(), HttpResponse.BodyHandlers.ofString());
            JettraAssert.assertNotNull(plugin.findConnectionProfile("conn_backup"),
                    "Al cancelar el diálogo debe conservar la conexión conn_backup intacta");
            JettraAssert.assertTrue(afterCancelPage.body().contains("Cluster Respaldo QA"),
                    "El listado en /connections debe conservar Cluster Respaldo QA tras cancelar");

            // 4. Confirmar eliminación de conn_backup mediante API reactiva POST /api/connections/delete
            HttpResponse<String> delBackupRes = http.send(HttpRequest.newBuilder()
                    .uri(URI.create("http://127.0.0.1:" + webPort + "/api/connections/delete"))
                    .header("Cookie", cookie)
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString("{\"id\":\"conn_backup\"}"))
                    .build(), HttpResponse.BodyHandlers.ofString());
            JettraAssert.assertEquals(200, delBackupRes.statusCode(), delBackupRes.body());
            JettraAssert.assertTrue(delBackupRes.body().contains("\"success\":true")
                            && delBackupRes.body().contains("\"deletedId\":\"conn_backup\"")
                            && delBackupRes.body().contains("\"wasActive\":false"),
                    "Confirmar eliminación debe responder success=true y wasActive=false: " + delBackupRes.body());
            JettraAssert.assertNull(plugin.findConnectionProfile("conn_backup"),
                    "conn_backup debe haberse eliminado del repositorio");

            HttpResponse<String> afterDeletePage = http.send(HttpRequest.newBuilder()
                    .uri(URI.create("http://127.0.0.1:" + webPort + "/connections"))
                    .header("Cookie", cookie)
                    .GET().build(), HttpResponse.BodyHandlers.ofString());
            JettraAssert.assertFalse(afterDeletePage.body().contains("Cluster Respaldo QA"),
                    "/connections debe actualizar la lista removiendo Cluster Respaldo QA");
            JettraAssert.assertTrue(plugin.isClusterConnected(),
                    "Eliminar una conexión inactiva no debe cerrar la conexión activa");

            // 5. Error al intentar eliminar conexión inexistente: retorna error claro sin romper estado ni bloquear UI
            HttpResponse<String> delMissingRes = http.send(HttpRequest.newBuilder()
                    .uri(URI.create("http://127.0.0.1:" + webPort + "/api/connections/delete"))
                    .header("Cookie", cookie)
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString("{\"id\":\"conn_inexistente\"}"))
                    .build(), HttpResponse.BodyHandlers.ofString());
            JettraAssert.assertEquals(400, delMissingRes.statusCode());
            JettraAssert.assertTrue(delMissingRes.body().contains("\"success\":false")
                            && delMissingRes.body().contains("no encontrado"),
                    "Error al eliminar conexión inexistente debe devolver mensaje visible: " + delMissingRes.body());

            // 6. Confirmar eliminación de la conexión ACTIVA (conn_active): limpia sesión activa y deshabilita botones dependientes
            HttpResponse<String> delActiveRes = http.send(HttpRequest.newBuilder()
                    .uri(URI.create("http://127.0.0.1:" + webPort + "/api/connections/delete"))
                    .header("Cookie", cookie)
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString("{\"id\":\"conn_active\"}"))
                    .build(), HttpResponse.BodyHandlers.ofString());
            JettraAssert.assertEquals(200, delActiveRes.statusCode(), delActiveRes.body());
            JettraAssert.assertTrue(delActiveRes.body().contains("\"success\":true")
                            && delActiveRes.body().contains("\"wasActive\":true")
                            && delActiveRes.body().contains("\"clusterConnected\":false")
                            && delActiveRes.body().contains("\"canManageUsers\":false"),
                    "Eliminar la conexión activa debe cerrar el estado activo y deshabilitar usuarios: " + delActiveRes.body());
            JettraAssert.assertNull(plugin.findConnectionProfile("conn_active"));
            JettraAssert.assertNull(plugin.getActiveConnection(),
                    "activeConnection debe quedar null al eliminar la conexión activa");
            JettraAssert.assertFalse(plugin.isClusterConnected(),
                    "isClusterConnected() debe pasar a false al eliminar la conexión activa");
            JettraAssert.assertFalse(plugin.canManageUsers(),
                    "canManageUsers() debe pasar a false al eliminar la conexión activa");

            HttpResponse<String> statusAfterActiveDel = http.send(HttpRequest.newBuilder()
                    .uri(URI.create("http://127.0.0.1:" + webPort + "/api/cluster/status"))
                    .header("Cookie", cookie)
                    .GET().build(), HttpResponse.BodyHandlers.ofString());
            JettraAssert.assertEquals(200, statusAfterActiveDel.statusCode());
            JettraAssert.assertTrue(statusAfterActiveDel.body().contains("\"clusterConnected\":false")
                            && statusAfterActiveDel.body().contains("\"canManageUsers\":false")
                            && statusAfterActiveDel.body().contains("Sin conexión activa"),
                    "Estado /api/cluster/status debe reflejar desconexión y bloqueo dependiente: " + statusAfterActiveDel.body());

            // 7. Verificar que no se puede eliminar la última conexión restante (conn_standby)
            HttpResponse<String> delLastRes = http.send(HttpRequest.newBuilder()
                    .uri(URI.create("http://127.0.0.1:" + webPort + "/api/connections/delete"))
                    .header("Cookie", cookie)
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString("{\"id\":\"conn_standby\"}"))
                    .build(), HttpResponse.BodyHandlers.ofString());
            JettraAssert.assertEquals(400, delLastRes.statusCode());
            JettraAssert.assertTrue(delLastRes.body().contains("\"success\":false")
                            && delLastRes.body().contains("única conexión"),
                    "Debe impedir eliminar la última conexión y devolver error legible: " + delLastRes.body());
        } finally {
            if (webServer != null) try { App.stopApplication(webServer); } catch (Exception ignored) {}
            if (n1 != null) try { n1.stop(); } catch (Exception ignored) {}
            if (prevCfg != null) System.setProperty("cluster.config.path", prevCfg); else System.clearProperty("cluster.config.path");
            if (prevState != null) System.setProperty("jettra.cluster_state_config_dir", prevState); else System.clearProperty("jettra.cluster_state_config_dir");
            if (prevStorage != null) System.setProperty("jettra.storage.path", prevStorage); else System.clearProperty("jettra.storage.path");
            if (prevConn != null) System.setProperty("jettra.connection.config.file", prevConn); else System.clearProperty("jettra.connection.config.file");
            if (prevConnFile != null) System.setProperty("jettra.explorer.connections.file", prevConnFile); else System.clearProperty("jettra.explorer.connections.file");
            if (prevNodesFile != null) System.setProperty("jettra.explorer.cluster.nodes.file", prevNodesFile); else System.clearProperty("jettra.explorer.cluster.nodes.file");
            if (prevConnDir != null) System.setProperty("jettra.explorer.connections.dir", prevConnDir); else System.clearProperty("jettra.explorer.connections.dir");
            try { plugin.reloadRuntimeConfiguration(); } catch (Exception ignored) {}
            JettraExplorerTestCleanup.deleteRecursively(tmp);
        }
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g1, 2000));
        JettraAssert.assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", webPort, 2000));
    }
}
