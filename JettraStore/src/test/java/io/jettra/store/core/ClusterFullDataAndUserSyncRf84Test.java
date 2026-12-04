package io.jettra.store.core;

import io.jettra.store.JettraStoreServer;
import io.jettra.store.JettraTestCleanup;
import io.jettra.store.cluster.ClusterNode;
import io.jettra.store.security.JettraSecurityManager;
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

import static io.jettra.test.core.JettraAssert.*;

/**
 * Pruebas integrales RF-84 para JettraStore:
 * Sincronización completa de bases de datos, buckets, registros, índices y usuarios asignados
 * ante operación continua, detención/reinicio de SECONDARY (catch-up) y failover de PRIMARY.
 */
public class ClusterFullDataAndUserSyncRf84Test {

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

    private static Properties nodeProps(
            String nodeId, String role, int grpcPort, int restPort, Path storageDir, Path stateDir) {
        Properties p = new Properties();
        p.setProperty("cluster.node.id", nodeId);
        p.setProperty("cluster.node.role", role);
        p.setProperty("jettra.node.ip", "127.0.0.1");
        p.setProperty("jettra.network.grpc.port", String.valueOf(grpcPort));
        p.setProperty("jettra.network.rest.port", String.valueOf(restPort));
        p.setProperty("jettra.storage.path", storageDir.toAbsolutePath().toString());
        p.setProperty("jettra.cluster_state_config_dir", stateDir.toAbsolutePath().toString());
        p.setProperty("jettra.storage.mode", "OFF_HEAP");
        p.setProperty("cluster.multinode.active", "on");
        p.setProperty("jettrapolice.active", "false");
        return p;
    }

    @Test
    @DisplayName("RF-84.1: Sincronización continua y catch-up tras stop/restart de SECONDARY (BD, buckets, registros, índices y usuarios)")
    public void testFullSyncAndRestartCatchUpOfDatabasesBucketsRecordsIndexesAndUsers() throws Exception {
        Path tempRoot = Files.createTempDirectory("jettra_rf84_sync_restart_");
        int g1 = findFreePort(), r1 = findFreePort();
        int g2 = findFreePort(), r2 = findFreePort();

        JettraStoreServer n1 = null, n2 = null, n2Restarted = null;
        try {
            var topo = List.of(
                    new JettraConfigValidator.ClusterNodeInfo("node-01", "PRIMARY", "127.0.0.1", g1, r1, tempRoot.resolve("n1-data").toString()),
                    new JettraConfigValidator.ClusterNodeInfo("node-02", "SECONDARY", "127.0.0.1", g2, r2, tempRoot.resolve("n2-data").toString())
            );
            byte[] stateBytes = JettraConfigValidator.buildCanonicalClusterStateBytes(
                    topo, Map.of("node-01", "RUNNING", "node-02", "RUNNING"), null, 1L, "rf84-init");

            Path d1 = tempRoot.resolve("d1-state"), d2 = tempRoot.resolve("d2-state");
            Files.createDirectories(d1); Files.createDirectories(d2);
            JettraConfigValidator.writeClusterConfigAtomically(d1.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME), stateBytes);
            JettraConfigValidator.writeClusterConfigAtomically(d2.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME), stateBytes);

            n1 = new JettraStoreServer(new JettraStoreConfig(
                    nodeProps("node-01", "PRIMARY", g1, r1, tempRoot.resolve("n1-data"), d1),
                    JettraConfigValidator.loadProperties(d1.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME))));
            n1.start();

            n2 = new JettraStoreServer(new JettraStoreConfig(
                    nodeProps("node-02", "SECONDARY", g2, r2, tempRoot.resolve("n2-data"), d2),
                    JettraConfigValidator.loadProperties(d2.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME))));
            n2.start();

            // 1. En PRIMARY: crear BD, buckets, registros, índice y usuario con permisos
            JettraDatabase db1 = n1.getOrCreateDatabase("rf84_shop_db", StorageMode.OFF_HEAP);
            var ordersEng = db1.getDocumentEngine("orders");
            ordersEng.insert("ord-1", Map.of("_id", "ord-1", "sku", "SKU-100", "total", 250));
            db1.getIndexManager().createIndex("orders", "idx_orders_sku", "sku", "BTREE", false, ordersEng);
            n1.replicateCreateIndex("rf84_shop_db", "orders", "idx_orders_sku", "sku", "BTREE", false);

            String adminTok = n1.getSecurityManager().authenticate("admin", JettraSecurityManager.DEFAULT_ADMIN_PASS);
            n1.getSecurityManager().createUser(adminTok, "alice", "alice123", JettraSecurityManager.ROLE_DB_ADMIN);
            n1.getSecurityManager().grantDatabaseRole(adminTok, "alice", "rf84_shop_db", JettraSecurityManager.DB_ROLE_OWNER);
            assertTrue(n1.replicateSyncUsers(), "Replicación de usuarios hacia SECONDARY debe completarse");

            // Verificar llegada en node-02
            long dl1 = System.currentTimeMillis() + 4000;
            boolean syncedPhase1 = false;
            while (System.currentTimeMillis() < dl1) {
                JettraDatabase db2 = n2.getOrCreateDatabaseInternal("rf84_shop_db", false);
                boolean hasDoc = db2.getDocumentEngine("orders").findById("ord-1") != null;
                boolean hasIdx = db2.getIndexManager().getIndex("idx_orders_sku") != null;
                var aliceOnN2 = n2.getSecurityManager().getUser("alice");
                boolean hasUser = aliceOnN2 != null
                        && JettraSecurityManager.DB_ROLE_OWNER.equals(aliceOnN2.databaseRoles().get("rf84_shop_db"));
                if (hasDoc && hasIdx && hasUser) {
                    syncedPhase1 = true;
                    break;
                }
                Thread.sleep(100);
            }
            assertTrue(syncedPhase1, "node-02 debe recibir BD, bucket, registro, índice y usuario asignado en operación continua");

            // 2. Detener node-02 y mutar estado completo en PRIMARY mientras SECONDARY está apagado
            n2.stop();
            n2 = null;
            assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g2, 2000));

            var payEng = db1.getDocumentEngine("payments");
            payEng.insert("pay-99", Map.of("_id", "pay-99", "ref", "REF-99", "amount", 990));
            db1.getIndexManager().createIndex("payments", "idx_pay_ref", "ref", "HASH", false, payEng);
            n1.replicateCreateIndex("rf84_shop_db", "payments", "idx_pay_ref", "ref", "HASH", false);

            n1.getSecurityManager().createUser(adminTok, "bob", "bob123", JettraSecurityManager.ROLE_READ_ONLY);
            n1.getSecurityManager().grantDatabaseRole(adminTok, "bob", "rf84_shop_db", JettraSecurityManager.DB_ROLE_READ_ONLY);
            n1.replicateSyncUsers();

            // 3. Reiniciar node-02 y verificar catch-up íntegro de BD, buckets, registros, índices y usuarios
            n2Restarted = new JettraStoreServer(new JettraStoreConfig(
                    nodeProps("node-02", "SECONDARY", g2, r2, tempRoot.resolve("n2-data"), d2),
                    JettraConfigValidator.loadProperties(d2.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME))));
            n2Restarted.start();

            long dl2 = System.currentTimeMillis() + 5000;
            boolean caughtUp = false;
            while (System.currentTimeMillis() < dl2) {
                JettraDatabase db2 = n2Restarted.getOrCreateDatabaseInternal("rf84_shop_db", false);
                boolean hasPay = db2.getDocumentEngine("payments").findById("pay-99") != null;
                boolean hasPayIdx = db2.getIndexManager().getIndex("idx_pay_ref") != null;
                var bobOnN2 = n2Restarted.getSecurityManager().getUser("bob");
                boolean hasBob = bobOnN2 != null
                        && JettraSecurityManager.DB_ROLE_READ_ONLY.equals(bobOnN2.databaseRoles().get("rf84_shop_db"));
                if (hasPay && hasPayIdx && hasBob) {
                    caughtUp = true;
                    break;
                }
                Thread.sleep(100);
            }
            assertTrue(caughtUp, "Al reiniciar node-02 debe recuperar bucket 'payments', registro 'pay-99', índice 'idx_pay_ref' y usuario 'bob'");

            String metricsN2 = n2Restarted.buildNodeMetricsJson();
            assertTrue(metricsN2.contains("\"totalIndexes\":2") && metricsN2.contains("\"userCount\":3"),
                    "Métricas de node-02 deben reportar totalIndexes=2 y userCount=3 tras catch-up: " + metricsN2);
        } finally {
            if (n2Restarted != null) try { n2Restarted.stop(); } catch (Exception ignored) {}
            if (n2 != null) try { n2.stop(); } catch (Exception ignored) {}
            if (n1 != null) try { n1.stop(); } catch (Exception ignored) {}
            JettraTestCleanup.deleteRecursively(tempRoot);
        }
        assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g1, 2000));
        assertTrue(JettraStoreServer.awaitTcpPortAvailable("127.0.0.1", g2, 2000));
    }

    @Test
    @DisplayName("RF-84.2: Tras failover del PRIMARY, el nuevo PRIMARY conserva todos los objetos/usuarios y el SECONDARY continúa sincronizando")
    public void testFailoverPreservesDataIndexesUsersAndContinuesSync() throws Exception {
        Path tempRoot = Files.createTempDirectory("jettra_rf84_failover_sync_");
        int g1 = findFreePort(), r1 = findFreePort();
        int g2 = findFreePort(), r2 = findFreePort();
        int g3 = findFreePort(), r3 = findFreePort();

        JettraStoreServer n1 = null, n2 = null, n3 = null;
        try {
            var topo = List.of(
                    new JettraConfigValidator.ClusterNodeInfo("node-01", "PRIMARY", "127.0.0.1", g1, r1, tempRoot.resolve("n1-data").toString()),
                    new JettraConfigValidator.ClusterNodeInfo("node-02", "SECONDARY", "127.0.0.1", g2, r2, tempRoot.resolve("n2-data").toString()),
                    new JettraConfigValidator.ClusterNodeInfo("node-03", "SECONDARY", "127.0.0.1", g3, r3, tempRoot.resolve("n3-data").toString())
            );
            byte[] stateBytes = JettraConfigValidator.buildCanonicalClusterStateBytes(
                    topo, Map.of("node-01", "RUNNING", "node-02", "RUNNING", "node-03", "RUNNING"), null, 1L, "rf84-failover");

            Path d1 = tempRoot.resolve("d1"), d2 = tempRoot.resolve("d2"), d3 = tempRoot.resolve("d3");
            Files.createDirectories(d1); Files.createDirectories(d2); Files.createDirectories(d3);
            JettraConfigValidator.writeClusterConfigAtomically(d1.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME), stateBytes);
            JettraConfigValidator.writeClusterConfigAtomically(d2.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME), stateBytes);
            JettraConfigValidator.writeClusterConfigAtomically(d3.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME), stateBytes);

            n1 = new JettraStoreServer(new JettraStoreConfig(nodeProps("node-01", "PRIMARY", g1, r1, tempRoot.resolve("n1-data"), d1),
                    JettraConfigValidator.loadProperties(d1.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME))));
            n1.start();
            n2 = new JettraStoreServer(new JettraStoreConfig(nodeProps("node-02", "SECONDARY", g2, r2, tempRoot.resolve("n2-data"), d2),
                    JettraConfigValidator.loadProperties(d2.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME))));
            n2.start();
            n3 = new JettraStoreServer(new JettraStoreConfig(nodeProps("node-03", "SECONDARY", g3, r3, tempRoot.resolve("n3-data"), d3),
                    JettraConfigValidator.loadProperties(d3.resolve(JettraConfigValidator.CLUSTER_STATE_FILENAME))));
            n3.start();

            JettraDatabase db1 = n1.getOrCreateDatabase("rf84_failover_db", StorageMode.OFF_HEAP);
            var items = db1.getDocumentEngine("items");
            items.insert("it-1", Map.of("_id", "it-1", "code", "A1"));
            db1.getIndexManager().createIndex("items", "idx_item_code", "code", "HASH", false, items);
            n1.replicateCreateIndex("rf84_failover_db", "items", "idx_item_code", "code", "HASH", false);

            String tok = n1.getSecurityManager().authenticate("admin", JettraSecurityManager.DEFAULT_ADMIN_PASS);
            n1.getSecurityManager().createUser(tok, "carlos", "car123", JettraSecurityManager.ROLE_DEVELOPER);
            n1.getSecurityManager().grantDatabaseRole(tok, "carlos", "rf84_failover_db", JettraSecurityManager.DB_ROLE_READ_WRITE);
            n1.replicateSyncUsers();

            long dlInit = System.currentTimeMillis() + 4000;
            while (System.currentTimeMillis() < dlInit) {
                boolean ok2 = n2.getOrCreateDatabaseInternal("rf84_failover_db", false).getDocumentEngine("items").findById("it-1") != null
                        && n2.getSecurityManager().getUser("carlos") != null;
                boolean ok3 = n3.getOrCreateDatabaseInternal("rf84_failover_db", false).getDocumentEngine("items").findById("it-1") != null
                        && n3.getSecurityManager().getUser("carlos") != null;
                if (ok2 && ok3) break;
                Thread.sleep(100);
            }

            // Cae node-01 -> failover hacia un único nuevo PRIMARY
            n1.stop();
            n1 = null;

            JettraStoreServer newPrimary = null;
            JettraStoreServer survivorSec = null;
            long dlFail = System.currentTimeMillis() + 6000;
            while (System.currentTimeMillis() < dlFail) {
                if (n2.getConfig().getNodeRole() == ClusterNode.Role.PRIMARY && n3.getConfig().getNodeRole() == ClusterNode.Role.SECONDARY) {
                    newPrimary = n2; survivorSec = n3; break;
                }
                if (n3.getConfig().getNodeRole() == ClusterNode.Role.PRIMARY && n2.getConfig().getNodeRole() == ClusterNode.Role.SECONDARY) {
                    newPrimary = n3; survivorSec = n2; break;
                }
                Thread.sleep(150);
            }
            assertNotNull(newPrimary, "Debe promoverse un único nuevo PRIMARY tras la caída de node-01");
            assertNotNull(survivorSec);

            // Insertar nuevo dato y usuario en el nuevo PRIMARY y comprobar replicación al SECONDARY restante
            JettraDatabase dbNewP = newPrimary.getOrCreateDatabase("rf84_failover_db", StorageMode.OFF_HEAP);
            assertNotNull(dbNewP.getDocumentEngine("items").findById("it-1"));
            assertNotNull(dbNewP.getIndexManager().getIndex("idx_item_code"));
            assertNotNull(newPrimary.getSecurityManager().getUser("carlos"));

            dbNewP.getDocumentEngine("items").insert("it-2", Map.of("_id", "it-2", "code", "B2"));
            String tok2 = newPrimary.getSecurityManager().authenticate("admin", JettraSecurityManager.DEFAULT_ADMIN_PASS);
            newPrimary.getSecurityManager().createUser(tok2, "diana", "dia123", JettraSecurityManager.ROLE_DB_ADMIN);
            newPrimary.replicateSyncUsers();

            long dlRep = System.currentTimeMillis() + 4000;
            boolean secSyncedAfterFailover = false;
            while (System.currentTimeMillis() < dlRep) {
                boolean hasIt2 = survivorSec.getOrCreateDatabaseInternal("rf84_failover_db", false)
                        .getDocumentEngine("items").findById("it-2") != null;
                boolean hasDiana = survivorSec.getSecurityManager().getUser("diana") != null;
                if (hasIt2 && hasDiana) {
                    secSyncedAfterFailover = true;
                    break;
                }
                Thread.sleep(100);
            }
            assertTrue(secSyncedAfterFailover, "El SECONDARY sobreviviente debe seguir recibiendo registros y usuarios desde el nuevo PRIMARY");
        } finally {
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
