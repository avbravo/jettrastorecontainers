package io.jettra.store.cluster;

import io.jettra.store.JettraStoreBaseTest;
import io.jettra.store.JettraStoreServer;
import io.jettra.store.JettraTestCleanup;
import io.jettra.store.core.JettraStoreConfig;
import io.jettra.test.annotation.DisplayName;
import io.jettra.test.annotation.Test;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static io.jettra.test.core.JettraAssert.*;

/**
 * Suite de pruebas automatizadas RF-66 (JettraTest / JettraTestRunner):
 * Optimización de Replicación PRIMARY -> SECONDARY en JettraStore.
 */
public class JettraReplicationOptimizationTest extends JettraStoreBaseTest {

    private static int freePort() throws IOException {
        try (ServerSocket ss = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            return ss.getLocalPort();
        }
    }

    private static Properties baseNodeProps(String nodeId, String role, Path storageDir, int grpcPort, int restPort) {
        Properties props = new Properties();
        props.setProperty("cluster.node.id", nodeId);
        props.setProperty("cluster.node.role", role);
        props.setProperty("cluster.node.ip", "127.0.0.1");
        props.setProperty("cluster.node.grpc.port", String.valueOf(grpcPort));
        props.setProperty("cluster.node.rest.port", String.valueOf(restPort));
        props.setProperty("jettra.storage.path", storageDir.toString());
        props.setProperty("jettra.cluster_state_config_dir", storageDir.resolve("cluster-state").toString());
        props.setProperty("cluster.multinode.active", "on");
        props.setProperty("jettra.storage.mode", "OFF_HEAP");
        return props;
    }

    @Test
    @DisplayName("RF-66.1: Replicación continua por lotes en pipeline bajo carga concurrente hacia múltiples SECONDARY con compresión selectiva y métricas")
    public void testConcurrentBatchedPipelinedReplicationMultiSecondary() throws Exception {
        Path primDir = Files.createTempDirectory("jettra_rf66_prim_pipe");
        Path sec1Dir = Files.createTempDirectory("jettra_rf66_sec1_pipe");
        Path sec2Dir = Files.createTempDirectory("jettra_rf66_sec2_pipe");

        int primPort = freePort();
        int primRest = freePort();
        int sec1Port = freePort();
        int sec1Rest = freePort();
        int sec2Port = freePort();
        int sec2Rest = freePort();

        Properties clusterProps = new Properties();
        clusterProps.setProperty("cluster.node.1.id", "node-01");
        clusterProps.setProperty("cluster.node.1.role", "PRIMARY");
        clusterProps.setProperty("cluster.node.1.ip", "127.0.0.1");
        clusterProps.setProperty("cluster.node.1.grpc.port", String.valueOf(primPort));
        clusterProps.setProperty("cluster.node.1.rest.port", String.valueOf(primRest));
        clusterProps.setProperty("cluster.node.2.id", "node-02");
        clusterProps.setProperty("cluster.node.2.role", "SECONDARY");
        clusterProps.setProperty("cluster.node.2.ip", "127.0.0.1");
        clusterProps.setProperty("cluster.node.2.grpc.port", String.valueOf(sec1Port));
        clusterProps.setProperty("cluster.node.2.rest.port", String.valueOf(sec1Rest));
        clusterProps.setProperty("cluster.node.3.id", "node-03");
        clusterProps.setProperty("cluster.node.3.role", "SECONDARY");
        clusterProps.setProperty("cluster.node.3.ip", "127.0.0.1");
        clusterProps.setProperty("cluster.node.3.grpc.port", String.valueOf(sec2Port));
        clusterProps.setProperty("cluster.node.3.rest.port", String.valueOf(sec2Rest));

        Properties primProps = baseNodeProps("node-01", "PRIMARY", primDir, primPort, primRest);
        primProps.setProperty("jettra.replication.batch.max.size", "32");
        primProps.setProperty("jettra.replication.batch.flush.ms", "5");
        primProps.setProperty("jettra.replication.max.inflight.batches", "6");
        primProps.setProperty("jettra.replication.compression.enabled", "true");
        primProps.setProperty("jettra.replication.compression.threshold.bytes", "1024");

        Properties sec1Props = baseNodeProps("node-02", "SECONDARY", sec1Dir, sec1Port, sec1Rest);
        Properties sec2Props = baseNodeProps("node-03", "SECONDARY", sec2Dir, sec2Port, sec2Rest);

        JettraStoreConfig primCfg = new JettraStoreConfig(primProps, clusterProps);
        JettraStoreServer sec1Server = new JettraStoreServer(new JettraStoreConfig(sec1Props, clusterProps));
        JettraStoreServer sec2Server = new JettraStoreServer(new JettraStoreConfig(sec2Props, clusterProps));

        try (JettraClusterTransportServer ts1 = new JettraClusterTransportServer(sec1Port, sec1Server);
             JettraClusterTransportServer ts2 = new JettraClusterTransportServer(sec2Port, sec2Server)) {
            ts1.start();
            ts2.start();
            Thread.sleep(80);

            ClusterNode peer2 = new ClusterNode("node-02", "127.0.0.1", sec1Port, ClusterNode.Role.SECONDARY);
            ClusterNode peer3 = new ClusterNode("node-03", "127.0.0.1", sec2Port, ClusterNode.Role.SECONDARY);

            try (JettraClusterReplicationClient client = new JettraClusterReplicationClient("node-01", List.of(peer2, peer3), primCfg)) {
                assertTrue(client.broadcastCreateDatabase("rf66_orders_db"));

                // Enviar 160 escrituras concurrentes mediante Virtual Threads usando pipeline/batching
                String repetitivePayloadPad = "JETTRA_SLOTTED_PAGE_DATA_".repeat(30);
                int totalDocs = 160;
                List<CompletableFuture<Boolean>> futures = new ArrayList<>(totalDocs);
                try (ExecutorService producers = Executors.newVirtualThreadPerTaskExecutor()) {
                    List<CompletableFuture<CompletableFuture<Boolean>>> submitFutures = new ArrayList<>(totalDocs);
                    for (int i = 1; i <= totalDocs; i++) {
                        final int idx = i;
                        submitFutures.add(CompletableFuture.supplyAsync(() -> {
                            String json = "{\"_id\":\"ord_" + idx + "\",\"amount\":" + (idx * 10) + ",\"notes\":\"" + repetitivePayloadPad + "\"}";
                            return client.enqueuePutDocument("rf66_orders_db", "orders", "ord_" + idx, json.getBytes(StandardCharsets.UTF_8));
                        }, producers));
                    }
                    for (var sf : submitFutures) {
                        futures.add(sf.get(5, TimeUnit.SECONDS));
                    }
                }

                for (CompletableFuture<Boolean> f : futures) {
                    assertTrue(f.get(10, TimeUnit.SECONDS), "Cada escritura en pipeline debe alcanzar quórum");
                }

                // Verificar cero pérdida de datos en ambos SECONDARY
                var dbSec1 = sec1Server.getOrCreateDatabaseInternal("rf66_orders_db", false);
                var dbSec2 = sec2Server.getOrCreateDatabaseInternal("rf66_orders_db", false);
                assertEquals((long) totalDocs, dbSec1.getDocumentEngine("orders").count());
                assertEquals((long) totalDocs, dbSec2.getDocumentEngine("orders").count());
                assertEquals(161L, ts1.getLastAppliedSeq());
                assertEquals(161L, ts2.getLastAppliedSeq());

                // Verificar métricas de replicación, compresión selectiva y lag = 0
                Map<String, PeerReplicationMetrics> metrics = client.getPeerMetrics();
                PeerReplicationMetrics m2 = metrics.get("node-02");
                PeerReplicationMetrics m3 = metrics.get("node-03");
                assertNotNull(m2);
                assertNotNull(m3);
                assertEquals(0L, m2.computeLagOps(client.getCurrentLogIndex()));
                assertEquals(0L, m3.computeLagOps(client.getCurrentLogIndex()));
                assertTrue(m2.getTotalOpsReplicated() >= totalDocs);
                assertTrue(m2.getCompressedBatches() > 0, "Los lotes grandes repetitivos deben comprimirse selectivamente");
                assertTrue(m2.getCompressionRatio() < 0.8, "La compresión selectiva debe reducir el tráfico de red");
                assertTrue(m2.getOpsPerSecond() > 0.0);

                String metricsJson = client.buildReplicationMetricsJson();
                assertTrue(metricsJson.contains("\"peerId\":\"node-02\""));
                assertTrue(metricsJson.contains("\"peerId\":\"node-03\""));
                assertTrue(metricsJson.contains("\"compressedBatches\""));
            }
        } finally {
            sec1Server.stop();
            sec2Server.stop();
            JettraTestCleanup.deleteRecursively(primDir);
            JettraTestCleanup.deleteRecursively(sec1Dir);
            JettraTestCleanup.deleteRecursively(sec2Dir);
        }
    }

    @Test
    @DisplayName("RF-66.2: Caída abrupta, pausa y reconexión de SECONDARY con catch-up incremental y fallback a snapshot sin pérdida de datos")
    public void testSecondaryDropReconnectIncrementalCatchUpAndSnapshotFallback() throws Exception {
        Path primDir = Files.createTempDirectory("jettra_rf66_prim_catchup");
        Path secDir = Files.createTempDirectory("jettra_rf66_sec_catchup");

        int primPort = freePort();
        int primRest = freePort();
        int secPort = freePort();
        int secRest = freePort();

        Properties clusterProps = new Properties();
        clusterProps.setProperty("cluster.node.1.id", "node-01");
        clusterProps.setProperty("cluster.node.1.role", "PRIMARY");
        clusterProps.setProperty("cluster.node.1.ip", "127.0.0.1");
        clusterProps.setProperty("cluster.node.1.grpc.port", String.valueOf(primPort));
        clusterProps.setProperty("cluster.node.1.rest.port", String.valueOf(primRest));
        clusterProps.setProperty("cluster.node.2.id", "node-02");
        clusterProps.setProperty("cluster.node.2.role", "SECONDARY");
        clusterProps.setProperty("cluster.node.2.ip", "127.0.0.1");
        clusterProps.setProperty("cluster.node.2.grpc.port", String.valueOf(secPort));
        clusterProps.setProperty("cluster.node.2.rest.port", String.valueOf(secRest));

        Properties primProps = baseNodeProps("node-01", "PRIMARY", primDir, primPort, primRest);
        primProps.setProperty("jettra.replication.log.window.size", "64"); // Ventana acotada para probar también fallback a snapshot

        Properties secProps = baseNodeProps("node-02", "SECONDARY", secDir, secPort, secRest);

        JettraStoreServer primServer = new JettraStoreServer(new JettraStoreConfig(primProps, clusterProps));
        JettraStoreServer secServer1 = new JettraStoreServer(new JettraStoreConfig(secProps, clusterProps));
        JettraStoreServer secServer2 = null;

        try {
            primServer.start();
            secServer1.start();
            Thread.sleep(100);

            var primDb = primServer.getOrCreateDatabase("catchup_db");
            for (int i = 1; i <= 10; i++) {
                String id = "d_" + i;
                String json = "{\"_id\":\"" + id + "\",\"seq\":" + i + "}";
                primDb.getDocumentEngine("items").insert(id, Map.of("_id", id, "seq", i));
                primServer.replicatePutDocument("catchup_db", "items", id, json.getBytes(StandardCharsets.UTF_8));
            }
            primDb.flushPersistentStorage();

            // Verificar que SECONDARY recibió los 10 documentos iniciales y persistió su checkpoint
            var secDb1 = secServer1.getOrCreateDatabaseInternal("catchup_db", false);
            assertEquals(10L, secDb1.getDocumentEngine("items").count());
            long seqBeforeDrop = secServer1.getTransportServer().getLastAppliedSeq();
            assertTrue(seqBeforeDrop >= 10L);

            // Simular caída abrupta del SECONDARY
            secServer1.stop();
            Thread.sleep(100);

            // Mientras SECONDARY está caído, PRIMARY continúa recibiendo 25 escrituras (dentro de la ventana de 64)
            for (int i = 11; i <= 35; i++) {
                String id = "d_" + i;
                String json = "{\"_id\":\"" + id + "\",\"seq\":" + i + "}";
                primDb.getDocumentEngine("items").insert(id, Map.of("_id", id, "seq", i));
                primServer.replicatePutDocument("catchup_db", "items", id, json.getBytes(StandardCharsets.UTF_8));
            }
            primDb.flushPersistentStorage();

            // Reiniciar SECONDARY en el mismo directorio de almacenamiento (carga replication_checkpoint.properties)
            secServer2 = new JettraStoreServer(new JettraStoreConfig(secProps, clusterProps));
            secServer2.start();
            assertTrue(secServer2.catchUpFromPrimary(), "Catch-up incremental debe completarse con éxito");

            var secDb2 = secServer2.getOrCreateDatabaseInternal("catchup_db", false);
            assertEquals(35L, secDb2.getDocumentEngine("items").count(), "Todos los 35 documentos deben existir tras catch-up incremental");
            assertNotNull(secDb2.getDocumentEngine("items").findById("d_35"));

            // Ahora simular desfase mayor que la ventana de log (64): detener SECONDARY, escribir 80 docs y reconectar -> fallback a snapshot
            secServer2.stop();
            Thread.sleep(100);
            for (int i = 36; i <= 115; i++) {
                String id = "d_" + i;
                String json = "{\"_id\":\"" + id + "\",\"seq\":" + i + "}";
                primDb.getDocumentEngine("items").insert(id, Map.of("_id", id, "seq", i));
                primServer.replicatePutDocument("catchup_db", "items", id, json.getBytes(StandardCharsets.UTF_8));
            }
            primDb.flushPersistentStorage();

            // Solicitar catch-up explícito desde seq antiguo -> PRIMARY debe responder SNAPSHOT_REQUIRED
            try (JettraClusterReplicationClient probeClient = new JettraClusterReplicationClient("node-02", List.of())) {
                var cu = probeClient.requestCatchUp("127.0.0.1", primPort, seqBeforeDrop, 64);
                assertNotNull(cu);
                assertTrue(cu.snapshotRequired(), "Cuando el rezago supera la ventana de log, PRIMARY debe indicar SNAPSHOT_REQUIRED");
            }

            secServer2 = new JettraStoreServer(new JettraStoreConfig(secProps, clusterProps));
            secServer2.start();
            assertTrue(secServer2.catchUpFromPrimary(), "Catch-up con fallback automático a snapshot debe tener éxito");
            var secDbFinal = secServer2.getOrCreateDatabaseInternal("catchup_db", false);
            assertEquals(115L, secDbFinal.getDocumentEngine("items").count(), "Snapshot fallback debe restaurar los 115 documentos sin pérdida");
        } finally {
            if (secServer2 != null) try { secServer2.stop(); } catch (Exception ignored) {}
            try { secServer1.stop(); } catch (Exception ignored) {}
            try { primServer.stop(); } catch (Exception ignored) {}
            JettraTestCleanup.deleteRecursively(primDir);
            JettraTestCleanup.deleteRecursively(secDir);
        }
    }

    @Test
    @DisplayName("RF-66.3: Failover PRIMARY->SECONDARY con continuidad de secuencia y rechazo de escrituras de PRIMARY obsoleto (split-brain fencing)")
    public void testFailoverAndStalePrimaryFencing() throws Exception {
        Path sec2Dir = Files.createTempDirectory("jettra_rf66_fencing_n2");
        Path sec3Dir = Files.createTempDirectory("jettra_rf66_fencing_n3");

        int n1Port = freePort();
        int n1Rest = freePort();
        int n2Port = freePort();
        int n2Rest = freePort();
        int n3Port = freePort();
        int n3Rest = freePort();

        Properties clusterProps = new Properties();
        clusterProps.setProperty("cluster.node.1.id", "node-01");
        clusterProps.setProperty("cluster.node.1.role", "PRIMARY");
        clusterProps.setProperty("cluster.node.1.ip", "127.0.0.1");
        clusterProps.setProperty("cluster.node.1.grpc.port", String.valueOf(n1Port));
        clusterProps.setProperty("cluster.node.1.rest.port", String.valueOf(n1Rest));
        clusterProps.setProperty("cluster.node.2.id", "node-02");
        clusterProps.setProperty("cluster.node.2.role", "SECONDARY");
        clusterProps.setProperty("cluster.node.2.ip", "127.0.0.1");
        clusterProps.setProperty("cluster.node.2.grpc.port", String.valueOf(n2Port));
        clusterProps.setProperty("cluster.node.2.rest.port", String.valueOf(n2Rest));
        clusterProps.setProperty("cluster.node.3.id", "node-03");
        clusterProps.setProperty("cluster.node.3.role", "SECONDARY");
        clusterProps.setProperty("cluster.node.3.ip", "127.0.0.1");
        clusterProps.setProperty("cluster.node.3.grpc.port", String.valueOf(n3Port));
        clusterProps.setProperty("cluster.node.3.rest.port", String.valueOf(n3Rest));

        JettraStoreServer node2 = new JettraStoreServer(new JettraStoreConfig(baseNodeProps("node-02", "SECONDARY", sec2Dir, n2Port, n2Rest), clusterProps));
        JettraStoreServer node3 = new JettraStoreServer(new JettraStoreConfig(baseNodeProps("node-03", "SECONDARY", sec3Dir, n3Port, n3Rest), clusterProps));

        try (JettraClusterTransportServer ts2 = new JettraClusterTransportServer(n2Port, node2);
             JettraClusterTransportServer ts3 = new JettraClusterTransportServer(n3Port, node3)) {
            ts2.start();
            ts3.start();
            Thread.sleep(80);

            ClusterNode peer2 = new ClusterNode("node-02", "127.0.0.1", n2Port, ClusterNode.Role.SECONDARY);
            ClusterNode peer3 = new ClusterNode("node-03", "127.0.0.1", n3Port, ClusterNode.Role.SECONDARY);

            // 1. Viejo PRIMARY (node-01, Term 1) replica dato inicial
            try (JettraClusterReplicationClient oldPrimaryClient = new JettraClusterReplicationClient("node-01", List.of(peer2, peer3))) {
                assertTrue(oldPrimaryClient.broadcastCreateDatabase("fencing_db"));
                assertTrue(oldPrimaryClient.broadcastPutDocument("fencing_db", "accounts", "acc_1",
                    "{\"_id\":\"acc_1\",\"balance\":100}".getBytes(StandardCharsets.UTF_8)));

                // 2. Promover node-02 a nuevo PRIMARY en Term 2 y notificar a node-03
                node2.handleNodeStopping("node-01", "PRIMARY:Failover test");
                assertEquals(ClusterNode.Role.PRIMARY, node2.getConfig().getNodeRole());

                long newTerm = 2L;
                try (JettraClusterReplicationClient newPrimaryClient = new JettraClusterReplicationClient("node-02", List.of(peer3))) {
                    newPrimaryClient.advanceTermAndSequence(newTerm, ts2.getLastAppliedSeq());
                    assertTrue(newPrimaryClient.broadcastNewLeaderPromoted(newTerm));
                    assertEquals(newTerm, ts3.getCurrentTerm());

                    // Nuevo PRIMARY (Term 2) actualiza acc_1 a balance=500
                    assertTrue(newPrimaryClient.broadcastPutDocument("fencing_db", "accounts", "acc_1",
                        "{\"_id\":\"acc_1\",\"balance\":500}".getBytes(StandardCharsets.UTF_8)));
                }

                // 3. Viejo PRIMARY (Term 1) intenta sobrescribir acc_1 con balance=1 (split-brain) -> DEBE SER RECHAZADO
                JettraRaftFrame staleFrame = JettraRaftFrame.putDocument(
                    1L, ts3.getLastAppliedSeq() + 1, "node-01", "fencing_db", "accounts", "acc_1",
                    "{\"_id\":\"acc_1\",\"balance\":1}".getBytes(StandardCharsets.UTF_8));
                JettraRaftFrame staleResp = oldPrimaryClient.sendFrameToPeer(peer3, staleFrame);
                assertNotNull(staleResp);
                assertEquals(JettraRaftFrame.TYPE_NACK, staleResp.frameType(), "Escritura de PRIMARY obsoleto debe recibir NACK");
                assertTrue(staleResp.getPayloadAsString().startsWith("STALE_TERM:"), "Razón debe ser STALE_TERM");
                assertTrue(ts3.getStaleWritesRejected() >= 1L);

                // 4. Confirmar que el valor más reciente (balance=500) permaneció intacto
                var db3 = node3.getOrCreateDatabaseInternal("fencing_db", false);
                var acc = db3.getDocumentEngine("accounts").findById("acc_1");
                assertNotNull(acc);
                assertEquals(500, ((Number) acc.get("balance")).intValue(), "El dato del nuevo PRIMARY no debe ser sobrescrito");
            }
        } finally {
            node2.stop();
            node3.stop();
            JettraTestCleanup.deleteRecursively(sec2Dir);
            JettraTestCleanup.deleteRecursively(sec3Dir);
        }
    }

    @Test
    @DisplayName("RF-66.4: Detección de tramas corruptas (CRC32), HMAC-SHA256, secuencias fuera de orden/duplicadas y backpressure + circuit breaker")
    public void testCorruptFrameAuthOrderingAndBackpressureCircuitBreaker() throws Exception {
        Path secDir = Files.createTempDirectory("jettra_rf66_sec_guard");
        int secPort = freePort();
        int secRest = freePort();
        int deadPort = freePort(); // Puerto cerrado para disparar circuit breaker

        String sharedSecret = "jettra-cluster-hmac-secret-2026";
        Properties secProps = baseNodeProps("node-02", "SECONDARY", secDir, secPort, secRest);
        secProps.setProperty("jettra.replication.auth.secret", sharedSecret);

        JettraStoreConfig secCfg = new JettraStoreConfig(secProps, new Properties());
        JettraStoreServer secServer = new JettraStoreServer(secCfg);

        try (JettraClusterTransportServer ts = new JettraClusterTransportServer(secPort, secServer)) {
            ts.start();
            Thread.sleep(80);

            // A. Trama con CRC32 corrupto debe ser rechazada antes de tocar el almacén
            ByteArrayOutputStream baos = new ByteArrayOutputStream();
            JettraRaftFrame validFrame = JettraRaftFrame.putDocument(
                1L, 1L, "node-01", "sec_db", "col", "k1", "{\"_id\":\"k1\"}".getBytes(StandardCharsets.UTF_8));
            JettraClusterProtocol.writeFrameV2(baos, validFrame, false, 4096, sharedSecret.getBytes(StandardCharsets.UTF_8), true);
            byte[] wire = baos.toByteArray();
            wire[wire.length - 40] ^= 0x55; // Corromper un byte dentro del cuerpo manteniendo el CRC antiguo

            try (Socket s = new Socket("127.0.0.1", secPort);
                 BufferedOutputStream bos = new BufferedOutputStream(s.getOutputStream());
                 BufferedInputStream bis = new BufferedInputStream(s.getInputStream())) {
                s.setSoTimeout(2000);
                bos.write(wire);
                bos.flush();
                JettraRaftFrame resp = JettraClusterProtocol.readFrame(bis, sharedSecret.getBytes(StandardCharsets.UTF_8));
                assertNotNull(resp);
                assertEquals(JettraRaftFrame.TYPE_NACK, resp.frameType());
                assertTrue(resp.getPayloadAsString().startsWith("CORRUPT_FRAME:"));
            }
            assertTrue(ts.getCorruptFramesRejected() >= 1L);

            // B. Trama con secreto HMAC inválido debe ser rechazada con AUTH_FAILED
            Properties badAuthProps = baseNodeProps("node-01", "PRIMARY", secDir, freePort(), freePort());
            badAuthProps.setProperty("jettra.replication.auth.secret", "wrong-secret");
            ClusterNode peer2 = new ClusterNode("node-02", "127.0.0.1", secPort, ClusterNode.Role.SECONDARY);
            try (JettraClusterReplicationClient badClient = new JettraClusterReplicationClient("node-01", List.of(peer2), new JettraStoreConfig(badAuthProps))) {
                boolean authRejected = false;
                try {
                    JettraRaftFrame r = badClient.sendFrameToPeer(peer2, validFrame);
                    if (r != null && r.frameType() == JettraRaftFrame.TYPE_NACK && r.getPayloadAsString().startsWith("AUTH_FAILED:")) {
                        authRejected = true;
                    }
                } catch (JettraClusterProtocol.AuthenticationException expected) {
                    authRejected = true;
                }
                assertTrue(authRejected, "Trama con HMAC incorrecto debe rechazarse");
            }
            assertTrue(ts.getAuthFailuresRejected() >= 1L);

            // C. Con secreto válido: verificar orden estricto (OUT_OF_ORDER) y deduplicación idempotente (DUPLICATE_IGNORED)
            Properties primProps = baseNodeProps("node-01", "PRIMARY", secDir, freePort(), freePort());
            primProps.setProperty("jettra.replication.auth.secret", sharedSecret);
            primProps.setProperty("jettra.replication.queue.capacity", "16");
            primProps.setProperty("jettra.replication.batch.max.size", "4");
            primProps.setProperty("jettra.replication.max.inflight.batches", "1");
            primProps.setProperty("jettra.replication.batch.flush.ms", "5");
            primProps.setProperty("jettra.replication.circuit.failure.threshold", "2");
            primProps.setProperty("jettra.replication.circuit.open.ms", "1500");
            primProps.setProperty("jettra.replication.backoff.initial.ms", "10");
            JettraStoreConfig primCfg = new JettraStoreConfig(primProps);

            try (JettraClusterReplicationClient goodClient = new JettraClusterReplicationClient("node-01", List.of(peer2), primCfg)) {
                assertTrue(goodClient.broadcastCreateDatabase("sec_db")); // seq = 1

                // Enviar seq = 10 saltando 2..9 -> debe devolver NACK OUT_OF_ORDER
                JettraRaftFrame gapFrame = JettraRaftFrame.putDocument(
                    1L, 10L, "node-01", "sec_db", "col", "gap_k", "{\"_id\":\"gap_k\"}".getBytes(StandardCharsets.UTF_8));
                JettraRaftFrame gapResp = goodClient.sendFrameToPeer(peer2, gapFrame);
                assertNotNull(gapResp);
                assertEquals(JettraRaftFrame.TYPE_NACK, gapResp.frameType());
                assertTrue(gapResp.getPayloadAsString().startsWith("OUT_OF_ORDER:"));
                assertTrue(ts.getOutOfOrderFramesRejected() >= 1L);

                // Re-enviar seq = 1 duplicado -> debe ser ignorado idempotentemente con ACK DUPLICATE_IGNORED
                JettraRaftFrame dupFrame = JettraRaftFrame.putDocument(
                    1L, 1L, "node-01", "sec_db", "col", "dup_k", "{\"_id\":\"dup_k\"}".getBytes(StandardCharsets.UTF_8));
                JettraRaftFrame dupResp = goodClient.sendFrameToPeer(peer2, dupFrame);
                assertNotNull(dupResp);
                assertEquals(JettraRaftFrame.TYPE_ACK, dupResp.frameType());
                assertEquals("DUPLICATE_IGNORED", dupResp.getPayloadAsString());
                assertTrue(ts.getDuplicateFramesIgnored() >= 1L);

                // D. Backpressure ante SECONDARY lento (sin agotar memoria ni bloquear indefinidamente)
                ts.setArtificialDelayMs(45L);
                List<CompletableFuture<Boolean>> bpFutures = new ArrayList<>();
                for (int i = 0; i < 40; i++) {
                    bpFutures.add(goodClient.enqueuePutDocument("sec_db", "col", "bp_" + i,
                        ("{\"_id\":\"bp_" + i + "\"}").getBytes(StandardCharsets.UTF_8)));
                }
                for (var f : bpFutures) {
                    f.get(5, TimeUnit.SECONDS);
                }
                ts.setArtificialDelayMs(0L);
                PeerReplicationMetrics m2 = goodClient.getPeerMetrics().get("node-02");
                assertNotNull(m2);
                assertTrue(m2.getBackpressureWaits() > 0L, "Debe registrarse backpressure cuando el SECONDARY satura la cola acotada");
            }

            // E. Circuit breaker aislando un SECONDARY caído
            ClusterNode deadPeer = new ClusterNode("node-03", "127.0.0.1", deadPort, ClusterNode.Role.SECONDARY);
            try (JettraClusterReplicationClient cbClient = new JettraClusterReplicationClient("node-01", List.of(deadPeer), primCfg)) {
                for (int i = 0; i < 5; i++) {
                    cbClient.enqueuePutDocument("sec_db", "col", "dead_" + i, "{\"_id\":\"x\"}".getBytes(StandardCharsets.UTF_8))
                        .get(3, TimeUnit.SECONDS);
                }
                PeerReplicationWorker deadWorker = cbClient.getPeerWorker("node-03");
                assertNotNull(deadWorker);
                assertTrue(deadWorker.isCircuitOpen(), "El circuit breaker debe abrirse tras alcanzar el umbral de fallos consecutivos");
                assertEquals("OPEN", cbClient.getPeerMetrics().get("node-03").getCircuitState());
            }
        } finally {
            secServer.stop();
            JettraTestCleanup.deleteRecursively(secDir);
        }
    }

    @Test
    @DisplayName("RF-66.5: Políticas de durabilidad LOCAL_PERSIST vs MEMORY_ACK y persistencia atómica de checkpoint")
    public void testDurabilityModesAndCheckpointPersistence() throws Exception {
        Path localPersistDir = Files.createTempDirectory("jettra_rf66_local_persist");
        Path memoryAckDir = Files.createTempDirectory("jettra_rf66_memory_ack");
        int lpPort = freePort();
        int lpRest = freePort();
        int maPort = freePort();
        int maRest = freePort();

        Properties lpProps = baseNodeProps("node-02", "SECONDARY", localPersistDir, lpPort, lpRest);
        lpProps.setProperty("jettra.replication.durability.mode", "LOCAL_PERSIST");

        Properties maProps = baseNodeProps("node-03", "SECONDARY", memoryAckDir, maPort, maRest);
        maProps.setProperty("jettra.replication.durability.mode", "MEMORY_ACK");
        maProps.setProperty("jettra.replication.checkpoint.interval", "5");

        JettraStoreServer lpServer = new JettraStoreServer(new JettraStoreConfig(lpProps));
        JettraStoreServer maServer = new JettraStoreServer(new JettraStoreConfig(maProps));

        try (JettraClusterTransportServer lpTs = new JettraClusterTransportServer(lpPort, lpServer);
             JettraClusterTransportServer maTs = new JettraClusterTransportServer(maPort, maServer)) {
            lpTs.start();
            maTs.start();
            Thread.sleep(80);

            ClusterNode lpPeer = new ClusterNode("node-02", "127.0.0.1", lpPort, ClusterNode.Role.SECONDARY);
            ClusterNode maPeer = new ClusterNode("node-03", "127.0.0.1", maPort, ClusterNode.Role.SECONDARY);

            try (JettraClusterReplicationClient client = new JettraClusterReplicationClient("node-01", List.of(lpPeer, maPeer))) {
                List<JettraRaftFrame> batch = new ArrayList<>();
                batch.add(JettraRaftFrame.createDatabase(1L, 0L, "node-01", "dur_db"));
                for (int i = 1; i <= 6; i++) {
                    batch.add(JettraRaftFrame.putDocument(1L, 0L, "node-01", "dur_db", "ledger", "tx_" + i,
                        ("{\"_id\":\"tx_" + i + "\",\"v\":" + i + "}").getBytes(StandardCharsets.UTF_8)));
                }
                assertTrue(client.broadcastBatch(batch));

                // LOCAL_PERSIST debe tener el archivo de checkpoint persistido inmediatamente al retornar el ACK
                Path lpCheckpoint = localPersistDir.resolve("replication_checkpoint.properties");
                assertTrue(Files.exists(lpCheckpoint), "LOCAL_PERSIST debe persistir checkpoint antes del ACK");
                assertEquals(7L, lpTs.getLastAppliedSeq());
                assertEquals(7L, maTs.getLastAppliedSeq());

                assertEquals(6L, lpServer.getOrCreateDatabaseInternal("dur_db", false).getDocumentEngine("ledger").count());
                assertEquals(6L, maServer.getOrCreateDatabaseInternal("dur_db", false).getDocumentEngine("ledger").count());
            }
        } finally {
            lpServer.stop();
            maServer.stop();
            JettraTestCleanup.deleteRecursively(localPersistDir);
            JettraTestCleanup.deleteRecursively(memoryAckDir);
        }
    }
}
