package io.jettra.store.explorer;

import io.jettra.driver.JettraClient;
import io.jettra.driver.config.JettraClientConfig;
import io.jettra.driver.version.RecordVersion;
import io.jettra.store.core.JettraDatabase;
import io.jettra.store.explorer.model.EngineRecordInfo;
import io.jettra.store.explorer.model.EngineRecordVersion;
import io.jettra.test.annotation.DisplayName;
import io.jettra.test.annotation.NotRequiresRunningServer;
import io.jettra.test.annotation.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static io.jettra.test.core.JettraAssert.*;

/**
 * Prueba de regresión RF-05 (JettraTest / JettraTestRunner):
 * Verifica que al crear y editar un registro de cliente vía {@code JettraClient.upsertBucketRecord},
 * {@code JettraStore} incrementa atómicamente {@code _version} (v1 -> v2 -> v3) y
 * {@code JettraStoreExplorer} ({@link EngineRecordInfo}) refleja el nuevo número de versión y su historial completo.
 */
@NotRequiresRunningServer
public class VersionIncrementRf05ExplorerTest {

    @Test
    @DisplayName("RF-05: upsertBucketRecord incrementa _version en JettraStore y sincroniza versión + historial en Explorer")
    public void testVersionIncrementAndExplorerSync() throws Exception {
        Path tempDir = Files.createTempDirectory("jettra_rf05_ver_");
        String prevStorage = System.getProperty("jettra.storage.path");
        System.setProperty("jettra.storage.path", tempDir.toString());
        String dbName = "rf05_saseip_test_" + System.nanoTime();
        String bucket = "clientes";
        String clienteId = "CLI-RF05-01";

        JettraClient client = new JettraClient(JettraClientConfig.builder()
                .clusterMultinodeActive(false)
                .build());
        try {
            client.createDatabase(dbName);
            client.createBucket(dbName, "DOCUMENT", bucket);

            // 1. Creación inicial (v1)
            Map<String, Object> v1Doc = new LinkedHashMap<>();
            v1Doc.put("id", clienteId);
            v1Doc.put("nombreORazonSocial", "Constructora Azuero S.A.");
            v1Doc.put("correoElectronico", "v1@azuero.pa");
            client.upsertBucketRecord(dbName, "DOCUMENT", bucket, clienteId, v1Doc);

            Map<String, Object> storedV1 = client.findBucketRecordById(dbName, bucket, clienteId);
            assertNotNull(storedV1);
            assertEquals(1L, JettraDatabase.extractDocumentVersion(storedV1), "Versión inicial en JettraStore debe ser 1");

            EngineRecordInfo explorerRec = new EngineRecordInfo(
                    clienteId, "DOCUMENT", bucket,
                    "nombreORazonSocial=Constructora Azuero S.A.",
                    storedV1.toString(), String.valueOf(storedV1.get("_updatedAt")),
                    JettraDatabase.extractDocumentVersion(storedV1));
            assertEquals(1L, explorerRec.getVersion());

            // 2. Primera edición (sin enviar _version desde la app cliente) -> debe incrementar a v2
            Map<String, Object> v2Doc = new LinkedHashMap<>();
            v2Doc.put("id", clienteId);
            v2Doc.put("nombreORazonSocial", "Constructora Azuero Renovada S.A.");
            v2Doc.put("correoElectronico", "v2@azuero.pa");
            client.upsertBucketRecord(dbName, "DOCUMENT", bucket, clienteId, v2Doc);

            Map<String, Object> storedV2 = client.findBucketRecordById(dbName, bucket, clienteId);
            assertEquals("Constructora Azuero Renovada S.A.", storedV2.get("nombreORazonSocial"));
            assertEquals(2L, JettraDatabase.extractDocumentVersion(storedV2), "Primera edición debe incrementar _version a 2");

            // 3. Segunda edición -> debe incrementar a v3
            Map<String, Object> v3Doc = new LinkedHashMap<>();
            v3Doc.put("id", clienteId);
            v3Doc.put("nombreORazonSocial", "Constructora Azuero Global S.A.");
            v3Doc.put("correoElectronico", "v3@azuero.pa");
            client.upsertBucketRecord(dbName, "DOCUMENT", bucket, clienteId, v3Doc);

            Map<String, Object> storedV3 = client.findBucketRecordById(dbName, bucket, clienteId);
            assertEquals(3L, JettraDatabase.extractDocumentVersion(storedV3), "Segunda edición debe incrementar _version a 3");

            // 4. Verificar sincronización hacia EngineRecordInfo (JettraStoreExplorer)
            List<RecordVersion> history = client.getVersionHistory(dbName, bucket, clienteId);
            assertEquals(3, history.size(), "JettraVersionManager debe conservar v1, v2 y v3");

            List<EngineRecordVersion> mappedDesc = new ArrayList<>();
            for (int i = history.size() - 1; i >= 0; i--) {
                RecordVersion rv = history.get(i);
                mappedDesc.add(new EngineRecordVersion(
                        rv.versionNumber(), rv.timestamp(),
                        String.valueOf(rv.snapshot().get("nombreORazonSocial")),
                        rv.snapshot().toString(), rv.author(), rv.note()));
            }

            explorerRec.syncFromStore(
                    "nombreORazonSocial=Constructora Azuero Global S.A.",
                    storedV3.toString(),
                    String.valueOf(storedV3.get("_updatedAt")),
                    JettraDatabase.extractDocumentVersion(storedV3),
                    mappedDesc);

            assertEquals(3L, explorerRec.getVersion(), "JettraStoreExplorer debe mostrar versión 3");
            assertEquals(3, explorerRec.getVersionHistory().size(), "Explorer debe mostrar las 3 versiones en el historial");
            assertEquals(3L, explorerRec.getVersionHistory().get(0).getVersion());
            assertEquals(2L, explorerRec.getVersionHistory().get(1).getVersion());
            assertEquals(1L, explorerRec.getVersionHistory().get(2).getVersion());
        } finally {
            try { client.dropDatabase(dbName); } catch (Exception ignored) {}
            if (prevStorage != null) System.setProperty("jettra.storage.path", prevStorage);
            else System.clearProperty("jettra.storage.path");
        }
    }
}
