package io.jettra.store.engine.models;

import io.jettra.collections.map.UnifiedMap;
import io.jettra.store.core.StreamResponse;
import io.jettra.store.police.JettraPolice;
import io.jettra.store.police.JettraPoliceNotification;

import java.util.*;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Consumer;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

/**
 * Motor de documentos de ultra-alto rendimiento optimizado para memoria en Java 25.
 * Basado internamente en JettraCollections (UnifiedMap) para eliminar el 100% de los
 * nodos HashMap$Node/ConcurrentHashMap$Node, y en vistas perezosas (LazyDocumentList / Streams)
 * para evitar sobrecargar el heap con toArray() y listas intermedias.
 */
public final class DocumentEngine implements Iterable<Map<String, Object>> {
    private final String bucketName;
    private final io.jettra.store.core.JettraDatabase database;
    private final UnifiedMap<String, Map<String, Object>> documents = UnifiedMap.newMap(64);
    private final ReentrantReadWriteLock rwLock = new ReentrantReadWriteLock();
    private final ReentrantReadWriteLock.ReadLock rLock = rwLock.readLock();
    private final ReentrantReadWriteLock.WriteLock wLock = rwLock.writeLock();

    public DocumentEngine(String bucketName) {
        this(bucketName, null);
    }

    public DocumentEngine(String bucketName, io.jettra.store.core.JettraDatabase database) {
        this.bucketName = bucketName;
        this.database = database;
    }

    public void insert(String id, Map<String, Object> document) {
        String effectiveId = resolveEffectiveId(id, document);
        if (database != null) {
            database.assertWritable();
        }
        Map<String, Object> copy = null;
        wLock.lock();
        try {
            copy = UnifiedMap.newMap(Math.max(4, (document != null ? document.size() : 0) + 1));
            if (document != null) {
                copy.putAll(document);
            }
            copy.put("_id", effectiveId);
            documents.put(effectiveId, copy);
            if (database != null && database.getStorageMode().isDiskMemory()) {
                persistToDiskMemory(effectiveId, copy);
            } else if (database != null && database.getStorageMode().isOffHeap()) {
                persistToOffHeap(effectiveId, copy);
            }
        } finally {
            wLock.unlock();
        }
        if (database != null && copy != null) {
            database.onDocumentInsert(bucketName, effectiveId, copy);
        }
    }

    /**
     * Inserta un documento generando automáticamente un {@link io.jettra.store.core.JettraId} si no se provee ID,
     * validando estrictamente la unicidad de clave primaria dentro del bucket y retornando el identificador asignado.
     */
    public String save(Map<String, Object> document) {
        return insertStrict(null, document);
    }

    /**
     * Inserta un documento con ID personalizado o {@link io.jettra.store.core.JettraId} autogenerado,
     * rechazando duplicados con una excepción de integridad de clave primaria.
     */
    public String insertStrict(String id, Map<String, Object> document) {
        String effectiveId = resolveEffectiveId(id, document);
        if (database != null) {
            database.assertWritable();
        }
        Map<String, Object> copy;
        wLock.lock();
        try {
            if (documents.containsKey(effectiveId)
                    || (database != null && database.getStorageMode().isDiskMemory() && loadFromDiskMemory(effectiveId) != null)
                    || (database != null && database.getStorageMode().isOffHeap() && loadFromOffHeap(effectiveId) != null)) {
                throw new IllegalStateException("[PRIMARY KEY VIOLATION] Ya existe un registro con el identificador '"
                        + effectiveId + "' en el bucket '" + bucketName + "'.");
            }
            copy = UnifiedMap.newMap(Math.max(4, (document != null ? document.size() : 0) + 1));
            if (document != null) {
                copy.putAll(document);
            }
            copy.put("_id", effectiveId);
            documents.put(effectiveId, copy);
            if (database != null && database.getStorageMode().isDiskMemory()) {
                persistToDiskMemory(effectiveId, copy);
            } else if (database != null && database.getStorageMode().isOffHeap()) {
                persistToOffHeap(effectiveId, copy);
            }
        } finally {
            wLock.unlock();
        }
        if (database != null) {
            database.onDocumentInsert(bucketName, effectiveId, copy);
        }
        return effectiveId;
    }

    private String resolveEffectiveId(String id, Map<String, Object> document) {
        if (id != null && !id.isBlank()) {
            return id.trim();
        }
        if (document != null) {
            Object docId = document.get("_id");
            if (docId != null && !String.valueOf(docId).isBlank()) {
                return String.valueOf(docId).trim();
            }
        }
        String dbName = database != null ? database.getDatabaseName() : "default";
        return io.jettra.store.core.JettraId.generate(dbName, bucketName).toHexString();
    }

    /**
     * Aplica la inserción de un documento recibido mediante replicación Raft.
     */
    public void applyReplicatedInsert(String id, Map<String, Object> document) {
        wLock.lock();
        try {
            Map<String, Object> copy = UnifiedMap.newMap(Math.max(4, document.size() + 1));
            copy.putAll(document);
            copy.put("_id", id);
            documents.put(id, copy);
            if (database != null && database.getStorageMode().isDiskMemory()) {
                persistToDiskMemory(id, copy);
            } else if (database != null && database.getStorageMode().isOffHeap()) {
                persistToOffHeap(id, copy);
            }
        } finally {
            wLock.unlock();
        }
    }

    /**
     * Aplica la eliminación de un documento recibido mediante replicación Raft.
     */
    public boolean applyReplicatedDelete(String id) {
        wLock.lock();
        try {
            boolean removed = documents.remove(id) != null;
            if (database != null && database.getStorageMode().isDiskMemory()) {
                removeFromDiskMemory(id);
            } else if (database != null && database.getStorageMode().isOffHeap()) {
                removeFromOffHeap(id);
            }
            return removed;
        } finally {
            wLock.unlock();
        }
    }

    public Map<String, Object> findById(String id) {
        rLock.lock();
        try {
            Map<String, Object> doc = documents.get(id);
            if (doc == null && database != null && database.getStorageMode().isDiskMemory()) {
                doc = loadFromDiskMemory(id);
            }
            if (doc == null && database != null && database.getStorageMode().isOffHeap()) {
                doc = loadFromOffHeap(id);
            }
            return doc;
        } finally {
            rLock.unlock();
        }
    }

    private void persistToDiskMemory(String id, Map<String, Object> doc) {
        try {
            String jsonStr = new io.jettra.json.JettraJson().toJson(doc);
            database.putRecordDiskMemory((byte) 1, bucketName + ":" + id, jsonStr.getBytes(java.nio.charset.StandardCharsets.UTF_8));
        } catch (Exception ignored) {}
    }

    private void removeFromDiskMemory(String id) {
        try {
            database.deleteRecordDiskMemory((byte) 1, bucketName + ":" + id);
        } catch (Exception ignored) {}
    }

    private Map<String, Object> loadFromDiskMemory(String id) {
        try {
            byte[] bytes = database.getRecordDiskMemory((byte) 1, bucketName + ":" + id);
            if (bytes != null) {
                String jsonStr = new String(bytes, java.nio.charset.StandardCharsets.UTF_8);
                return new io.jettra.json.JettraJson().fromJson(jsonStr, Map.class);
            }
        } catch (Exception ignored) {}
        return null;
    }

    private void persistToOffHeap(String id, Map<String, Object> doc) {
        try {
            String jsonStr = new io.jettra.json.JettraJson().toJson(doc);
            database.putRecordOffHeap(bucketName + ":" + id, jsonStr.getBytes(java.nio.charset.StandardCharsets.UTF_8));
        } catch (Exception ignored) {}
    }

    private void removeFromOffHeap(String id) {
        try {
            database.deleteRecordOffHeap(bucketName + ":" + id);
        } catch (Exception ignored) {}
    }

    private Map<String, Object> loadFromOffHeap(String id) {
        try {
            byte[] bytes = database.getRecordOffHeap(bucketName + ":" + id);
            if (bytes != null) {
                String jsonStr = new String(bytes, java.nio.charset.StandardCharsets.UTF_8);
                return new io.jettra.json.JettraJson().fromJson(jsonStr, Map.class);
            }
        } catch (Exception ignored) {}
        return null;
    }

    /**
     * Retorna una vista de lista perezosa (Lazy Load) sin duplicar datos en el heap
     * y sin invocar toArray(). Soporta iteración O(1) de memoria, stream() y size().
     */
    public List<Map<String, Object>> findAll() {
        return new LazyDocumentList();
    }

    /**
     * Protocolo de streaming por chunks y lotes seguros (Anti-OOM) con metadatos de Sentinel.
     * Procesa consultas masivas particionándolas en bloques seguros (ej. 100 registros),
     * liberando referencias entre lote y lote para que el Garbage Collector recoja la memoria.
     */
    public StreamResponse<Map<String, Object>> streamAll() {
        return streamAll(0);
    }

    public StreamResponse<Map<String, Object>> streamAll(int requestedLimit) {
        long totalRecords = count();
        var policeDecision = JettraPolice.getInstance().evaluateHeapSafety(
            "DOCUMENT_STREAM_ALL", bucketName, totalRecords, requestedLimit, 512L);

        int batchSize = policeDecision.interventionRequired() 
            ? Math.max(10, policeDecision.recommendedPageSize()) 
            : (requestedLimit > 0 ? Math.min(requestedLimit, 100) : 100);

        final long maxToRead = (requestedLimit > 0) 
            ? Math.min(requestedLimit, totalRecords) 
            : (policeDecision.interventionRequired() ? policeDecision.enforcedLimit() : totalRecords);

        JettraPoliceNotification notification = policeDecision.interventionRequired() 
            ? JettraPolice.getInstance().getLastNotification() 
            : null;

        Iterator<List<Map<String, Object>>> chunkIterator = new Iterator<>() {
            private long readCount = 0;
            private Iterator<Map<String, Object>> innerIterator = null;

            @Override
            public boolean hasNext() {
                if (readCount >= maxToRead) {
                    return false;
                }
                if (innerIterator == null) {
                    innerIterator = DocumentEngine.this.iterator();
                }
                return innerIterator.hasNext();
            }

            @Override
            public List<Map<String, Object>> next() {
                if (!hasNext()) {
                    throw new NoSuchElementException();
                }
                List<Map<String, Object>> chunk = new ArrayList<>(batchSize);
                while (innerIterator.hasNext() && chunk.size() < batchSize && readCount < maxToRead) {
                    Map<String, Object> doc = innerIterator.next();
                    if (doc != null) {
                        chunk.add(doc);
                        readCount++;
                    }
                }
                return chunk;
            }
        };

        return new StreamResponse<>(notification, batchSize, maxToRead, chunkIterator, null);
    }

    /**
     * Stream eficiente sobre los documentos de la colección sin volcar listas a memoria.
     */
    public Stream<Map<String, Object>> stream() {
        return StreamSupport.stream(Spliterators.spliterator(iterator(), count(), Spliterator.ORDERED | Spliterator.NONNULL), false);
    }

    @Override
    public Iterator<Map<String, Object>> iterator() {
        rLock.lock();
        try {
            return documents.values().iterator();
        } finally {
            rLock.unlock();
        }
    }

    public Iterable<Map<String, Object>> asIterable() {
        return this;
    }

    @Override
    public void forEach(Consumer<? super Map<String, Object>> action) {
        Objects.requireNonNull(action);
        rLock.lock();
        try {
            for (Map<String, Object> doc : documents.values()) {
                action.accept(doc);
            }
        } finally {
            rLock.unlock();
        }
    }

    /**
     * Procesa documentos por lotes (batching) para control de memoria y liberación proactiva del GC.
     */
    public void forEachBatch(int batchSize, Consumer<List<Map<String, Object>>> batchConsumer) {
        Objects.requireNonNull(batchConsumer);
        int effectiveBatchSize = Math.max(100, batchSize);
        rLock.lock();
        try {
            List<Map<String, Object>> chunk = new ArrayList<>(effectiveBatchSize);
            for (Map<String, Object> doc : documents.values()) {
                chunk.add(doc);
                if (chunk.size() >= effectiveBatchSize) {
                    batchConsumer.accept(chunk);
                    chunk = new ArrayList<>(effectiveBatchSize);
                }
            }
            if (!chunk.isEmpty()) {
                batchConsumer.accept(chunk);
            }
        } finally {
            rLock.unlock();
        }
    }

    public void update(String id, Map<String, Object> updates) {
        if (database != null) {
            database.assertWritable();
        }
        Map<String, Object> updatedCopy = null;
        wLock.lock();
        try {
            Map<String, Object> existing = documents.get(id);
            if (existing == null && database != null && database.getStorageMode().isDiskMemory()) {
                Map<String, Object> diskDoc = loadFromDiskMemory(id);
                if (diskDoc != null) {
                    existing = UnifiedMap.newMap(Math.max(4, diskDoc.size() + 2));
                    existing.putAll(diskDoc);
                    documents.put(id, existing);
                }
            }
            if (existing == null && database != null && database.getStorageMode().isOffHeap()) {
                Map<String, Object> offDoc = loadFromOffHeap(id);
                if (offDoc != null) {
                    existing = UnifiedMap.newMap(Math.max(4, offDoc.size() + 2));
                    existing.putAll(offDoc);
                    documents.put(id, existing);
                }
            }
            if (existing != null) {
                long prevVersion = Math.max(1L, io.jettra.store.core.JettraDatabase.extractDocumentVersion(existing));
                long incomingVersion = io.jettra.store.core.JettraDatabase.extractDocumentVersion(updates);
                long nextVersion = Math.max(prevVersion + 1L, incomingVersion);
                existing.putAll(updates);
                existing.put("_id", id);
                existing.put("_version", nextVersion);
                if (!updates.containsKey("_updatedAt") || updates.get("_updatedAt") == null) {
                    existing.put("_updatedAt", java.time.Instant.now().toString());
                }
                if (database != null && database.getStorageMode().isDiskMemory()) {
                    persistToDiskMemory(id, existing);
                } else if (database != null && database.getStorageMode().isOffHeap()) {
                    persistToOffHeap(id, existing);
                }
                updatedCopy = existing;
            }
        } finally {
            wLock.unlock();
        }
        if (database != null && updatedCopy != null) {
            database.onDocumentInsert(bucketName, id, updatedCopy);
        }
    }

    public boolean delete(String id) {
        if (database != null) {
            database.assertWritable();
        }
        boolean removed = false;
        wLock.lock();
        try {
            removed = documents.remove(id) != null;
            if (database != null && database.getStorageMode().isDiskMemory()) {
                removeFromDiskMemory(id);
            } else if (database != null && database.getStorageMode().isOffHeap()) {
                removeFromOffHeap(id);
            }
        } finally {
            wLock.unlock();
        }
        if (removed && database != null) {
            database.onDocumentDelete(bucketName, id);
        }
        return removed;
    }

    public long count() {
        rLock.lock();
        try {
            return documents.size();
        } finally {
            rLock.unlock();
        }
    }

    public boolean isEmpty() {
        rLock.lock();
        try {
            return documents.isEmpty();
        } finally {
            rLock.unlock();
        }
    }

    public void clear() {
        if (database != null) {
            database.assertWritable();
        }
        applyReplicatedClear();
    }

    public void applyReplicatedClear() {
        wLock.lock();
        try {
            documents.clear();
        } finally {
            wLock.unlock();
        }
    }

    public String getBucketName() {
        return bucketName;
    }

    public void insertBatch(Map<String, Map<String, Object>> batch) {
        if (database != null) {
            database.assertWritable();
        }
        applyReplicatedBatch(batch);
    }

    public void applyReplicatedBatch(Map<String, Map<String, Object>> batch) {
        wLock.lock();
        try {
            for (Map.Entry<String, Map<String, Object>> entry : batch.entrySet()) {
                String id = entry.getKey();
                Map<String, Object> doc = entry.getValue();
                Map<String, Object> copy;
                if (doc instanceof UnifiedMap<String, Object> uMap) {
                    uMap.put("_id", id);
                    copy = uMap;
                } else {
                    int cap = doc.containsKey("_id") ? doc.size() : (doc.size() + 1);
                    copy = UnifiedMap.newMap(Math.max(4, cap));
                    copy.putAll(doc);
                    copy.put("_id", id);
                }
                documents.put(id, copy);
                if (database != null && database.getStorageMode().isDiskMemory()) {
                    persistToDiskMemory(id, copy);
                } else if (database != null && database.getStorageMode().isOffHeap()) {
                    persistToOffHeap(id, copy);
                }
            }
        } finally {
            wLock.unlock();
        }
    }

    /**
     * Implementación perezosa de List que no duplica colecciones en el Heap
     * y previene OutOfMemoryError por llamadas a toArray().
     */
    public final class LazyDocumentList extends AbstractList<Map<String, Object>> implements RandomAccess {
        @Override
        public int size() {
            return (int) DocumentEngine.this.count();
        }

        @Override
        public boolean isEmpty() {
            return DocumentEngine.this.isEmpty();
        }

        @Override
        public Iterator<Map<String, Object>> iterator() {
            return DocumentEngine.this.iterator();
        }

        @Override
        public Spliterator<Map<String, Object>> spliterator() {
            return DocumentEngine.this.stream().spliterator();
        }

        @Override
        public Stream<Map<String, Object>> stream() {
            return DocumentEngine.this.stream();
        }

        @Override
        public void forEach(Consumer<? super Map<String, Object>> action) {
            DocumentEngine.this.forEach(action);
        }

        @Override
        public void clear() {
            DocumentEngine.this.clear();
        }

        @Override
        public Map<String, Object> get(int index) {
            rLock.lock();
            try {
                if (index < 0 || index >= size()) {
                    throw new IndexOutOfBoundsException("Index: " + index + ", Size: " + size());
                }
                int curr = 0;
                for (Map<String, Object> doc : documents.values()) {
                    if (curr++ == index) {
                        return doc;
                    }
                }
                throw new IndexOutOfBoundsException("Index: " + index);
            } finally {
                rLock.unlock();
            }
        }
    }
}
