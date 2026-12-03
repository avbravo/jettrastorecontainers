package io.jettra.store.cluster;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Log de replicación acotado con secuencia estrictamente monotónica en el nodo PRIMARY.
 * Permite:
 * <ul>
 *   <li>Asignación atómica y estrictamente creciente de {@code logIndex} por mutación.</li>
 *   <li>Resincronización incremental (catch-up) para nodos SECONDARY desconectados o rezagados
 *       dentro de la ventana configurada.</li>
 *   <li>Detección automática de cuándo el rezago supera la ventana disponible ({@code snapshotRequired = true})
 *       para disparar transferencia consistente de snapshot.</li>
 *   <li>Continuidad de secuencia y término tras failover/promoción de un SECONDARY a PRIMARY.</li>
 * </ul>
 */
public final class ReplicationLog {

    public record CatchUpSlice(
        long currentTerm,
        long latestSeq,
        long oldestAvailableSeq,
        boolean snapshotRequired,
        List<JettraRaftFrame> entries
    ) {}

    private final int maxWindowSize;
    private final ArrayDeque<JettraRaftFrame> ring;
    private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();
    private long currentTerm = 1L;
    private long lastAssignedSeq = 0L;

    public ReplicationLog(int maxWindowSize) {
        this.maxWindowSize = Math.max(64, maxWindowSize);
        this.ring = new ArrayDeque<>(Math.min(this.maxWindowSize, 4096));
    }

    /**
     * Asigna el siguiente número de secuencia monotónico y registra la trama en la ventana de catch-up.
     */
    public JettraRaftFrame append(JettraRaftFrame template) {
        lock.writeLock().lock();
        try {
            long seq = ++lastAssignedSeq;
            JettraRaftFrame sequenced = new JettraRaftFrame(
                template.frameType(),
                currentTerm,
                seq,
                template.senderNodeId(),
                template.databaseName(),
                template.bucketName(),
                template.key(),
                template.payload(),
                template.timestamp() > 0 ? template.timestamp() : System.currentTimeMillis()
            );
            ring.addLast(sequenced);
            while (ring.size() > maxWindowSize) {
                ring.removeFirst();
            }
            return sequenced;
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Registra una trama que ya posee su número de secuencia asignado (por ejemplo, desde el cliente de replicación).
     */
    public void recordSequenced(JettraRaftFrame frame) {
        if (frame == null || frame.logIndex() <= 0) return;
        lock.writeLock().lock();
        try {
            if (frame.term() > currentTerm) {
                currentTerm = frame.term();
            }
            if (frame.logIndex() > lastAssignedSeq) {
                lastAssignedSeq = frame.logIndex();
            }
            ring.addLast(frame);
            while (ring.size() > maxWindowSize) {
                ring.removeFirst();
            }
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Obtiene las entradas posteriores a {@code fromSeq} (exclusivo) para resincronización incremental.
     * Si {@code fromSeq} quedó por debajo de la ventana retenida, marca {@code snapshotRequired = true}.
     */
    public CatchUpSlice getEntriesAfter(long fromSeq, int maxEntries) {
        int limit = Math.max(1, maxEntries);
        lock.readLock().lock();
        try {
            if (ring.isEmpty()) {
                boolean needSnapshot = fromSeq < lastAssignedSeq;
                return new CatchUpSlice(currentTerm, lastAssignedSeq, lastAssignedSeq, needSnapshot, List.of());
            }
            long oldest = ring.peekFirst().logIndex();
            if (fromSeq < oldest - 1) {
                return new CatchUpSlice(currentTerm, lastAssignedSeq, oldest, true, List.of());
            }
            if (fromSeq >= lastAssignedSeq) {
                return new CatchUpSlice(currentTerm, lastAssignedSeq, oldest, false, List.of());
            }
            List<JettraRaftFrame> out = new ArrayList<>();
            for (JettraRaftFrame entry : ring) {
                if (entry.logIndex() > fromSeq) {
                    out.add(entry);
                    if (out.size() >= limit) {
                        break;
                    }
                }
            }
            return new CatchUpSlice(currentTerm, lastAssignedSeq, oldest, false, out);
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * Actualiza término y secuencia mínima tras un failover para garantizar continuidad monotónica sin colisiones.
     */
    public void advanceTermAndSequence(long newTerm, long minAppliedSeq) {
        lock.writeLock().lock();
        try {
            if (newTerm > currentTerm) {
                currentTerm = newTerm;
            }
            if (minAppliedSeq > lastAssignedSeq) {
                lastAssignedSeq = minAppliedSeq;
            }
        } finally {
            lock.writeLock().unlock();
        }
    }

    public long getCurrentTerm() {
        lock.readLock().lock();
        try {
            return currentTerm;
        } finally {
            lock.readLock().unlock();
        }
    }

    public long getLastAssignedSeq() {
        lock.readLock().lock();
        try {
            return lastAssignedSeq;
        } finally {
            lock.readLock().unlock();
        }
    }

    public int size() {
        lock.readLock().lock();
        try {
            return ring.size();
        } finally {
            lock.readLock().unlock();
        }
    }

    public int getMaxWindowSize() {
        return maxWindowSize;
    }
}
