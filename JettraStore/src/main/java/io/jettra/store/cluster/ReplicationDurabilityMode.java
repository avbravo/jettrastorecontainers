package io.jettra.store.cluster;

import java.util.Locale;

/**
 * Política de durabilidad para la confirmación (ACK) de replicación PRIMARY -> SECONDARY.
 * <ul>
 *   <li>{@link #LOCAL_PERSIST}: El SECONDARY persiste y sincroniza el estado en almacenamiento .jettra
 *       y actualiza su checkpoint antes de enviar el ACK al PRIMARY (máxima seguridad, cero falsos ACKs).</li>
 *   <li>{@link #MEMORY_ACK}: El SECONDARY aplica la operación en memoria/Off-Heap, responde ACK inmediato
 *       para mínima latencia y realiza checkpoints periódicos asíncronos.</li>
 * </ul>
 */
public enum ReplicationDurabilityMode {
    LOCAL_PERSIST,
    MEMORY_ACK;

    public static ReplicationDurabilityMode fromString(String value) {
        if (value == null || value.isBlank()) {
            return LOCAL_PERSIST;
        }
        String normalized = value.trim().toUpperCase(Locale.ROOT);
        return switch (normalized) {
            case "MEMORY_ACK", "MEMORY", "EARLY_ACK", "ASYNC_PERSIST" -> MEMORY_ACK;
            default -> LOCAL_PERSIST;
        };
    }
}
