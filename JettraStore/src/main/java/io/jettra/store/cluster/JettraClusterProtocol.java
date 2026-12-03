package io.jettra.store.cluster;

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.CRC32;
import java.util.zip.Deflater;
import java.util.zip.Inflater;

/**
 * Protocolo de serialización binaria ultra-rápida para el clúster JettraStore (v1 y v2 RF-66).
 *
 * <p>Compatibilidad v1 ({@code MAGIC = 0x4A54 'JT'}): mantiene compatibilidad total con Driver, Shell y Explorer.</p>
 *
 * <p>Formato v2 ({@code MAGIC_V2 = 0x4A55 'JU'}):</p>
 * <ul>
 *   <li>[2B Magic: 0x4A55]</li>
 *   <li>[1B Flags: bit0=COMPRESSED, bit1=AUTHENTICATED, bit2=OFFHEAP_ENCODED]</li>
 *   <li>[4B BodyLength]</li>
 *   <li>[Body Bytes] (codificados en Arena/MemorySegment off-heap; opcionalmente comprimidos con Deflate rápido)</li>
 *   <li>[4B CRC32] sobre header(Magic+Flags+BodyLength) + Body</li>
 *   <li>[32B HMAC-SHA256 opcional] si bit1=AUTHENTICATED está activo</li>
 * </ul>
 */
public final class JettraClusterProtocol {

    public static final short MAGIC = 0x4A54;    // 'JT' (v1 compatible)
    public static final short MAGIC_V2 = 0x4A55; // 'JU' (v2 RF-66: CRC32 + compresión selectiva + HMAC + MemorySegment)

    public static final byte FLAG_COMPRESSED     = 0x01;
    public static final byte FLAG_AUTHENTICATED  = 0x02;
    public static final byte FLAG_OFFHEAP_ENCODE = 0x04;

    private static final int MAX_FRAME_BODY_BYTES = 128 * 1024 * 1024; // 128 MB límite de seguridad

    public record FrameWireStats(int rawBytes, int wireBytes, boolean compressed) {}
    public record DecodedFrame(JettraRaftFrame frame, boolean isV2) {}

    public static final class CorruptFrameException extends IOException {
        public CorruptFrameException(String message) {
            super(message);
        }
    }

    public static final class AuthenticationException extends IOException {
        public AuthenticationException(String message) {
            super(message);
        }
    }

    /**
     * Escribe una trama usando el formato v1 compatible (usado por clientes externos heredados).
     */
    public static void writeFrame(OutputStream out, JettraRaftFrame frame) throws IOException {
        DataOutputStream dos = new DataOutputStream(out);
        dos.writeShort(MAGIC);
        dos.writeByte(frame.frameType());
        dos.writeLong(frame.term());
        dos.writeLong(frame.logIndex());
        dos.writeLong(frame.timestamp());
        dos.writeUTF(frame.senderNodeId() != null ? frame.senderNodeId() : "");
        dos.writeUTF(frame.databaseName() != null ? frame.databaseName() : "");
        dos.writeUTF(frame.bucketName() != null ? frame.bucketName() : "");
        dos.writeUTF(frame.key() != null ? frame.key() : "");

        byte[] payload = frame.payload();
        if (payload != null && payload.length > 0) {
            dos.writeInt(payload.length);
            dos.write(payload);
        } else {
            dos.writeInt(0);
        }
        dos.flush();
    }

    /**
     * Escribe una trama usando el formato v2 (RF-66) con codificación off-heap {@link MemorySegment},
     * compresión selectiva rápida (Deflate nivel 1), suma de verificación CRC32 y autenticación HMAC-SHA256 opcional.
     */
    public static FrameWireStats writeFrameV2(
            OutputStream out,
            JettraRaftFrame frame,
            boolean compressionEnabled,
            int compressionThresholdBytes,
            byte[] authSecret) throws IOException {
        return writeFrameV2(out, frame, compressionEnabled, compressionThresholdBytes, authSecret, true);
    }

    /**
     * Variante con control explícito de flush para soportar pipelining de múltiples lotes en un mismo socket.
     */
    public static FrameWireStats writeFrameV2(
            OutputStream out,
            JettraRaftFrame frame,
            boolean compressionEnabled,
            int compressionThresholdBytes,
            byte[] authSecret,
            boolean flush) throws IOException {
        byte[] rawBody = encodeFrameBodyOffHeap(frame);
        byte flags = FLAG_OFFHEAP_ENCODE;
        byte[] wireBody = rawBody;
        boolean compressed = false;

        if (compressionEnabled && rawBody.length >= Math.max(256, compressionThresholdBytes)) {
            byte[] deflated = compressFast(rawBody);
            // Aplicar compresión selectiva solo si reduce efectivamente el tamaño (trade-off CPU vs red)
            if (deflated.length + 16 < rawBody.length) {
                wireBody = deflated;
                flags |= FLAG_COMPRESSED;
                compressed = true;
            }
        }

        boolean authenticated = authSecret != null && authSecret.length > 0;
        if (authenticated) {
            flags |= FLAG_AUTHENTICATED;
        }

        int headerAndBodyLen = 2 + 1 + 4 + wireBody.length;
        byte[] envelope = new byte[headerAndBodyLen];
        envelope[0] = (byte) ((MAGIC_V2 >>> 8) & 0xFF);
        envelope[1] = (byte) (MAGIC_V2 & 0xFF);
        envelope[2] = flags;
        envelope[3] = (byte) ((wireBody.length >>> 24) & 0xFF);
        envelope[4] = (byte) ((wireBody.length >>> 16) & 0xFF);
        envelope[5] = (byte) ((wireBody.length >>> 8) & 0xFF);
        envelope[6] = (byte) (wireBody.length & 0xFF);
        System.arraycopy(wireBody, 0, envelope, 7, wireBody.length);

        CRC32 crc = new CRC32();
        crc.update(envelope, 0, headerAndBodyLen);
        int crcVal = (int) crc.getValue();

        out.write(envelope);
        out.write((crcVal >>> 24) & 0xFF);
        out.write((crcVal >>> 16) & 0xFF);
        out.write((crcVal >>> 8) & 0xFF);
        out.write(crcVal & 0xFF);

        int wireBytes = headerAndBodyLen + 4;
        if (authenticated) {
            byte[] hmac = ReplicationChannelSecurity.computeHmac(authSecret, envelope, 0, headerAndBodyLen);
            out.write(hmac);
            wireBytes += hmac.length;
        }
        if (flush) {
            out.flush();
        }
        return new FrameWireStats(rawBody.length, wireBytes, compressed);
    }

    /**
     * Lee una trama v1 o v2 sin requerir secreto HMAC.
     */
    public static JettraRaftFrame readFrame(InputStream in) throws IOException {
        return readFrame(in, null);
    }

    /**
     * Lee una trama v1 o v2 validando CRC32 (en v2) y autenticación HMAC-SHA256 si {@code requiredAuthSecret} está configurado.
     */
    public static JettraRaftFrame readFrame(InputStream in, byte[] requiredAuthSecret) throws IOException {
        return readFrameWithVersion(in, requiredAuthSecret).frame();
    }

    /**
     * Lee una trama indicando si llegó en protocolo v2 (RF-66) o v1 compatible.
     */
    public static DecodedFrame readFrameWithVersion(InputStream in, byte[] requiredAuthSecret) throws IOException {
        DataInputStream dis = new DataInputStream(in);
        short magic = dis.readShort();
        if (magic == MAGIC) {
            if (requiredAuthSecret != null && requiredAuthSecret.length > 0) {
                throw new AuthenticationException("Trama v1 no autenticada rechazada: el canal exige HMAC-SHA256 (v2)");
            }
            return new DecodedFrame(readFrameV1Body(dis), false);
        }
        if (magic == MAGIC_V2) {
            return new DecodedFrame(readFrameV2Body(dis, requiredAuthSecret), true);
        }
        throw new CorruptFrameException("Trama inválida de clúster JettraStore: magic 0x" + Integer.toHexString(magic & 0xFFFF));
    }

    private static JettraRaftFrame readFrameV1Body(DataInputStream dis) throws IOException {
        byte frameType = dis.readByte();
        long term = dis.readLong();
        long logIndex = dis.readLong();
        long timestamp = dis.readLong();
        String senderNodeId = dis.readUTF();
        String databaseName = dis.readUTF();
        String bucketName = dis.readUTF();
        String key = dis.readUTF();
        int payloadLen = dis.readInt();
        if (payloadLen < 0 || payloadLen > MAX_FRAME_BODY_BYTES) {
            throw new CorruptFrameException("Longitud de payload v1 inválida: " + payloadLen);
        }
        byte[] payload = new byte[payloadLen];
        if (payloadLen > 0) {
            dis.readFully(payload);
        }
        return new JettraRaftFrame(frameType, term, logIndex, senderNodeId, databaseName, bucketName, key, payload, timestamp);
    }

    private static JettraRaftFrame readFrameV2Body(DataInputStream dis, byte[] requiredAuthSecret) throws IOException {
        byte flags = dis.readByte();
        int bodyLen = dis.readInt();
        if (bodyLen < 0 || bodyLen > MAX_FRAME_BODY_BYTES) {
            throw new CorruptFrameException("Longitud de cuerpo v2 inválida: " + bodyLen);
        }
        byte[] wireBody = new byte[bodyLen];
        if (bodyLen > 0) {
            dis.readFully(wireBody);
        }
        int expectedCrc = dis.readInt();

        int headerAndBodyLen = 7 + bodyLen;
        byte[] envelope = new byte[headerAndBodyLen];
        envelope[0] = (byte) ((MAGIC_V2 >>> 8) & 0xFF);
        envelope[1] = (byte) (MAGIC_V2 & 0xFF);
        envelope[2] = flags;
        envelope[3] = (byte) ((bodyLen >>> 24) & 0xFF);
        envelope[4] = (byte) ((bodyLen >>> 16) & 0xFF);
        envelope[5] = (byte) ((bodyLen >>> 8) & 0xFF);
        envelope[6] = (byte) (bodyLen & 0xFF);
        System.arraycopy(wireBody, 0, envelope, 7, bodyLen);

        CRC32 crc = new CRC32();
        crc.update(envelope, 0, headerAndBodyLen);
        int actualCrc = (int) crc.getValue();
        if (actualCrc != expectedCrc) {
            throw new CorruptFrameException(String.format(
                "Checksum CRC32 inválido en trama v2: esperado=0x%08X, calculado=0x%08X", expectedCrc, actualCrc));
        }

        boolean frameHasAuth = (flags & FLAG_AUTHENTICATED) != 0;
        byte[] receivedHmac = null;
        if (frameHasAuth) {
            receivedHmac = new byte[ReplicationChannelSecurity.HMAC_LENGTH];
            dis.readFully(receivedHmac);
        }

        if (requiredAuthSecret != null && requiredAuthSecret.length > 0) {
            if (!frameHasAuth) {
                throw new AuthenticationException("Trama v2 sin firma HMAC-SHA256 rechazada por política de seguridad");
            }
            if (!ReplicationChannelSecurity.verifyHmac(requiredAuthSecret, envelope, 0, headerAndBodyLen, receivedHmac)) {
                throw new AuthenticationException("Firma HMAC-SHA256 inválida en trama de replicación");
            }
        }

        byte[] rawBody = ((flags & FLAG_COMPRESSED) != 0) ? decompressFast(wireBody) : wireBody;
        return decodeFrameBodyOffHeap(rawBody);
    }

    /**
     * Codifica un lote de tramas en un único arreglo binario compacto usando {@link MemorySegment} off-heap.
     */
    public static byte[] encodeBatch(List<JettraRaftFrame> frames) {
        if (frames == null || frames.isEmpty()) {
            return new byte[4];
        }
        List<byte[]> encoded = new ArrayList<>(frames.size());
        long totalBytes = 4L;
        for (JettraRaftFrame f : frames) {
            byte[] b = encodeFrameBodyOffHeap(f);
            encoded.add(b);
            totalBytes += 4L + b.length;
        }
        try (Arena arena = Arena.ofConfined()) {
            MemorySegment seg = arena.allocate(totalBytes);
            long offset = 0L;
            seg.set(ValueLayout.JAVA_INT_UNALIGNED, offset, frames.size());
            offset += 4L;
            for (byte[] b : encoded) {
                seg.set(ValueLayout.JAVA_INT_UNALIGNED, offset, b.length);
                offset += 4L;
                MemorySegment.copy(b, 0, seg, ValueLayout.JAVA_BYTE, offset, b.length);
                offset += b.length;
            }
            return seg.toArray(ValueLayout.JAVA_BYTE);
        }
    }

    /**
     * Decodifica un lote binario de tramas usando {@link MemorySegment} sin copias intermedias innecesarias.
     */
    public static List<JettraRaftFrame> decodeBatch(byte[] batchBytes) throws IOException {
        if (batchBytes == null || batchBytes.length < 4) {
            return List.of();
        }
        MemorySegment seg = MemorySegment.ofArray(batchBytes);
        long offset = 0L;
        int count = seg.get(ValueLayout.JAVA_INT_UNALIGNED, offset);
        offset += 4L;
        if (count < 0 || count > 1_000_000) {
            throw new CorruptFrameException("Cantidad de entradas en lote inválida: " + count);
        }
        List<JettraRaftFrame> result = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            if (offset + 4L > batchBytes.length) {
                throw new CorruptFrameException("Lote truncado al leer longitud de entrada #" + i);
            }
            int len = seg.get(ValueLayout.JAVA_INT_UNALIGNED, offset);
            offset += 4L;
            if (len < 0 || offset + len > batchBytes.length) {
                throw new CorruptFrameException("Lote truncado o longitud inválida en entrada #" + i + ": " + len);
            }
            result.add(decodeFrameFromSegment(seg, offset, len));
            offset += len;
        }
        return result;
    }

    /**
     * Serializa el cuerpo de una trama usando una {@link Arena} confinada off-heap ({@link MemorySegment})
     * para minimizar la presión de asignaciones temporales en el heap bajo ZGC.
     */
    static byte[] encodeFrameBodyOffHeap(JettraRaftFrame frame) {
        byte[] sender = utf8Bytes(frame.senderNodeId());
        byte[] db = utf8Bytes(frame.databaseName());
        byte[] bucket = utf8Bytes(frame.bucketName());
        byte[] key = utf8Bytes(frame.key());
        byte[] payload = frame.payload() != null ? frame.payload() : new byte[0];

        long totalSize = 1L + 8L + 8L + 8L
                + 4L + sender.length
                + 4L + db.length
                + 4L + bucket.length
                + 4L + key.length
                + 4L + payload.length;

        try (Arena arena = Arena.ofConfined()) {
            MemorySegment seg = arena.allocate(totalSize);
            long off = 0L;
            seg.set(ValueLayout.JAVA_BYTE, off, frame.frameType());
            off += 1L;
            seg.set(ValueLayout.JAVA_LONG_UNALIGNED, off, frame.term());
            off += 8L;
            seg.set(ValueLayout.JAVA_LONG_UNALIGNED, off, frame.logIndex());
            off += 8L;
            seg.set(ValueLayout.JAVA_LONG_UNALIGNED, off, frame.timestamp());
            off += 8L;
            off = writeBytes(seg, off, sender);
            off = writeBytes(seg, off, db);
            off = writeBytes(seg, off, bucket);
            off = writeBytes(seg, off, key);
            writeBytes(seg, off, payload);
            return seg.toArray(ValueLayout.JAVA_BYTE);
        }
    }

    static JettraRaftFrame decodeFrameBodyOffHeap(byte[] rawBody) throws IOException {
        if (rawBody == null || rawBody.length < 45) {
            throw new CorruptFrameException("Cuerpo de trama v2 truncado (" + (rawBody != null ? rawBody.length : 0) + " bytes)");
        }
        return decodeFrameFromSegment(MemorySegment.ofArray(rawBody), 0L, rawBody.length);
    }

    private static JettraRaftFrame decodeFrameFromSegment(MemorySegment seg, long baseOffset, int length) throws IOException {
        long end = baseOffset + length;
        long off = baseOffset;
        if (off + 25L > end) {
            throw new CorruptFrameException("Encabezado de cuerpo v2 incompleto");
        }
        byte frameType = seg.get(ValueLayout.JAVA_BYTE, off);
        off += 1L;
        long term = seg.get(ValueLayout.JAVA_LONG_UNALIGNED, off);
        off += 8L;
        long logIndex = seg.get(ValueLayout.JAVA_LONG_UNALIGNED, off);
        off += 8L;
        long timestamp = seg.get(ValueLayout.JAVA_LONG_UNALIGNED, off);
        off += 8L;

        ByteSlice sender = readBytes(seg, off, end);
        off = sender.nextOffset;
        ByteSlice db = readBytes(seg, off, end);
        off = db.nextOffset;
        ByteSlice bucket = readBytes(seg, off, end);
        off = bucket.nextOffset;
        ByteSlice key = readBytes(seg, off, end);
        off = key.nextOffset;
        ByteSlice payload = readBytes(seg, off, end);

        return new JettraRaftFrame(
            frameType,
            term,
            logIndex,
            new String(sender.bytes, StandardCharsets.UTF_8),
            new String(db.bytes, StandardCharsets.UTF_8),
            new String(bucket.bytes, StandardCharsets.UTF_8),
            new String(key.bytes, StandardCharsets.UTF_8),
            payload.bytes,
            timestamp
        );
    }

    private record ByteSlice(byte[] bytes, long nextOffset) {}

    private static long writeBytes(MemorySegment seg, long off, byte[] data) {
        seg.set(ValueLayout.JAVA_INT_UNALIGNED, off, data.length);
        off += 4L;
        if (data.length > 0) {
            MemorySegment.copy(data, 0, seg, ValueLayout.JAVA_BYTE, off, data.length);
            off += data.length;
        }
        return off;
    }

    private static ByteSlice readBytes(MemorySegment seg, long off, long end) throws IOException {
        if (off + 4L > end) {
            throw new CorruptFrameException("Campo de longitud truncado en cuerpo v2");
        }
        int len = seg.get(ValueLayout.JAVA_INT_UNALIGNED, off);
        off += 4L;
        if (len < 0 || off + len > end) {
            throw new CorruptFrameException("Longitud de campo inválida en cuerpo v2: " + len);
        }
        byte[] bytes = new byte[len];
        if (len > 0) {
            MemorySegment.copy(seg, ValueLayout.JAVA_BYTE, off, bytes, 0, len);
            off += len;
        }
        return new ByteSlice(bytes, off);
    }

    private static byte[] utf8Bytes(String s) {
        return (s != null && !s.isEmpty()) ? s.getBytes(StandardCharsets.UTF_8) : new byte[0];
    }

    private static byte[] compressFast(byte[] input) {
        Deflater deflater = new Deflater(Deflater.BEST_SPEED, false);
        try {
            deflater.setInput(input);
            deflater.finish();
            ByteArrayOutputStream baos = new ByteArrayOutputStream(Math.max(256, input.length / 2));
            byte[] buf = new byte[8192];
            while (!deflater.finished()) {
                int n = deflater.deflate(buf);
                if (n <= 0) break;
                baos.write(buf, 0, n);
            }
            return baos.toByteArray();
        } finally {
            deflater.end();
        }
    }

    private static byte[] decompressFast(byte[] compressed) throws IOException {
        Inflater inflater = new Inflater(false);
        try {
            inflater.setInput(compressed);
            ByteArrayOutputStream baos = new ByteArrayOutputStream(Math.max(256, compressed.length * 2));
            byte[] buf = new byte[8192];
            while (!inflater.finished()) {
                int n = inflater.inflate(buf);
                if (n == 0) {
                    if (inflater.needsInput() || inflater.needsDictionary()) {
                        break;
                    }
                } else {
                    baos.write(buf, 0, n);
                }
            }
            return baos.toByteArray();
        } catch (Exception e) {
            throw new CorruptFrameException("Error descomprimiendo trama v2: " + e.getMessage());
        } finally {
            inflater.end();
        }
    }
}
