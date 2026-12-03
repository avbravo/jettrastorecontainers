package io.jettra.store.cluster;

import io.jettra.store.core.JettraStoreConfig;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLServerSocket;
import javax.net.ssl.SSLServerSocketFactory;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;
import javax.net.ssl.TrustManagerFactory;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.MessageDigest;

/**
 * Utilidades de seguridad para el canal de replicación PRIMARY <-> SECONDARY:
 * <ul>
 *   <li>Autenticación de tramas por HMAC-SHA256 con comparación en tiempo constante.</li>
 *   <li>Creación de sockets TCP planos o cifrados TLS/mTLS sobre direcciones IPv4/alias configuradas.</li>
 * </ul>
 */
public final class ReplicationChannelSecurity {

    public static final int HMAC_LENGTH = 32;
    private static final String HMAC_ALG = "HmacSHA256";

    private ReplicationChannelSecurity() {}

    public static byte[] computeHmac(byte[] secret, byte[] data, int offset, int length) throws IOException {
        try {
            Mac mac = Mac.getInstance(HMAC_ALG);
            mac.init(new SecretKeySpec(secret, HMAC_ALG));
            mac.update(data, offset, length);
            return mac.doFinal();
        } catch (Exception e) {
            throw new IOException("Error calculando HMAC-SHA256 de replicación: " + e.getMessage(), e);
        }
    }

    public static boolean verifyHmac(byte[] secret, byte[] data, int offset, int length, byte[] expectedTag) throws IOException {
        if (secret == null || secret.length == 0 || expectedTag == null || expectedTag.length != HMAC_LENGTH) {
            return false;
        }
        byte[] computed = computeHmac(secret, data, offset, length);
        return MessageDigest.isEqual(computed, expectedTag);
    }

    public static byte[] resolveAuthSecretBytes(JettraStoreConfig config) {
        if (config == null) return null;
        String secret = config.getReplicationAuthSecret();
        if (secret == null || secret.isBlank()) {
            return null;
        }
        return secret.getBytes(StandardCharsets.UTF_8);
    }

    public static SSLContext buildSslContext(JettraStoreConfig config) throws IOException {
        if (config == null || !config.isReplicationTlsEnabled()) {
            return null;
        }
        try {
            KeyManagerFactory kmf = null;
            String ksPath = config.getReplicationTlsKeystorePath();
            if (ksPath != null && !ksPath.isBlank()) {
                Path p = Path.of(ksPath);
                if (!Files.exists(p)) {
                    throw new IOException("Keystore TLS de replicación no encontrado: " + ksPath);
                }
                char[] pass = config.getReplicationTlsKeystorePassword() != null
                        ? config.getReplicationTlsKeystorePassword().toCharArray()
                        : new char[0];
                KeyStore ks = KeyStore.getInstance(ksPath.endsWith(".jks") ? "JKS" : "PKCS12");
                try (InputStream is = Files.newInputStream(p)) {
                    ks.load(is, pass);
                }
                kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
                kmf.init(ks, pass);
            }

            TrustManagerFactory tmf = null;
            String tsPath = config.getReplicationTlsTruststorePath();
            if (tsPath != null && !tsPath.isBlank()) {
                Path p = Path.of(tsPath);
                if (!Files.exists(p)) {
                    throw new IOException("Truststore TLS de replicación no encontrado: " + tsPath);
                }
                char[] pass = config.getReplicationTlsTruststorePassword() != null
                        ? config.getReplicationTlsTruststorePassword().toCharArray()
                        : new char[0];
                KeyStore ts = KeyStore.getInstance(tsPath.endsWith(".jks") ? "JKS" : "PKCS12");
                try (InputStream is = Files.newInputStream(p)) {
                    ts.load(is, pass);
                }
                tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
                tmf.init(ts);
            }

            SSLContext ctx = SSLContext.getInstance("TLSv1.3");
            ctx.init(
                kmf != null ? kmf.getKeyManagers() : null,
                tmf != null ? tmf.getTrustManagers() : null,
                null
            );
            return ctx;
        } catch (IOException ioe) {
            throw ioe;
        } catch (Exception e) {
            throw new IOException("Error inicializando SSLContext TLS/mTLS para replicación: " + e.getMessage(), e);
        }
    }

    public static ServerSocket createServerSocket(int port, JettraStoreConfig config) throws IOException {
        if (config != null && config.isReplicationTlsEnabled()) {
            SSLContext ctx = buildSslContext(config);
            SSLServerSocketFactory factory = ctx != null ? ctx.getServerSocketFactory() : (SSLServerSocketFactory) SSLServerSocketFactory.getDefault();
            SSLServerSocket ss = (SSLServerSocket) factory.createServerSocket();
            ss.setReuseAddress(true);
            if (config.isReplicationTlsClientAuth()) {
                ss.setNeedClientAuth(true);
            }
            ss.bind(new InetSocketAddress(port));
            return ss;
        }
        ServerSocket ss = new ServerSocket();
        ss.setReuseAddress(true);
        ss.bind(new InetSocketAddress(port));
        return ss;
    }

    public static Socket createClientSocket(String host, int port, int connectTimeoutMs, int readTimeoutMs, JettraStoreConfig config) throws IOException {
        Socket socket;
        if (config != null && config.isReplicationTlsEnabled()) {
            SSLContext ctx = buildSslContext(config);
            SSLSocketFactory factory = ctx != null ? ctx.getSocketFactory() : (SSLSocketFactory) SSLSocketFactory.getDefault();
            SSLSocket sslSocket = (SSLSocket) factory.createSocket();
            sslSocket.setTcpNoDelay(true);
            sslSocket.setKeepAlive(true);
            sslSocket.connect(new InetSocketAddress(host, port), connectTimeoutMs);
            sslSocket.setSoTimeout(readTimeoutMs);
            sslSocket.startHandshake();
            socket = sslSocket;
        } else {
            socket = new Socket();
            socket.setTcpNoDelay(true);
            socket.setKeepAlive(true);
            socket.connect(new InetSocketAddress(host, port), connectTimeoutMs);
            socket.setSoTimeout(readTimeoutMs);
        }
        return socket;
    }
}
