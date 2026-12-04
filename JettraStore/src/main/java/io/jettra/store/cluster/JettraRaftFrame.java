package io.jettra.store.cluster;

import java.io.Serializable;
import java.util.Arrays;

/**
 * Trama binaria estructurada para el protocolo de consenso Raft y replicación en JettraStore.
 */
public record JettraRaftFrame(
    byte frameType,
    long term,
    long logIndex,
    String senderNodeId,
    String databaseName,
    String bucketName,
    String key,
    byte[] payload,
    long timestamp
) implements Serializable {

    // Tipos de trama soportados
    public static final byte TYPE_HEARTBEAT        = 0x01;
    public static final byte TYPE_HEARTBEAT_ACK    = 0x02;
    public static final byte TYPE_CREATE_DATABASE  = 0x03;
    public static final byte TYPE_DROP_DATABASE    = 0x04;
    public static final byte TYPE_PUT_RECORD       = 0x05;
    public static final byte TYPE_DELETE_RECORD    = 0x06;
    public static final byte TYPE_SYNC_CATALOG_REQ = 0x07;
    public static final byte TYPE_SYNC_CATALOG_RESP= 0x08;
    public static final byte TYPE_ACK              = 0x09;
    public static final byte TYPE_NACK             = 0x0A;
    public static final byte TYPE_PUT_DOCUMENT     = 0x0B;
    public static final byte TYPE_DELETE_DOCUMENT  = 0x0C;
    public static final byte TYPE_CREATE_INDEX     = 0x0D;
    public static final byte TYPE_DROP_INDEX       = 0x0E;
    public static final byte TYPE_SYNC_DATA_REQ    = 0x0F;
    public static final byte TYPE_SYNC_DATA_RESP   = 0x10;
    public static final byte TYPE_DISTRIBUTE_DATABASE = 0x11;
    public static final byte TYPE_NODE_STOPPING     = 0x12;
    public static final byte TYPE_LEADER_ELECTION   = 0x13;
    public static final byte TYPE_NEW_LEADER_PROMOTED = 0x14;
    public static final byte TYPE_CLUSTER_LIVE_EVENT = 0x15;
    public static final byte TYPE_CREATE_ENGINE    = 0x16;
    public static final byte TYPE_SYNC_CLUSTER_CONFIG = 0x17;
    public static final byte TYPE_JOIN_CLUSTER_REQ    = 0x18;
    public static final byte TYPE_JOIN_CLUSTER_RESP   = 0x19;
    public static final byte TYPE_GET_CLUSTER_CONFIG_REQ  = 0x1A;
    public static final byte TYPE_GET_CLUSTER_CONFIG_RESP = 0x1B;
    public static final byte TYPE_DROP_ENGINE             = 0x1C;
    public static final byte TYPE_REPLICATION_BATCH       = 0x1D;
    public static final byte TYPE_CATCHUP_REQ             = 0x1E;
    public static final byte TYPE_CATCHUP_RESP            = 0x1F;
    public static final byte TYPE_CHECKPOINT_ACK          = 0x20;
    public static final byte TYPE_SYNC_USERS              = 0x21;
    public static final byte TYPE_GET_USERS_REQ           = 0x22;
    public static final byte TYPE_GET_USERS_RESP          = 0x23;

    public static JettraRaftFrame heartbeat(long term, String senderNodeId) {
        return heartbeat(term, senderNodeId, "");
    }

    public static JettraRaftFrame heartbeat(long term, String senderNodeId, String clusterStateSignature) {
        String sig = clusterStateSignature != null ? clusterStateSignature : "";
        return new JettraRaftFrame(TYPE_HEARTBEAT, term, 0, senderNodeId, "", "", sig, new byte[0], System.currentTimeMillis());
    }

    public static JettraRaftFrame heartbeatAck(long term, String senderNodeId) {
        return new JettraRaftFrame(TYPE_HEARTBEAT_ACK, term, 0, senderNodeId, "", "", "", new byte[0], System.currentTimeMillis());
    }

    public static JettraRaftFrame createDatabase(long term, long logIndex, String senderNodeId, String databaseName) {
        return createDatabase(term, logIndex, senderNodeId, databaseName, new byte[0]);
    }

    public static JettraRaftFrame createDatabase(long term, long logIndex, String senderNodeId, String databaseName, byte[] payload) {
        return new JettraRaftFrame(TYPE_CREATE_DATABASE, term, logIndex, senderNodeId, databaseName, "", "", payload != null ? payload : new byte[0], System.currentTimeMillis());
    }

    public static JettraRaftFrame createEngine(long term, long logIndex, String senderNodeId, String databaseName, String engineName, String engineType, byte[] payload) {
        return new JettraRaftFrame(TYPE_CREATE_ENGINE, term, logIndex, senderNodeId, databaseName, engineName, engineType, payload != null ? payload : new byte[0], System.currentTimeMillis());
    }

    public static JettraRaftFrame dropEngine(long term, long logIndex, String senderNodeId, String databaseName, String engineName, String engineType) {
        return new JettraRaftFrame(TYPE_DROP_ENGINE, term, logIndex, senderNodeId, databaseName, engineName, engineType != null ? engineType : "DOCUMENT", new byte[0], System.currentTimeMillis());
    }

    public static JettraRaftFrame distributeDatabase(long term, long logIndex, String senderNodeId, String databaseName, byte[] payload) {
        return new JettraRaftFrame(TYPE_DISTRIBUTE_DATABASE, term, logIndex, senderNodeId, databaseName, "", "", payload != null ? payload : new byte[0], System.currentTimeMillis());
    }

    public static JettraRaftFrame dropDatabase(long term, long logIndex, String senderNodeId, String databaseName) {
        return new JettraRaftFrame(TYPE_DROP_DATABASE, term, logIndex, senderNodeId, databaseName, "", "", new byte[0], System.currentTimeMillis());
    }

    public static JettraRaftFrame putRecord(long term, long logIndex, String senderNodeId, String databaseName, String bucketName, String key, byte[] payload) {
        return new JettraRaftFrame(TYPE_PUT_RECORD, term, logIndex, senderNodeId, databaseName, bucketName, key, payload != null ? payload : new byte[0], System.currentTimeMillis());
    }

    public static JettraRaftFrame deleteRecord(long term, long logIndex, String senderNodeId, String databaseName, String bucketName, String key) {
        return new JettraRaftFrame(TYPE_DELETE_RECORD, term, logIndex, senderNodeId, databaseName, bucketName, key, new byte[0], System.currentTimeMillis());
    }

    public static JettraRaftFrame putDocument(long term, long logIndex, String senderNodeId, String databaseName, String bucketName, String id, byte[] jsonPayload) {
        return new JettraRaftFrame(TYPE_PUT_DOCUMENT, term, logIndex, senderNodeId, databaseName, bucketName, id, jsonPayload != null ? jsonPayload : new byte[0], System.currentTimeMillis());
    }

    public static JettraRaftFrame deleteDocument(long term, long logIndex, String senderNodeId, String databaseName, String bucketName, String id) {
        return new JettraRaftFrame(TYPE_DELETE_DOCUMENT, term, logIndex, senderNodeId, databaseName, bucketName, id, new byte[0], System.currentTimeMillis());
    }

    public static JettraRaftFrame createIndex(long term, long logIndex, String senderNodeId, String databaseName, String bucketName, String indexName, String field, String type, boolean unique) {
        String meta = field + ":" + type + ":" + unique;
        byte[] payload = meta.getBytes(java.nio.charset.StandardCharsets.UTF_8);
        return new JettraRaftFrame(TYPE_CREATE_INDEX, term, logIndex, senderNodeId, databaseName, bucketName, indexName, payload, System.currentTimeMillis());
    }

    public static JettraRaftFrame dropIndex(long term, long logIndex, String senderNodeId, String databaseName, String indexName) {
        return new JettraRaftFrame(TYPE_DROP_INDEX, term, logIndex, senderNodeId, databaseName, "", indexName, new byte[0], System.currentTimeMillis());
    }

    public static JettraRaftFrame syncCatalogReq(long term, String senderNodeId) {
        return new JettraRaftFrame(TYPE_SYNC_CATALOG_REQ, term, 0, senderNodeId, "", "", "", new byte[0], System.currentTimeMillis());
    }

    public static JettraRaftFrame syncDataReq(long term, String senderNodeId, String databaseName) {
        return new JettraRaftFrame(TYPE_SYNC_DATA_REQ, term, 0, senderNodeId, databaseName, "", "", new byte[0], System.currentTimeMillis());
    }

    public static JettraRaftFrame syncDataResp(long term, String senderNodeId, String databaseName, byte[] metaJsonBytes) {
        return new JettraRaftFrame(TYPE_SYNC_DATA_RESP, term, 0, senderNodeId, databaseName, "", "", metaJsonBytes != null ? metaJsonBytes : new byte[0], System.currentTimeMillis());
    }

    public static JettraRaftFrame syncCatalogResp(long term, String senderNodeId, String role, String dbsCsv) {
        byte[] bytes = dbsCsv != null ? dbsCsv.getBytes(java.nio.charset.StandardCharsets.UTF_8) : new byte[0];
        return new JettraRaftFrame(TYPE_SYNC_CATALOG_RESP, term, 0, senderNodeId, role != null ? role : "", "", "", bytes, System.currentTimeMillis());
    }

    public static JettraRaftFrame syncCatalogResp(long term, String senderNodeId, String dbsCsv) {
        return syncCatalogResp(term, senderNodeId, "SECONDARY", dbsCsv);
    }

    public static JettraRaftFrame ack(long term, long logIndex, String senderNodeId, String message) {
        byte[] bytes = message != null ? message.getBytes(java.nio.charset.StandardCharsets.UTF_8) : new byte[0];
        return new JettraRaftFrame(TYPE_ACK, term, logIndex, senderNodeId, "", "", "", bytes, System.currentTimeMillis());
    }

    public static JettraRaftFrame nack(long term, long logIndex, String senderNodeId, String reason) {
        byte[] bytes = reason != null ? reason.getBytes(java.nio.charset.StandardCharsets.UTF_8) : new byte[0];
        return new JettraRaftFrame(TYPE_NACK, term, logIndex, senderNodeId, "", "", "", bytes, System.currentTimeMillis());
    }

    public static JettraRaftFrame nodeStopping(long term, String senderNodeId, String role, String reason) {
        String msg = role + ":" + (reason != null ? reason : "Graceful shutdown");
        byte[] bytes = msg.getBytes(java.nio.charset.StandardCharsets.UTF_8);
        return new JettraRaftFrame(TYPE_NODE_STOPPING, term, 0, senderNodeId, "", "", "", bytes, System.currentTimeMillis());
    }

    public static JettraRaftFrame leaderElection(long term, long logIndex, String candidateNodeId) {
        return new JettraRaftFrame(TYPE_LEADER_ELECTION, term, logIndex, candidateNodeId, "", "", "", new byte[0], System.currentTimeMillis());
    }

    public static JettraRaftFrame newLeaderPromoted(long term, long logIndex, String newLeaderNodeId) {
        return new JettraRaftFrame(TYPE_NEW_LEADER_PROMOTED, term, logIndex, newLeaderNodeId, "", "", "", new byte[0], System.currentTimeMillis());
    }

    public static JettraRaftFrame clusterLiveEvent(long term, String senderNodeId, String eventJson) {
        byte[] bytes = eventJson != null ? eventJson.getBytes(java.nio.charset.StandardCharsets.UTF_8) : new byte[0];
        return new JettraRaftFrame(TYPE_CLUSTER_LIVE_EVENT, term, 0, senderNodeId, "", "", "", bytes, System.currentTimeMillis());
    }

    public static JettraRaftFrame syncClusterConfig(long term, String senderNodeId, byte[] clusterConfigBytes) {
        return new JettraRaftFrame(TYPE_SYNC_CLUSTER_CONFIG, term, 0, senderNodeId, "", "", "",
            clusterConfigBytes != null ? clusterConfigBytes : new byte[0], System.currentTimeMillis());
    }

    public static JettraRaftFrame joinClusterReq(long term, String joiningNodeId, String role, String ip, int grpcPort, int restPort) {
        String props = "id=" + (joiningNodeId != null ? joiningNodeId : "") + "\n"
            + "role=" + (role != null ? role : "SECONDARY") + "\n"
            + "ip=" + (ip != null ? ip : "127.0.0.1") + "\n"
            + "grpc.port=" + grpcPort + "\n"
            + "rest.port=" + restPort + "\n";
        return new JettraRaftFrame(TYPE_JOIN_CLUSTER_REQ, term, 0, joiningNodeId, "", "", "",
            props.getBytes(java.nio.charset.StandardCharsets.UTF_8), System.currentTimeMillis());
    }

    public static JettraRaftFrame joinClusterResp(long term, String primaryNodeId, byte[] canonicalClusterConfigBytes) {
        return new JettraRaftFrame(TYPE_JOIN_CLUSTER_RESP, term, 0, primaryNodeId, "", "", "",
            canonicalClusterConfigBytes != null ? canonicalClusterConfigBytes : new byte[0], System.currentTimeMillis());
    }

    public static JettraRaftFrame getClusterConfigReq(long term, String senderNodeId) {
        return new JettraRaftFrame(TYPE_GET_CLUSTER_CONFIG_REQ, term, 0, senderNodeId, "", "", "",
            new byte[0], System.currentTimeMillis());
    }

    public static JettraRaftFrame getClusterConfigResp(long term, String primaryNodeId, byte[] clusterConfigBytes) {
        return new JettraRaftFrame(TYPE_GET_CLUSTER_CONFIG_RESP, term, 0, primaryNodeId, "", "", "",
            clusterConfigBytes != null ? clusterConfigBytes : new byte[0], System.currentTimeMillis());
    }

    public static JettraRaftFrame replicationBatch(long term, long highestLogIndex, String senderNodeId, int entryCount, byte[] encodedBatchPayload) {
        return new JettraRaftFrame(TYPE_REPLICATION_BATCH, term, highestLogIndex, senderNodeId,
            "", "", String.valueOf(entryCount),
            encodedBatchPayload != null ? encodedBatchPayload : new byte[0], System.currentTimeMillis());
    }

    public static JettraRaftFrame catchUpReq(long term, long lastAppliedSeq, String secondaryNodeId, int maxEntries) {
        return new JettraRaftFrame(TYPE_CATCHUP_REQ, term, lastAppliedSeq, secondaryNodeId,
            "", "", String.valueOf(Math.max(1, maxEntries)), new byte[0], System.currentTimeMillis());
    }

    public static JettraRaftFrame catchUpResp(long term, long latestSeq, String primaryNodeId, boolean snapshotRequired, byte[] encodedBatchPayload) {
        return new JettraRaftFrame(TYPE_CATCHUP_RESP, term, latestSeq, primaryNodeId,
            snapshotRequired ? "SNAPSHOT_REQUIRED" : "INCREMENTAL", "", "",
            encodedBatchPayload != null ? encodedBatchPayload : new byte[0], System.currentTimeMillis());
    }

    public static JettraRaftFrame checkpointAck(long term, long lastAppliedSeq, String secondaryNodeId, String durabilityMode) {
        byte[] bytes = durabilityMode != null ? durabilityMode.getBytes(java.nio.charset.StandardCharsets.UTF_8) : new byte[0];
        return new JettraRaftFrame(TYPE_CHECKPOINT_ACK, term, lastAppliedSeq, secondaryNodeId, "", "", "", bytes, System.currentTimeMillis());
    }

    public static JettraRaftFrame syncUsers(long term, long logIndex, String senderNodeId, byte[] usersSnapshotJson) {
        return new JettraRaftFrame(TYPE_SYNC_USERS, term, logIndex, senderNodeId, "", "", "",
            usersSnapshotJson != null ? usersSnapshotJson : new byte[0], System.currentTimeMillis());
    }

    public static JettraRaftFrame getUsersReq(long term, String senderNodeId) {
        return new JettraRaftFrame(TYPE_GET_USERS_REQ, term, 0, senderNodeId, "", "", "",
            new byte[0], System.currentTimeMillis());
    }

    public static JettraRaftFrame getUsersResp(long term, String primaryNodeId, byte[] usersSnapshotJson) {
        return new JettraRaftFrame(TYPE_GET_USERS_RESP, term, 0, primaryNodeId, "", "", "",
            usersSnapshotJson != null ? usersSnapshotJson : new byte[0], System.currentTimeMillis());
    }

    public String getPayloadAsString() {
        return payload != null ? new String(payload, java.nio.charset.StandardCharsets.UTF_8) : "";
    }
}
