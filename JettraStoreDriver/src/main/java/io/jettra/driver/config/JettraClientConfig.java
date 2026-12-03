package io.jettra.driver.config;

import io.jettra.store.core.StorageMode;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

public final class JettraClientConfig {
    private final List<String> clusterEndpoints;
    private final String username;
    private final String password;
    private final String role;
    private final Duration connectionTimeout;
    private final boolean enableVirtualThreads;
    private final boolean clusterMultinodeActive;
    private final StorageMode defaultStorageMode;
    private final String defaultDatabase;
    private final String connectionName;
    private final Path connectionsDirectory;
    private final boolean requireClusterConnection;

    private JettraClientConfig(Builder builder) {
        this.clusterEndpoints = List.copyOf(builder.clusterEndpoints);
        this.username = builder.username;
        this.password = builder.password;
        if (builder.role != null && !builder.role.isBlank()) {
            this.role = builder.role.trim();
        } else {
            this.role = "admin".equalsIgnoreCase(builder.username) ? "admin" : "user";
        }
        this.connectionTimeout = builder.connectionTimeout;
        this.enableVirtualThreads = builder.enableVirtualThreads;
        this.clusterMultinodeActive = builder.clusterMultinodeActive;
        this.defaultStorageMode = builder.defaultStorageMode;
        this.defaultDatabase = builder.defaultDatabase != null && !builder.defaultDatabase.isBlank()
            ? builder.defaultDatabase : "default_db";
        this.connectionName = (builder.connectionName != null && !builder.connectionName.isBlank())
            ? builder.connectionName.trim() : null;
        this.connectionsDirectory = builder.connectionsDirectory;
        this.requireClusterConnection = builder.requireClusterConnectionExplicit != null
            ? builder.requireClusterConnectionExplicit
            : (this.connectionName != null);
    }

    public static Builder builder() {
        return new Builder();
    }

    public List<String> getClusterEndpoints() { return clusterEndpoints; }
    public String getUsername() { return username; }
    public String getPassword() { return password; }
    public String getRole() { return role; }
    public boolean isAdmin() {
        return role != null && ("admin".equalsIgnoreCase(role) || "super_admin".equalsIgnoreCase(role));
    }
    public Duration getConnectionTimeout() { return connectionTimeout; }
    public boolean isEnableVirtualThreads() { return enableVirtualThreads; }
    public boolean isClusterMultinodeActive() { return clusterMultinodeActive; }
    public String getClusterMultinodeActive() { return clusterMultinodeActive ? "on" : "off"; }
    public StorageMode getDefaultStorageMode() { return defaultStorageMode; }
    public String getDefaultDatabase() { return defaultDatabase; }
    public String getConnectionName() { return connectionName; }
    public Path getConnectionsDirectory() { return connectionsDirectory; }
    public boolean isRequireClusterConnection() { return requireClusterConnection; }

    public static class Builder {
        private final List<String> clusterEndpoints = new ArrayList<>();
        private String username = "admin";
        private String password = "admin-jettra";
        private String role;
        private Duration connectionTimeout = Duration.ofMillis(1000);
        private boolean enableVirtualThreads = true;
        private boolean clusterMultinodeActive = true;
        private StorageMode defaultStorageMode = StorageMode.OFF_HEAP;
        private String defaultDatabase = "default_db";
        private String connectionName;
        private Path connectionsDirectory;
        private Boolean requireClusterConnectionExplicit;

        public Builder connectionName(String connectionName) {
            this.connectionName = connectionName;
            return this;
        }

        public Builder connectionsDirectory(Path connectionsDirectory) {
            this.connectionsDirectory = connectionsDirectory;
            return this;
        }

        public Builder connectionsDirectory(String connectionsDirectory) {
            if (connectionsDirectory != null && !connectionsDirectory.isBlank()) {
                this.connectionsDirectory = Path.of(connectionsDirectory.trim());
            }
            return this;
        }

        public Builder requireClusterConnection(boolean requireClusterConnection) {
            this.requireClusterConnectionExplicit = requireClusterConnection;
            return this;
        }

        public Builder addClusterNode(String host, int port) {
            clusterEndpoints.add(host + ":" + port);
            return this;
        }

        public Builder defaultDatabase(String defaultDatabase) {
            this.defaultDatabase = defaultDatabase;
            return this;
        }

        public Builder credentials(String username, String password) {
            this.username = username;
            this.password = password;
            return this;
        }

        public Builder role(String role) {
            this.role = role;
            return this;
        }

        public Builder connectionTimeout(Duration timeout) {
            this.connectionTimeout = timeout;
            return this;
        }

        public Builder enableVirtualThreads(boolean enable) {
            this.enableVirtualThreads = enable;
            return this;
        }

        public Builder storageMode(StorageMode mode) {
            this.defaultStorageMode = mode != null ? mode : StorageMode.OFF_HEAP;
            return this;
        }

        public Builder clusterMultinodeActive(boolean active) {
            this.clusterMultinodeActive = active;
            return this;
        }

        public Builder clusterMultinodeActive(String active) {
            if (active != null) {
                String val = active.trim().toLowerCase();
                this.clusterMultinodeActive = "on".equals(val) || "true".equals(val);
            }
            return this;
        }

        public JettraClientConfig build() {
            if (clusterEndpoints.isEmpty() && (connectionName == null || connectionName.isBlank())) {
                clusterEndpoints.add("localhost:9091");
            }
            return new JettraClientConfig(this);
        }
    }
}
