package io.jettra.store.explorer.plugin;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.jettra.store.explorer.model.ServerNodeInfo;

import java.io.BufferedOutputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.StandardProtocolFamily;
import java.net.URI;
import java.net.URLEncoder;
import java.net.UnixDomainSocketAddress;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Gestor del ciclo de vida de nodos JettraStore compatible con Java 25 ({@link ProcessHandle},
 * {@link UnixDomainSocketAddress}, Virtual Threads), contenedores Docker / Docker Compose
 * y el protocolo de transporte Raft/REST de JettraStore.
 */
public final class NodeLifecycleManager {

    public record ShutdownOutcome(
        boolean success,
        boolean offlineVerified,
        String mechanism,
        String message,
        long elapsedMs,
        String executionEnvironment,
        String dockerContainer
    ) {
        public ShutdownOutcome(boolean success, boolean offlineVerified, String mechanism, String message, long elapsedMs) {
            this(success, offlineVerified, mechanism, message, elapsedMs, "NATIVE", "");
        }
    }

    public record StartOutcome(
        boolean success,
        boolean onlineVerified,
        String mechanism,
        String message
    ) {}

    /**
     * Abstracción desacoplada para detectar entornos Docker / Docker Compose
     * y ejecutar parada/inicio limpio de contenedores de nodos JettraStore.
     */
    public interface DockerContainerControl {
        boolean isDockerEnvironment();
        Optional<String> findContainer(ServerNodeInfo node);
        default Optional<String> findRunningContainer(ServerNodeInfo node) {
            return findContainer(node);
        }
        boolean stopContainer(String containerNameOrId, int timeoutSeconds);
        boolean startContainer(String containerNameOrId);
    }

    private final Set<String> stoppedNodes = ConcurrentHashMap.newKeySet();
    private final Map<String, AutoCloseable> managedEndpoints = new ConcurrentHashMap<>();
    private final Map<String, ProcessHandle> managedProcesses = new ConcurrentHashMap<>();
    private final Map<String, Integer> restPortHints = new ConcurrentHashMap<>();
    private final ObjectMapper jsonMapper = new ObjectMapper();
    private volatile DockerContainerControl dockerController = new DefaultDockerContainerControl(jsonMapper);

    public void setDockerController(DockerContainerControl controller) {
        this.dockerController = controller != null ? controller : new DefaultDockerContainerControl(jsonMapper);
    }

    public DockerContainerControl getDockerController() {
        return dockerController;
    }

    public String detectExecutionEnvironment() {
        return dockerController.isDockerEnvironment() ? "DOCKER" : "NATIVE";
    }

    private final HttpClient httpClient = HttpClient.newBuilder()
        .connectTimeout(Duration.ofMillis(600))
        .build();

    public boolean isStopped(String nodeId) {
        return nodeId != null && stoppedNodes.contains(nodeId.trim().toLowerCase());
    }

    public void markStopped(String nodeId) {
        if (nodeId != null && !nodeId.isBlank()) {
            stoppedNodes.add(nodeId.trim().toLowerCase());
        }
    }

    public void clearStopped(String nodeId) {
        if (nodeId != null && !nodeId.isBlank()) {
            stoppedNodes.remove(nodeId.trim().toLowerCase());
        }
    }

    public void registerManagedEndpoint(String nodeId, AutoCloseable resource) {
        if (nodeId != null && resource != null) {
            managedEndpoints.put(nodeId.trim().toLowerCase(), resource);
            clearStopped(nodeId);
        }
    }

    /**
     * Cierra todos los recursos de red registrados localmente para asegurar que no queden sockets abiertos.
     */
    public int closeAllManagedEndpoints() {
        int closedCount = 0;
        for (String key : List.copyOf(managedEndpoints.keySet())) {
            AutoCloseable resource = managedEndpoints.remove(key);
            if (resource != null) {
                try {
                    resource.close();
                    closedCount++;
                } catch (Exception ignored) {}
            }
        }
        return closedCount;
    }

    public void registerRestPortHint(String nodeId, int restPort) {
        if (nodeId != null && restPort > 0) {
            restPortHints.put(nodeId.trim().toLowerCase(), restPort);
        }
    }

    public void registerProcess(String nodeId, ProcessHandle handle) {
        if (nodeId != null && handle != null) {
            managedProcesses.put(nodeId.trim().toLowerCase(), handle);
            clearStopped(nodeId);
        }
    }

    /**
     * Ejecuta el apagado real del nodo objetivo aplicando estrategia dual:
     * - Entorno Docker / Docker Compose: flush Raft/REST y detención limpia del contenedor ({@code docker.sock} / CLI {@code docker stop})
     * - Entorno Nativo / Bare-metal:
     *   1) Recurso/endpoint administrado localmente (si existe)
     *   2) Endpoint REST {@code POST /api/v1/cluster/shutdown}
     *   3) Trama Raft {@code TYPE_NODE_STOPPING} con payload {@code LIFECYCLE_SHUTDOWN:<nodeId>}
     *   4) {@link ProcessHandle} del proceso JVM del nodo objetivo (Java 25), excluyendo siempre el proceso actual.
     */
    public ShutdownOutcome shutdownNode(ServerNodeInfo node) {
        if (node == null) {
            return new ShutdownOutcome(false, false, "NONE", "Nodo nulo o inexistente", 0, detectExecutionEnvironment(), "");
        }
        long startNs = System.nanoTime();
        String nodeId = node.getId().trim();
        String key = nodeId.toLowerCase();
        String host = node.getHost() != null ? node.getHost().trim() : "127.0.0.1";
        int port = node.getPort();
        List<String> mechanisms = new ArrayList<>();

        boolean dockerEnv = false;
        String envLabel = "NATIVE";
        String containerName = "";
        try {
            dockerEnv = dockerController.isDockerEnvironment();
            envLabel = dockerEnv ? "DOCKER" : "NATIVE";
            Optional<String> containerOpt = dockerEnv ? dockerController.findRunningContainer(node) : Optional.empty();
            containerName = containerOpt.orElse("");
        } catch (Throwable ignored) {
            dockerEnv = false;
            envLabel = "NATIVE";
            containerName = "";
        }

        // 1. Cerrar endpoint administrado si existe (e.g. instancia embebida en el mismo JVM o nodo gestionado)
        AutoCloseable endpoint = managedEndpoints.remove(key);
        if (endpoint != null) {
            try {
                endpoint.close();
                mechanisms.add("MANAGED_ENDPOINT_CLOSE");
            } catch (Exception ignored) {}
        }

        // 2. Estrategia dual Docker Compose vs Proceso nativo JVM / Remoto:
        // Si existe un contenedor EN EJECUCIÓN que corresponde exactamente a este nodo,
        // `docker stop` envía SIGTERM limpio (disparando el shutdown hook + broadcastNodeStopping/failover)
        // y evita que `restart: unless-stopped` lo reinicie.
        boolean dockerStopped = false;
        boolean portClosedAfterDocker = false;
        if (!containerName.isEmpty()) {
            try {
                if (dockerController.stopContainer(containerName, 8)) {
                    dockerStopped = true;
                    mechanisms.add("DOCKER_STOP[" + containerName + "]");
                    portClosedAfterDocker = waitForPortClosed(host, port, 1200);
                }
            } catch (Throwable ignored) {}
        }

        // 3. Paridad con JettraStoreDriver / JettraStoreShell:
        // Si no se detuvo vía Docker O el puerto TCP del nodo sigue abierto, enviar trama Raft
        // TYPE_NODE_STOPPING (LIFECYCLE_SHUTDOWN:<nodeId>) y respaldo REST autenticado /api/v1/cluster/shutdown.
        if (!dockerStopped || !portClosedAfterDocker) {
            boolean raftSent = port > 0 && tryRaftShutdown(nodeId, host, port);
            if (raftSent) {
                mechanisms.add("RAFT_NODE_STOPPING");
            }
            if (!raftSent || !waitForPortClosed(host, port, 450)) {
                if (tryRestShutdown(node, host, port)) {
                    mechanisms.add("REST_SHUTDOWN");
                }
            }
            // Esperar a que el shutdown ordenado (Raft/REST) cierre el puerto antes de recurrir a ProcessHandle
            if (!waitForPortClosed(host, port, 800)) {
                if (tryProcessHandleTerminate(nodeId, host, port)) {
                    mechanisms.add("PROCESS_HANDLE_TERMINATE");
                }
            }
        }

        // 4. Confirmar cierre real del puerto TCP
        boolean portClosed = portClosedAfterDocker || waitForPortClosed(host, port, dockerStopped ? 1200 : 900);
        markStopped(nodeId);

        node.setOnline(false);
        node.setLatencyMs(0.0f);
        node.setRaftState("DISCONNECTED");
        node.setLastError(!containerName.isEmpty()
            ? "Contenedor Docker '" + containerName + "' detenido mediante LifecycleManager (OFFLINE)"
            : "Nodo detenido mediante LifecycleManager (OFFLINE)");
        node.setLastCheckedEpochMs(System.currentTimeMillis());

        long elapsedMs = Math.max(1L, (System.nanoTime() - startNs) / 1_000_000L);
        String mechSummary = mechanisms.isEmpty() ? "LIFECYCLE_MARK_STOPPED" : String.join("+", mechanisms);
        String msg = portClosed
            ? (!containerName.isEmpty()
                ? "Contenedor " + containerName + " (" + nodeId + ") detenido limpiamente (" + mechSummary + ")"
                : "Nodo " + nodeId + " detenido y desconectado de la red (" + mechSummary + ")")
            : "Orden de apagado enviada a " + nodeId + " (" + mechSummary + "); estado forzado a OFFLINE";

        return new ShutdownOutcome(true, portClosed, mechSummary, msg, elapsedMs, envLabel, containerName);
    }

    /**
     * Limpia el bloqueo lógico de parada, reactiva el contenedor Docker si aplica
     * y sondea nuevamente si el nodo volvió a estar disponible.
     */
    public StartOutcome startNode(ServerNodeInfo node, JettraStorePlugin plugin) {
        if (node == null) {
            return new StartOutcome(false, false, "NONE", "Nodo nulo o inexistente");
        }
        String nodeId = node.getId().trim();
        clearStopped(nodeId);

        String mechanism = "HEALTHCHECK_PROBE";
        try {
            if (dockerController.isDockerEnvironment()) {
                Optional<String> containerOpt = dockerController.findContainer(node);
                if (containerOpt.isPresent()) {
                    String containerName = containerOpt.get();
                    if (!isTcpPortOpen(node.getHost(), node.getPort(), 120) && dockerController.startContainer(containerName)) {
                        mechanism = "DOCKER_START[" + containerName + "]";
                        long waitMs = Math.max(50L, Long.getLong("jettra.node.shutdown.wait.ms", 1500L));
                        long deadline = System.currentTimeMillis() + waitMs;
                        while (System.currentTimeMillis() < deadline && !isTcpPortOpen(node.getHost(), node.getPort(), 80)) {
                            try { Thread.sleep(20); } catch (InterruptedException ie) {
                                Thread.currentThread().interrupt();
                                break;
                            }
                        }
                    }
                }
            }
        } catch (Throwable ignored) {}

        boolean reachable = plugin != null && plugin.checkNodeRealReachability(node, 800);
        if (!reachable && (node.getLastError() == null || node.getLastError().contains("LifecycleManager"))) {
            // Si el nodo es puramente simulado (sin daemon real levantado externamente)
            node.setOnline(false);
            return new StartOutcome(true, false, mechanism,
                "Nodo " + nodeId + " habilitado en el clúster; esperando conexión de servicio en " + node.getHost() + ":" + node.getPort());
        }
        return new StartOutcome(true, reachable, mechanism,
            reachable
                ? "Nodo " + nodeId + " reconectado y ONLINE (" + String.format("%.2f ms", node.getLatencyMs()) + ")"
                : "Nodo " + nodeId + " habilitado pero inaccesible (" + node.getLastError() + ")");
    }

    private boolean tryRaftShutdown(String nodeId, String host, int port) {
        if (host.isBlank() || port <= 0 || port > 65535) return false;
        try {
            return JettraStorePlugin.getInstance().getDriverClient().sendLifecycleShutdownFrame(nodeId, host, port);
        } catch (Exception ignored) {
            return false;
        }
    }

    private boolean tryRestShutdown(ServerNodeInfo node, String host, int nodePort) {
        if (host.isBlank() || nodePort <= 0) return false;
        List<Integer> candidatePorts = new ArrayList<>();
        if (node.getRestPort() > 0) candidatePorts.add(node.getRestPort());
        Integer hint = restPortHints.get(node.getId().trim().toLowerCase());
        if (hint != null && hint > 0 && !candidatePorts.contains(hint)) candidatePorts.add(hint);
        if (nodePort >= 50001 && nodePort <= 50099) {
            int mapped = 60000 + (nodePort - 50000); // 50001->60001, 50004->60004, ...
            if (!candidatePorts.contains(mapped)) candidatePorts.add(mapped);
            if (!candidatePorts.contains(60001)) candidatePorts.add(60001);
        } else if (nodePort >= 9091 && nodePort <= 9099) {
            int mapped = nodePort - 1010; // 9091->8081, 9092->8082, 9093->8083
            if (!candidatePorts.contains(mapped)) candidatePorts.add(mapped);
        }
        if (host.toLowerCase(Locale.ROOT).startsWith("jettra-") && !candidatePorts.contains(60001)) {
            candidatePorts.add(60001);
        }
        if (!candidatePorts.contains(nodePort)) candidatePorts.add(nodePort);

        for (int candidate : candidatePorts) {
            if (candidate <= 0 || candidate > 65535) continue;
            // Evitar enviarse shutdown al propio servidor web de JettraStoreExplorer
            if (candidate == JettraStorePlugin.getInstance().getServerPort() && isLocalHost(host)) {
                continue;
            }
            if (!isTcpPortOpen(host, candidate, 250)) continue;
            try {
                String baseUrl = "http://" + host + ":" + candidate;
                String token = acquireJwtToken(baseUrl);
                HttpRequest.Builder builder = HttpRequest.newBuilder()
                    .uri(URI.create(baseUrl + "/api/v1/cluster/shutdown"))
                    .timeout(Duration.ofMillis(700))
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString("{\"nodeId\":\"" + node.getId() + "\"}"));
                if (token != null && !token.isBlank()) {
                    builder.header("Authorization", "Bearer " + token);
                }
                HttpResponse<String> resp = httpClient.send(builder.build(), HttpResponse.BodyHandlers.ofString());
                if (resp.statusCode() >= 200 && resp.statusCode() < 300) {
                    return true;
                }
            } catch (Exception ignored) {}
        }
        return false;
    }

    private String acquireJwtToken(String baseUrl) {
        String user = firstNonBlank(
                System.getProperty("jettra.admin.username"),
                System.getenv("JETTRA_ADMIN_USERNAME"),
                "admin");
        String pass = firstNonBlank(
                System.getProperty("jettra.admin.password"),
                System.getenv("JETTRA_ADMIN_PASSWORD"),
                "admin-jettra");
        String body = "{\"username\":\"" + escapeJson(user) + "\",\"password\":\"" + escapeJson(pass) + "\"}";
        try {
            HttpRequest authReq = HttpRequest.newBuilder()
                .uri(URI.create(baseUrl + "/api/v1/auth/login"))
                .timeout(Duration.ofMillis(600))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
            HttpResponse<String> authResp = httpClient.send(authReq, HttpResponse.BodyHandlers.ofString());
            if (authResp.statusCode() == 200 && authResp.body() != null) {
                Matcher m = Pattern.compile("\"token\"\\s*:\\s*\"([^\"]+)\"").matcher(authResp.body());
                if (m.find()) {
                    return m.group(1);
                }
            }
        } catch (Exception ignored) {}
        return null;
    }

    private static String firstNonBlank(String... values) {
        for (String v : values) {
            if (v != null && !v.isBlank()) return v.trim();
        }
        return "";
    }

    private static String escapeJson(String s) {
        if (s == null) return "";
        return s.replace("\\", "\\\\").replace("\"", "\\\"");
    }

    private boolean tryProcessHandleTerminate(String nodeId, String host, int port) {
        if (!isLocalHost(host)) return false;
        long selfPid = ProcessHandle.current().pid();
        String key = nodeId.toLowerCase();

        ProcessHandle registered = managedProcesses.remove(key);
        if (registered != null && registered.pid() != selfPid && registered.isAlive()) {
            return terminateHandle(registered);
        }

        // Búsqueda segura mediante Java 25 ProcessHandle.allProcesses(): solo procesos JettraStore específicos
        try {
            Optional<ProcessHandle> match = ProcessHandle.allProcesses()
                .filter(ph -> ph.pid() != selfPid && ph.isAlive())
                .filter(ph -> matchesTargetJettraStoreProcess(ph, nodeId, port))
                .findFirst();
            if (match.isPresent()) {
                return terminateHandle(match.get());
            }
        } catch (Exception ignored) {}
        return false;
    }

    private boolean matchesTargetJettraStoreProcess(ProcessHandle ph, String nodeId, int port) {
        String cmdLine = ph.info().commandLine().orElse("");
        if (cmdLine.isBlank()) return false;
        String lower = cmdLine.toLowerCase(Locale.ROOT);
        // Nunca terminar JettraStoreExplorer ni procesos no pertenecientes a JettraStore
        if (lower.contains("jettrastoreexplorer") || lower.contains("jettrastoreshell") || lower.contains("surefire")) {
            return false;
        }
        boolean isJettraStore = lower.contains("jettrastoreserver")
                || lower.contains("jettrastore-")
                || lower.contains("jettrastore.jar");
        if (!isJettraStore) return false;
        return lower.contains(nodeId.toLowerCase(Locale.ROOT)) || (port > 0 && lower.contains(String.valueOf(port)));
    }

    private boolean terminateHandle(ProcessHandle ph) {
        try {
            ph.destroy();
            try {
                ph.onExit().get(450, TimeUnit.MILLISECONDS);
                return !ph.isAlive();
            } catch (Exception timeout) {
                ph.destroyForcibly();
                try {
                    ph.onExit().get(450, TimeUnit.MILLISECONDS);
                } catch (Exception ignored) {}
                return !ph.isAlive();
            }
        } catch (Exception ignored) {
            return false;
        }
    }

    private boolean waitForPortClosed(String host, int port, int maxWaitMs) {
        if (host.isBlank() || port <= 0 || port > 65535) return true;
        long deadline = System.currentTimeMillis() + maxWaitMs;
        while (System.currentTimeMillis() < deadline) {
            if (!isTcpPortOpen(host, port, 120)) {
                return true;
            }
            try {
                Thread.sleep(20);
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        return !isTcpPortOpen(host, port, 120);
    }

    private boolean isTcpPortOpen(String host, int port, int timeoutMs) {
        try (Socket s = new Socket()) {
            s.connect(new InetSocketAddress(host, port), timeoutMs);
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    private boolean isLocalHost(String host) {
        if (host == null) return false;
        String h = host.trim().toLowerCase(Locale.ROOT);
        if ("127.0.0.1".equals(h) || "localhost".equals(h) || "::1".equals(h) || "0.0.0.0".equals(h)) {
            return true;
        }
        try {
            var ifaces = java.net.NetworkInterface.getNetworkInterfaces();
            while (ifaces != null && ifaces.hasMoreElements()) {
                var addrs = ifaces.nextElement().getInetAddresses();
                while (addrs.hasMoreElements()) {
                    if (h.equalsIgnoreCase(addrs.nextElement().getHostAddress())) {
                        return true;
                    }
                }
            }
        } catch (Exception ignored) {}
        return false;
    }

    /**
     * Implementación por defecto para entornos Docker / Docker Compose usando
     * el socket UNIX de Docker Engine (/var/run/docker.sock) con Java 25 {@link UnixDomainSocketAddress}
     * y respaldo por CLI {@code docker} si está disponible.
     */
    static final class DefaultDockerContainerControl implements DockerContainerControl {
        private static final Path DOCKER_ENV_FILE = Path.of("/.dockerenv");
        private static final Path DOCKER_SOCK_FILE = Path.of("/var/run/docker.sock");
        private static final Path PROC_CGROUP_FILE = Path.of("/proc/1/cgroup");

        private final ObjectMapper mapper;

        DefaultDockerContainerControl(ObjectMapper mapper) {
            this.mapper = mapper;
        }

        @Override
        public boolean isDockerEnvironment() {
            if ("true".equalsIgnoreCase(System.getenv("JETTRA_DOCKER_COMPOSE"))) {
                return true;
            }
            if (Files.exists(DOCKER_ENV_FILE) || Files.exists(DOCKER_SOCK_FILE)) {
                return true;
            }
            try {
                if (Files.isReadable(PROC_CGROUP_FILE)) {
                    String cgroup = Files.readString(PROC_CGROUP_FILE);
                    String lower = cgroup.toLowerCase(Locale.ROOT);
                    return lower.contains("docker") || lower.contains("containerd") || lower.contains("kubepods");
                }
            } catch (Exception ignored) {}
            return false;
        }

        @Override
        public Optional<String> findContainer(ServerNodeInfo node) {
            if (node == null) return Optional.empty();
            Optional<String> viaSock = findContainerViaSocket(node, true);
            if (viaSock.isPresent()) return viaSock;
            return findContainerViaCli(node, true);
        }

        @Override
        public Optional<String> findRunningContainer(ServerNodeInfo node) {
            if (node == null) return Optional.empty();
            Optional<String> viaSock = findContainerViaSocket(node, false);
            if (viaSock.isPresent()) return viaSock;
            return findContainerViaCli(node, false);
        }

        @Override
        public boolean stopContainer(String containerNameOrId, int timeoutSeconds) {
            if (containerNameOrId == null || containerNameOrId.isBlank()) return false;
            int timeout = Math.max(2, timeoutSeconds);
            String encoded = URLEncoder.encode(containerNameOrId.trim(), StandardCharsets.UTF_8);
            Map.Entry<Integer, String> sockRes = callDockerUnixSocket("POST", "/containers/" + encoded + "/stop?t=" + timeout);
            if (sockRes != null) {
                int status = sockRes.getKey();
                if (status == 204 || status == 304 || (status >= 200 && status < 300)) {
                    return true;
                }
            }
            return runDockerCli("stop", "-t", String.valueOf(timeout), containerNameOrId.trim());
        }

        @Override
        public boolean startContainer(String containerNameOrId) {
            if (containerNameOrId == null || containerNameOrId.isBlank()) return false;
            String encoded = URLEncoder.encode(containerNameOrId.trim(), StandardCharsets.UTF_8);
            Map.Entry<Integer, String> sockRes = callDockerUnixSocket("POST", "/containers/" + encoded + "/start");
            if (sockRes != null) {
                int status = sockRes.getKey();
                if (status == 204 || status == 304 || (status >= 200 && status < 300)) {
                    return true;
                }
            }
            return runDockerCli("start", containerNameOrId.trim());
        }

        private Optional<String> findContainerViaSocket(ServerNodeInfo node, boolean includeStopped) {
            String query = includeStopped ? "/containers/json?all=true" : "/containers/json?all=false";
            Map.Entry<Integer, String> res = callDockerUnixSocket("GET", query);
            if (res == null || res.getKey() != 200 || res.getValue() == null || res.getValue().isBlank()) {
                return Optional.empty();
            }
            try {
                JsonNode array = mapper.readTree(res.getValue());
                if (!array.isArray()) return Optional.empty();
                String selfHost = Optional.ofNullable(System.getenv("HOSTNAME")).orElse("").trim().toLowerCase(Locale.ROOT);
                String nodeIdLower = node.getId().trim().toLowerCase(Locale.ROOT);
                String nodeHostLower = node.getHost() != null ? node.getHost().trim().toLowerCase(Locale.ROOT) : "";
                int nodePort = node.getPort();
                int nodeRestPort = node.getRestPort() > 0 ? node.getRestPort() : (nodePort >= 50001 && nodePort <= 50009 ? 60000 + (nodePort - 50000) : (nodePort >= 9091 && nodePort <= 9099 ? nodePort - 1010 : -1));

                for (JsonNode c : array) {
                    if (!includeStopped && !"running".equalsIgnoreCase(c.path("State").asText(""))) {
                        continue;
                    }
                    String id = c.path("Id").asText("");
                    if (!selfHost.isEmpty() && id.toLowerCase(Locale.ROOT).startsWith(selfHost)) {
                        continue;
                    }
                    String primaryName = "";
                    JsonNode names = c.path("Names");
                    if (names.isArray() && !names.isEmpty()) {
                        primaryName = names.get(0).asText("").replaceFirst("^/+", "");
                    }
                    String nameLower = primaryName.toLowerCase(Locale.ROOT);
                    if (nameLower.contains("explorer") || nameLower.equals(selfHost)) {
                        continue;
                    }
                    String serviceLabel = c.path("Labels").path("com.docker.compose.service").asText("").toLowerCase(Locale.ROOT);
                    if (serviceLabel.contains("explorer")) {
                        continue;
                    }

                    if (matchesCandidateName(nameLower, serviceLabel, nodeIdLower, nodeHostLower)) {
                        // Si el nodo apunta a un puerto específico distinto del estándar, verificar Env/Ports
                        // para no confundir un nodo bare-metal en puerto efímero con un contenedor distinto.
                        if (nodePort > 0 && (nodePort < 50001 || nodePort > 50099) && !matchesContainerEnvViaSocket(id, nodeIdLower, nodePort, nodeRestPort)) {
                            continue;
                        }
                        return Optional.of(!primaryName.isEmpty() ? primaryName : id);
                    }

                    // Coincidencia por puerto publicado o variables de entorno (network_mode: host) en contenedores jettra
                    String imageLower = c.path("Image").asText("").toLowerCase(Locale.ROOT);
                    if (nameLower.contains("jettra") || imageLower.contains("jettra") || serviceLabel.contains("jettra")) {
                        JsonNode ports = c.path("Ports");
                        if (ports.isArray()) {
                            for (JsonNode p : ports) {
                                int pubPort = p.path("PublicPort").asInt(-1);
                                if (pubPort > 0 && (pubPort == nodePort || (nodeRestPort > 0 && pubPort == nodeRestPort))) {
                                    return Optional.of(!primaryName.isEmpty() ? primaryName : id);
                                }
                            }
                        }
                        if (matchesContainerEnvViaSocket(id, nodeIdLower, nodePort, nodeRestPort)) {
                            return Optional.of(!primaryName.isEmpty() ? primaryName : id);
                        }
                    }
                }
            } catch (Exception ignored) {}
            return Optional.empty();
        }

        private boolean matchesContainerEnvViaSocket(String containerId, String nodeIdLower, int nodePort, int nodeRestPort) {
            if (containerId == null || containerId.isBlank()) return false;
            try {
                Map.Entry<Integer, String> res = callDockerUnixSocket("GET", "/containers/" + URLEncoder.encode(containerId, StandardCharsets.UTF_8) + "/json");
                if (res == null || res.getKey() != 200 || res.getValue() == null) return false;
                JsonNode root = mapper.readTree(res.getValue());
                JsonNode envArr = root.path("Config").path("Env");
                if (!envArr.isArray()) return false;
                String envNodeId = "";
                int envGrpc = -1;
                int envRest = -1;
                for (JsonNode e : envArr) {
                    String kv = e.asText("");
                    int eq = kv.indexOf('=');
                    if (eq <= 0) continue;
                    String k = kv.substring(0, eq).trim();
                    String v = kv.substring(eq + 1).trim();
                    if ("CLUSTER_NODE_ID".equals(k) || "JETTRA_NODE_ID".equals(k)) {
                        if (!v.isEmpty()) envNodeId = v.toLowerCase(Locale.ROOT);
                    } else if ("CLUSTER_NODE_GRPC_PORT".equals(k) || "JETTRA_GRPC_PORT".equals(k)) {
                        try { envGrpc = Integer.parseInt(v); } catch (NumberFormatException ignored) {}
                    } else if ("CLUSTER_NODE_REST_PORT".equals(k) || "JETTRA_REST_PORT".equals(k)) {
                        try { envRest = Integer.parseInt(v); } catch (NumberFormatException ignored) {}
                    }
                }
                if (!nodeIdLower.isEmpty() && nodeIdLower.equals(envNodeId)) {
                    return true;
                }
                if (nodePort > 0 && envGrpc == nodePort) {
                    return true;
                }
                if (nodeRestPort > 0 && envRest == nodeRestPort) {
                    return true;
                }
            } catch (Exception ignored) {}
            return false;
        }

        private Optional<String> findContainerViaCli(ServerNodeInfo node, boolean includeStopped) {
            for (String dockerBin : resolveDockerBinaries()) {
                Optional<String> found = findContainerViaCliWithBin(dockerBin, node, includeStopped);
                if (found.isPresent()) return found;
            }
            return Optional.empty();
        }

        private Optional<String> findContainerViaCliWithBin(String dockerBin, ServerNodeInfo node, boolean includeStopped) {
            try {
                List<String> cmd = new ArrayList<>();
                cmd.add(dockerBin);
                cmd.add("ps");
                if (includeStopped) {
                    cmd.add("-a");
                }
                cmd.add("--format");
                cmd.add("{{.Names}}|{{.Ports}}|{{.Label \"com.docker.compose.service\"}}");
                ProcessBuilder pb = new ProcessBuilder(cmd);
                pb.redirectErrorStream(true);
                Process proc = pb.start();
                boolean finished = proc.waitFor(1500, TimeUnit.MILLISECONDS);
                if (!finished) {
                    proc.destroyForcibly();
                    return Optional.empty();
                }
                if (proc.exitValue() != 0) return Optional.empty();

                String out = new String(proc.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
                String nodeIdLower = node.getId().trim().toLowerCase(Locale.ROOT);
                String nodeHostLower = node.getHost() != null ? node.getHost().trim().toLowerCase(Locale.ROOT) : "";
                String selfHost = Optional.ofNullable(System.getenv("HOSTNAME")).orElse("").trim().toLowerCase(Locale.ROOT);

                for (String line : out.split("\\R")) {
                    if (line.isBlank()) continue;
                    String[] parts = line.split("\\|", -1);
                    String name = parts[0].trim();
                    String portsStr = parts.length > 1 ? parts[1] : "";
                    String serviceLabel = parts.length > 2 ? parts[2].trim().toLowerCase(Locale.ROOT) : "";
                    String nameLower = name.toLowerCase(Locale.ROOT);
                    if (nameLower.contains("explorer") || serviceLabel.contains("explorer") || (!selfHost.isEmpty() && nameLower.equals(selfHost))) {
                        continue;
                    }
                    if (matchesCandidateName(nameLower, serviceLabel, nodeIdLower, nodeHostLower)) {
                        return Optional.of(name);
                    }
                    if ((nameLower.contains("jettra") || serviceLabel.contains("jettra")) && node.getPort() > 0 && portsStr.contains(":" + node.getPort() + "->")) {
                        return Optional.of(name);
                    }
                }
            } catch (Exception ignored) {}
            return Optional.empty();
        }

        private List<String> resolveDockerBinaries() {
            List<String> bins = new ArrayList<>();
            bins.add("docker");
            Path snapDocker = Path.of("/snap/bin/docker");
            if (Files.isExecutable(snapDocker)) {
                bins.add(snapDocker.toString());
            }
            return bins;
        }

        private boolean matchesCandidateName(String nameLower, String serviceLabel, String nodeIdLower, String nodeHostLower) {
            if (nodeIdLower.isEmpty()) return false;
            String prefixed = "jettra-" + nodeIdLower;
            String hubPrefixed = "jettra-hub-" + nodeIdLower;
            if (nameLower.equals(prefixed) || nameLower.equals(hubPrefixed) || nameLower.equals(nodeIdLower)
                    || serviceLabel.equals(prefixed) || serviceLabel.equals(hubPrefixed) || serviceLabel.equals(nodeIdLower)) {
                return true;
            }
            if ((nameLower.contains("jettra") && nameLower.endsWith("-" + nodeIdLower))
                    || (serviceLabel.contains("jettra") && serviceLabel.endsWith("-" + nodeIdLower))) {
                return true;
            }
            if ("node-01".equals(nodeIdLower) && ("jettrastore".equals(nameLower) || "jettrastore".equals(serviceLabel))) {
                return true;
            }
            if (!nodeHostLower.isEmpty() && !nodeHostLower.equals("127.0.0.1") && !nodeHostLower.equals("localhost")) {
                return nameLower.equals(nodeHostLower) || serviceLabel.equals(nodeHostLower);
            }
            return false;
        }

        private boolean runDockerCli(String... args) {
            for (String dockerBin : resolveDockerBinaries()) {
                try {
                    List<String> cmd = new ArrayList<>();
                    cmd.add(dockerBin);
                    for (String a : args) cmd.add(a);
                    ProcessBuilder pb = new ProcessBuilder(cmd);
                    pb.redirectErrorStream(true);
                    Process p = pb.start();
                    boolean ok = p.waitFor(10, TimeUnit.SECONDS);
                    if (!ok) {
                        p.destroyForcibly();
                        continue;
                    }
                    if (p.exitValue() == 0) {
                        return true;
                    }
                } catch (Exception ignored) {}
            }
            return false;
        }

        private Map.Entry<Integer, String> callDockerUnixSocket(String method, String path) {
            if (!Files.exists(DOCKER_SOCK_FILE)) return null;
            try (SocketChannel channel = SocketChannel.open(StandardProtocolFamily.UNIX)) {
                channel.connect(UnixDomainSocketAddress.of(DOCKER_SOCK_FILE));
                String req = method + " " + path + " HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
                ByteBuffer writeBuf = ByteBuffer.wrap(req.getBytes(StandardCharsets.US_ASCII));
                while (writeBuf.hasRemaining()) {
                    channel.write(writeBuf);
                }

                ByteArrayOutputStream raw = new ByteArrayOutputStream();
                ByteBuffer readBuf = ByteBuffer.allocate(4096);
                while (channel.read(readBuf) != -1) {
                    readBuf.flip();
                    raw.write(readBuf.array(), 0, readBuf.limit());
                    readBuf.clear();
                }

                String responseStr = raw.toString(StandardCharsets.UTF_8);
                int headerEnd = responseStr.indexOf("\r\n\r\n");
                if (headerEnd < 0) return null;

                String headerBlock = responseStr.substring(0, headerEnd);
                String rawBody = responseStr.substring(headerEnd + 4);
                String[] headerLines = headerBlock.split("\r\n");
                if (headerLines.length == 0) return null;
                String[] statusParts = headerLines[0].split(" ");
                int status = statusParts.length >= 2 ? Integer.parseInt(statusParts[1].trim()) : 0;

                boolean chunked = headerBlock.toLowerCase(Locale.ROOT).contains("transfer-encoding: chunked");
                String decodedBody = chunked ? decodeChunkedBody(rawBody) : rawBody;
                return Map.entry(status, decodedBody);
            } catch (Throwable ignored) {
                return null;
            }
        }

        private String decodeChunkedBody(String chunked) {
            StringBuilder out = new StringBuilder();
            int idx = 0;
            while (idx < chunked.length()) {
                int crlf = chunked.indexOf("\r\n", idx);
                if (crlf < 0) break;
                String hexLen = chunked.substring(idx, crlf).trim();
                int semi = hexLen.indexOf(';');
                if (semi >= 0) hexLen = hexLen.substring(0, semi);
                int len;
                try {
                    len = Integer.parseInt(hexLen, 16);
                } catch (NumberFormatException nfe) {
                    break;
                }
                if (len == 0) break;
                int start = crlf + 2;
                int end = Math.min(chunked.length(), start + len);
                out.append(chunked, start, end);
                idx = end + 2;
            }
            return out.toString();
        }
    }
}
