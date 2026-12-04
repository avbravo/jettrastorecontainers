package io.jettra.store.security;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

public final class JettraSecurityManager {
    public static final String DEFAULT_ADMIN_USER = "admin";
    public static final String DEFAULT_ADMIN_PASS = "admin-jettra";
    public static final String ROLE_SUPER_ADMIN = "SUPER_ADMIN";
    public static final String ROLE_DB_ADMIN = "DB_ADMIN";
    public static final String ROLE_DEVELOPER = "DEVELOPER";
    public static final String ROLE_READ_ONLY = "READ_ONLY";

    public static final String DB_ROLE_OWNER = "DB_OWNER";
    public static final String DB_ROLE_READ_WRITE = "READ_WRITE";
    public static final String DB_ROLE_READ_ONLY = "READ_ONLY";

    private final Map<String, UserAccount> users = new ConcurrentHashMap<>();
    private final String secretKey = "jettra-store-secret-master-encryption-key-2026";
    private final AtomicLong usersVersion = new AtomicLong(1L);
    private volatile Path storageFile;

    public record UserAccount(String username, String passwordHash, String role, Map<String, String> databaseRoles, boolean immutable) {}

    public JettraSecurityManager() {
        // Inicialización obligatoria del superusuario por defecto con máxima prioridad
        Map<String, String> adminDbRoles = new ConcurrentHashMap<>();
        adminDbRoles.put("*", DB_ROLE_OWNER);
        users.put(DEFAULT_ADMIN_USER, new UserAccount(
            DEFAULT_ADMIN_USER, 
            hashPassword(DEFAULT_ADMIN_PASS), 
            ROLE_SUPER_ADMIN, 
            adminDbRoles,
            true // Immutable: jamás puede ser alterado o revocado por usuarios secundarios
        ));
    }

    public String authenticate(String username, String password) {
        UserAccount account = users.get(username);
        if (account == null || !account.passwordHash().equals(hashPassword(password))) {
            throw new SecurityException("Invalid credentials for user: " + username);
        }
        return generateToken(account);
    }

    public Collection<UserAccount> listUsers() {
        return Collections.unmodifiableCollection(users.values());
    }

    public UserAccount getUser(String username) {
        return users.get(username);
    }

    public void createUser(String executingUserToken, String newUsername, String newPassword, String role) {
        Claims claims = validateToken(executingUserToken);
        if (!ROLE_SUPER_ADMIN.equalsIgnoreCase(claims.role()) && !ROLE_DB_ADMIN.equalsIgnoreCase(claims.role())) {
            throw new SecurityException("Insufficient permissions to create user");
        }
        if (users.containsKey(newUsername)) {
            throw new IllegalArgumentException("User already exists: " + newUsername);
        }
        users.put(newUsername, new UserAccount(newUsername, hashPassword(newPassword), role, new ConcurrentHashMap<>(), false));
        bumpVersionAndPersist();
    }

    public void dropUser(String executingUserToken, String targetUsername) {
        Claims claims = validateToken(executingUserToken);
        if (!ROLE_SUPER_ADMIN.equalsIgnoreCase(claims.role())) {
            throw new SecurityException("Only SUPER_ADMIN can drop users.");
        }
        if (DEFAULT_ADMIN_USER.equalsIgnoreCase(targetUsername)) {
            throw new SecurityException("Security violation: Superuser 'admin' cannot be dropped.");
        }
        UserAccount removed = users.remove(targetUsername);
        if (removed == null) {
            throw new NoSuchElementException("User not found: " + targetUsername);
        }
        bumpVersionAndPersist();
    }

    public void alterUserRole(String executingUserToken, String targetUsername, String newRole) {
        Claims claims = validateToken(executingUserToken);

        // Regla estricta: Ningún usuario secundario puede alterar los roles del superusuario
        if (DEFAULT_ADMIN_USER.equalsIgnoreCase(targetUsername)) {
            if (!DEFAULT_ADMIN_USER.equalsIgnoreCase(claims.username())) {
                throw new SecurityException("Security violation: Superuser privileges cannot be altered, modified, or revoked by secondary accounts.");
            }
        }

        UserAccount target = users.get(targetUsername);
        if (target == null) {
            throw new NoSuchElementException("User not found: " + targetUsername);
        }
        users.put(targetUsername, new UserAccount(targetUsername, target.passwordHash(), newRole, target.databaseRoles(), target.immutable()));
        bumpVersionAndPersist();
    }

    public void alterUserPassword(String executingUserToken, String targetUsername, String newPassword) {
        Claims claims = validateToken(executingUserToken);
        if (!ROLE_SUPER_ADMIN.equalsIgnoreCase(claims.role()) && !claims.username().equalsIgnoreCase(targetUsername)) {
            throw new SecurityException("Insufficient permissions to change password for user: " + targetUsername);
        }
        UserAccount target = users.get(targetUsername);
        if (target == null) {
            throw new NoSuchElementException("User not found: " + targetUsername);
        }
        users.put(targetUsername, new UserAccount(targetUsername, hashPassword(newPassword), target.role(), target.databaseRoles(), target.immutable()));
        bumpVersionAndPersist();
    }

    public void grantDatabaseRole(String executingUserToken, String targetUsername, String databaseName, String dbRole) {
        Claims claims = validateToken(executingUserToken);
        if (!ROLE_SUPER_ADMIN.equalsIgnoreCase(claims.role()) && !ROLE_DB_ADMIN.equalsIgnoreCase(claims.role())) {
            throw new SecurityException("Insufficient permissions to grant database roles.");
        }
        UserAccount target = users.get(targetUsername);
        if (target == null) {
            throw new NoSuchElementException("User not found: " + targetUsername);
        }
        target.databaseRoles().put(databaseName, dbRole);
        bumpVersionAndPersist();
    }

    public void revokeDatabaseRole(String executingUserToken, String targetUsername, String databaseName) {
        Claims claims = validateToken(executingUserToken);
        if (!ROLE_SUPER_ADMIN.equalsIgnoreCase(claims.role()) && !ROLE_DB_ADMIN.equalsIgnoreCase(claims.role())) {
            throw new SecurityException("Insufficient permissions to revoke database roles.");
        }
        UserAccount target = users.get(targetUsername);
        if (target == null) {
            throw new NoSuchElementException("User not found: " + targetUsername);
        }
        if (DEFAULT_ADMIN_USER.equalsIgnoreCase(targetUsername) && "*".equals(databaseName)) {
            throw new SecurityException("Cannot revoke root access from superuser.");
        }
        target.databaseRoles().remove(databaseName);
        bumpVersionAndPersist();
    }

    public boolean hasDatabaseAccess(String username, String databaseName, String action) {
        if (DEFAULT_ADMIN_USER.equalsIgnoreCase(username)) return true;
        UserAccount user = users.get(username);
        if (user == null) return false;
        if (ROLE_SUPER_ADMIN.equalsIgnoreCase(user.role())) return true;

        String assignedRole = user.databaseRoles().get(databaseName);
        if (assignedRole == null) {
            assignedRole = user.databaseRoles().get("*");
        }
        if (assignedRole == null) return false;

        String upperRole = assignedRole.toUpperCase();
        if (upperRole.contains("OWNER") || upperRole.contains("ADMIN")) return true;
        if ("WRITE".equalsIgnoreCase(action) || "INSERT".equalsIgnoreCase(action) || "UPDATE".equalsIgnoreCase(action) || "DELETE".equalsIgnoreCase(action)) {
            return upperRole.contains("WRITE");
        }
        // Acción de lectura (READ, SELECT, GET, FIND, USE)
        return true;
    }

    public void changeAdminPassword(String currentPassword, String newPassword) {
        UserAccount admin = users.get(DEFAULT_ADMIN_USER);
        if (!admin.passwordHash().equals(hashPassword(currentPassword))) {
            throw new SecurityException("Current admin password is invalid");
        }
        users.put(DEFAULT_ADMIN_USER, new UserAccount(DEFAULT_ADMIN_USER, hashPassword(newPassword), ROLE_SUPER_ADMIN, admin.databaseRoles(), true));
        bumpVersionAndPersist();
    }

    public long getUsersVersion() {
        return usersVersion.get();
    }

    public synchronized void setStorageFile(Path file) {
        this.storageFile = file;
        if (file != null && Files.exists(file)) {
            try {
                byte[] bytes = Files.readAllBytes(file);
                if (bytes.length > 0) {
                    importUsersSnapshotBytes(bytes, true);
                }
            } catch (Exception ignored) {}
        }
    }

    private void bumpVersionAndPersist() {
        usersVersion.incrementAndGet();
        saveToDisk();
    }

    public synchronized void saveToDisk() {
        Path file = this.storageFile;
        if (file == null) return;
        try {
            if (file.getParent() != null) {
                Files.createDirectories(file.getParent());
            }
            Path tmp = file.resolveSibling(file.getFileName().toString() + ".tmp");
            Files.write(tmp, exportUsersSnapshotBytes());
            Files.move(tmp, file, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException ignored) {
            try {
                Path tmp = file.resolveSibling(file.getFileName().toString() + ".tmp");
                if (Files.exists(tmp)) {
                    Files.move(tmp, file, StandardCopyOption.REPLACE_EXISTING);
                }
            } catch (IOException ignored2) {}
        }
    }

    public synchronized void upsertSyncedUser(
            String username, String passwordOrNull, String role, Map<String, String> databaseRoles) {
        if (username == null || username.isBlank()) return;
        String cleanUser = username.trim();
        UserAccount existing = users.get(cleanUser);
        String passHash = (passwordOrNull != null && !passwordOrNull.isBlank())
            ? (passwordOrNull.startsWith("sha256:") ? passwordOrNull.substring(7) : hashPassword(passwordOrNull))
            : (existing != null ? existing.passwordHash() : hashPassword(cleanUser));
        boolean imm = DEFAULT_ADMIN_USER.equalsIgnoreCase(cleanUser) || (existing != null && existing.immutable());
        String effectiveRole = DEFAULT_ADMIN_USER.equalsIgnoreCase(cleanUser)
            ? ROLE_SUPER_ADMIN
            : ((role != null && !role.isBlank()) ? role.trim().toUpperCase(Locale.ROOT)
                : (existing != null ? existing.role() : ROLE_DEVELOPER));
        Map<String, String> mergedDbRoles = new ConcurrentHashMap<>();
        if (databaseRoles != null) {
            mergedDbRoles.putAll(databaseRoles);
        }
        if (DEFAULT_ADMIN_USER.equalsIgnoreCase(cleanUser)) {
            mergedDbRoles.putIfAbsent("*", DB_ROLE_OWNER);
        }
        users.put(cleanUser, new UserAccount(cleanUser, passHash, effectiveRole, mergedDbRoles, imm));
        bumpVersionAndPersist();
    }

    public synchronized byte[] exportUsersSnapshotBytes() {
        return exportUsersJsonInternal(true).getBytes(StandardCharsets.UTF_8);
    }

    public synchronized String exportPublicUsersJson() {
        return exportUsersJsonInternal(false);
    }

    private String exportUsersJsonInternal(boolean includeHashes) {
        List<UserAccount> sorted = new ArrayList<>(users.values());
        sorted.sort(Comparator.comparing(UserAccount::username, String.CASE_INSENSITIVE_ORDER));
        StringBuilder sb = new StringBuilder();
        sb.append("{\"usersVersion\":").append(usersVersion.get()).append(",\"users\":[");
        for (int i = 0; i < sorted.size(); i++) {
            UserAccount u = sorted.get(i);
            if (i > 0) sb.append(",");
            sb.append("{")
              .append("\"username\":\"").append(escapeJson(u.username())).append("\",")
              .append("\"role\":\"").append(escapeJson(u.role())).append("\",")
              .append("\"immutable\":").append(u.immutable()).append(",");
            if (includeHashes) {
                sb.append("\"passwordHash\":\"").append(escapeJson(u.passwordHash())).append("\",");
            }
            sb.append("\"databaseRoles\":{");
            List<Map.Entry<String, String>> roles = new ArrayList<>(u.databaseRoles().entrySet());
            roles.sort(Map.Entry.comparingByKey(String.CASE_INSENSITIVE_ORDER));
            for (int r = 0; r < roles.size(); r++) {
                if (r > 0) sb.append(",");
                sb.append("\"").append(escapeJson(roles.get(r).getKey())).append("\":\"")
                  .append(escapeJson(roles.get(r).getValue())).append("\"");
            }
            sb.append("}}");
        }
        sb.append("]}");
        return sb.toString();
    }

    public synchronized boolean importUsersSnapshotBytes(byte[] jsonBytes) {
        return importUsersSnapshotBytes(jsonBytes, false);
    }

    public synchronized boolean importUsersSnapshotBytes(byte[] jsonBytes, boolean forceApply) {
        if (jsonBytes == null || jsonBytes.length == 0) return false;
        String json = new String(jsonBytes, StandardCharsets.UTF_8).trim();
        if (json.isEmpty() || !json.startsWith("{")) return false;
        try {
            @SuppressWarnings("unchecked")
            Map<String, Object> root = (Map<String, Object>) parseSimpleJsonValue(json, new int[]{0});
            if (root == null) return false;
            long incomingVer = root.get("usersVersion") instanceof Number n ? n.longValue() : 1L;
            if (!forceApply && incomingVer > 0 && incomingVer < usersVersion.get() && users.size() > 1) {
                return false;
            }
            Object rawList = root.get("users");
            if (!(rawList instanceof List<?> list)) return false;

            Map<String, UserAccount> imported = new ConcurrentHashMap<>();
            for (Object item : list) {
                if (!(item instanceof Map<?, ?> m)) continue;
                String uname = asStr(m.get("username"));
                if (uname == null || uname.isBlank()) continue;
                String role = asStr(m.get("role"));
                String hash = asStr(m.get("passwordHash"));
                boolean imm = Boolean.TRUE.equals(m.get("immutable")) || DEFAULT_ADMIN_USER.equalsIgnoreCase(uname);
                Map<String, String> dbRoles = new ConcurrentHashMap<>();
                if (m.get("databaseRoles") instanceof Map<?, ?> rm) {
                    for (Map.Entry<?, ?> e : rm.entrySet()) {
                        if (e.getKey() != null && e.getValue() != null) {
                            dbRoles.put(String.valueOf(e.getKey()), String.valueOf(e.getValue()));
                        }
                    }
                }
                if (hash == null || hash.isBlank()) {
                    UserAccount prev = users.get(uname);
                    hash = prev != null ? prev.passwordHash() : hashPassword(DEFAULT_ADMIN_USER.equalsIgnoreCase(uname) ? DEFAULT_ADMIN_PASS : uname);
                }
                if (DEFAULT_ADMIN_USER.equalsIgnoreCase(uname)) {
                    role = ROLE_SUPER_ADMIN;
                    imm = true;
                    dbRoles.putIfAbsent("*", DB_ROLE_OWNER);
                }
                imported.put(uname, new UserAccount(uname, hash, role != null && !role.isBlank() ? role : ROLE_DEVELOPER, dbRoles, imm));
            }
            if (!imported.containsKey(DEFAULT_ADMIN_USER) && users.containsKey(DEFAULT_ADMIN_USER)) {
                imported.put(DEFAULT_ADMIN_USER, users.get(DEFAULT_ADMIN_USER));
            }
            users.clear();
            users.putAll(imported);
            usersVersion.set(Math.max(usersVersion.get(), incomingVer));
            saveToDisk();
            return true;
        } catch (Exception ex) {
            return false;
        }
    }

    private static String asStr(Object o) {
        return o == null ? null : String.valueOf(o);
    }

    private static String escapeJson(String s) {
        if (s == null) return "";
        return s.replace("\\", "\\\\").replace("\"", "\\\"")
                .replace("\n", "\\n").replace("\r", "\\r").replace("\t", "\\t");
    }

    private static Object parseSimpleJsonValue(String s, int[] idx) {
        skipWs(s, idx);
        if (idx[0] >= s.length()) return null;
        char c = s.charAt(idx[0]);
        if (c == '{') {
            idx[0]++;
            Map<String, Object> map = new LinkedHashMap<>();
            skipWs(s, idx);
            while (idx[0] < s.length() && s.charAt(idx[0]) != '}') {
                String key = readJsonString(s, idx);
                skipWs(s, idx);
                if (idx[0] < s.length() && s.charAt(idx[0]) == ':') idx[0]++;
                Object val = parseSimpleJsonValue(s, idx);
                if (key != null) map.put(key, val);
                skipWs(s, idx);
                if (idx[0] < s.length() && s.charAt(idx[0]) == ',') idx[0]++;
                skipWs(s, idx);
            }
            if (idx[0] < s.length() && s.charAt(idx[0]) == '}') idx[0]++;
            return map;
        } else if (c == '[') {
            idx[0]++;
            List<Object> list = new ArrayList<>();
            skipWs(s, idx);
            while (idx[0] < s.length() && s.charAt(idx[0]) != ']') {
                list.add(parseSimpleJsonValue(s, idx));
                skipWs(s, idx);
                if (idx[0] < s.length() && s.charAt(idx[0]) == ',') idx[0]++;
                skipWs(s, idx);
            }
            if (idx[0] < s.length() && s.charAt(idx[0]) == ']') idx[0]++;
            return list;
        } else if (c == '"') {
            return readJsonString(s, idx);
        } else if (c == 't' && s.startsWith("true", idx[0])) {
            idx[0] += 4;
            return Boolean.TRUE;
        } else if (c == 'f' && s.startsWith("false", idx[0])) {
            idx[0] += 5;
            return Boolean.FALSE;
        } else if (c == 'n' && s.startsWith("null", idx[0])) {
            idx[0] += 4;
            return null;
        } else {
            int start = idx[0];
            while (idx[0] < s.length() && "0123456789.-+eE".indexOf(s.charAt(idx[0])) >= 0) {
                idx[0]++;
            }
            String numStr = s.substring(start, idx[0]);
            if (numStr.contains(".") || numStr.contains("e") || numStr.contains("E")) {
                return Double.parseDouble(numStr);
            }
            return Long.parseLong(numStr);
        }
    }

    private static void skipWs(String s, int[] idx) {
        while (idx[0] < s.length() && Character.isWhitespace(s.charAt(idx[0]))) idx[0]++;
    }

    private static String readJsonString(String s, int[] idx) {
        skipWs(s, idx);
        if (idx[0] >= s.length() || s.charAt(idx[0]) != '"') return null;
        idx[0]++;
        StringBuilder sb = new StringBuilder();
        while (idx[0] < s.length()) {
            char c = s.charAt(idx[0]++);
            if (c == '"') return sb.toString();
            if (c == '\\' && idx[0] < s.length()) {
                char esc = s.charAt(idx[0]++);
                switch (esc) {
                    case '"' -> sb.append('"');
                    case '\\' -> sb.append('\\');
                    case 'n' -> sb.append('\n');
                    case 'r' -> sb.append('\r');
                    case 't' -> sb.append('\t');
                    default -> sb.append(esc);
                }
            } else {
                sb.append(c);
            }
        }
        return sb.toString();
    }

    public Claims validateToken(String token) {
        if (token == null || !token.startsWith("JettraJWT.")) {
            throw new SecurityException("Malformed or missing JettraJWT token");
        }
        try {
            String[] parts = token.split("\\.");
            String payloadJson = new String(Base64.getUrlDecoder().decode(parts[1]), StandardCharsets.UTF_8);
            // Formato payload: username|role|expiry
            String[] data = payloadJson.split("\\|");
            String user = data[0];
            String role = data[1];
            long exp = Long.parseLong(data[2]);
            if (Instant.now().getEpochSecond() > exp) {
                throw new SecurityException("JettraJWT token expired");
            }
            return new Claims(user, role, exp);
        } catch (Exception e) {
            throw new SecurityException("Invalid token signature or payload", e);
        }
    }

    private String generateToken(UserAccount user) {
        long exp = Instant.now().plusSeconds(86400).getEpochSecond();
        String payload = user.username() + "|" + user.role() + "|" + exp;
        String b64Payload = Base64.getUrlEncoder().withoutPadding().encodeToString(payload.getBytes(StandardCharsets.UTF_8));
        String signature = hashPassword(b64Payload + secretKey);
        return "JettraJWT." + b64Payload + "." + signature;
    }

    private String hashPassword(String pass) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] digest = md.digest(pass.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException e) {
            throw new RuntimeException(e);
        }
    }

    public record Claims(String username, String role, long expiration) {}
}
