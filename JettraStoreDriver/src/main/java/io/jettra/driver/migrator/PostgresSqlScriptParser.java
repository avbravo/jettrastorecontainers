package io.jettra.driver.migrator;

import java.math.BigDecimal;
import java.util.*;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Analizador sintáctico de scripts SQL de PostgreSQL (.sql / pg_dump).
 * Extrae bases de datos, esquemas, tablas, columnas, llaves primarias,
 * secuencias autoincrementales, índices y datos (INSERT INTO / COPY FROM stdin)
 * para su análisis y migración directa a JettraStore.
 */
public class PostgresSqlScriptParser {

    public record ParsedSqlScript(
            PostgresIntrospectionResult introspection,
            Map<String, List<Map<String, Object>>> tableRows
    ) {}

    private static final Pattern CREATE_DB_PATTERN = Pattern.compile(
            "^CREATE\\s+DATABASE\\s+(?:IF\\s+NOT\\s+EXISTS\\s+)?([^\s;(]+)",
            Pattern.CASE_INSENSITIVE);
    private static final Pattern USE_DB_PATTERN = Pattern.compile(
            "^USE\\s+([^\s;(]+)",
            Pattern.CASE_INSENSITIVE);
    private static final Pattern CREATE_SCHEMA_PATTERN = Pattern.compile(
            "^CREATE\\s+SCHEMA\\s+(?:IF\\s+NOT\\s+EXISTS\\s+)?([^\s;(]+)",
            Pattern.CASE_INSENSITIVE);
    private static final Pattern CREATE_TABLE_PATTERN = Pattern.compile(
            "^CREATE\\s+(?:UNLOGGED\\s+|TEMP(?:ORARY)?\\s+)?TABLE\\s+(?:IF\\s+NOT\\s+EXISTS\\s+)?([^\s(]+)\\s*\\((.*)\\)\\s*$",
            Pattern.CASE_INSENSITIVE | Pattern.DOTALL);
    private static final Pattern CREATE_INDEX_PATTERN = Pattern.compile(
            "^CREATE\\s+(UNIQUE\\s+)?INDEX\\s+(?:CONCURRENTLY\\s+)?(?:IF\\s+NOT\\s+EXISTS\\s+)?([^\s]+)\\s+ON\\s+(?:ONLY\\s+)?([^\s(]+)\\s*(?:USING\\s+[a-zA-Z0-9_]+\\s*)?\\(([^)]+)\\)",
            Pattern.CASE_INSENSITIVE | Pattern.DOTALL);
    private static final Pattern ALTER_TABLE_PK_PATTERN = Pattern.compile(
            "^ALTER\\s+TABLE\\s+(?:ONLY\\s+)?([^\s]+)\\s+ADD\\s+(?:CONSTRAINT\\s+([^\s]+)\\s+)?PRIMARY\\s+KEY\\s*\\(([^)]+)\\)",
            Pattern.CASE_INSENSITIVE | Pattern.DOTALL);
    private static final Pattern ALTER_TABLE_UNIQUE_PATTERN = Pattern.compile(
            "^ALTER\\s+TABLE\\s+(?:ONLY\\s+)?([^\s]+)\\s+ADD\\s+(?:CONSTRAINT\\s+([^\s]+)\\s+)?UNIQUE\\s*\\(([^)]+)\\)",
            Pattern.CASE_INSENSITIVE | Pattern.DOTALL);
    private static final Pattern ALTER_COLUMN_DEFAULT_PATTERN = Pattern.compile(
            "^ALTER\\s+TABLE\\s+(?:ONLY\\s+)?([^\s]+)\\s+ALTER\\s+COLUMN\\s+([^\s]+)\\s+SET\\s+DEFAULT\\s+(.+)$",
            Pattern.CASE_INSENSITIVE | Pattern.DOTALL);
    private static final Pattern ALTER_COLUMN_NOT_NULL_PATTERN = Pattern.compile(
            "^ALTER\\s+TABLE\\s+(?:ONLY\\s+)?([^\s]+)\\s+ALTER\\s+COLUMN\\s+([^\s]+)\\s+SET\\s+NOT\\s+NULL",
            Pattern.CASE_INSENSITIVE);
    private static final Pattern INSERT_PATTERN = Pattern.compile(
            "^INSERT\\s+INTO\\s+([^\s(]+)\\s*(?:\\(([^)]+)\\))?\\s*VALUES\\s*(.+)$",
            Pattern.CASE_INSENSITIVE | Pattern.DOTALL);
    private static final Pattern COPY_HEADER_PATTERN = Pattern.compile(
            "^COPY\\s+([^\s(]+)\\s*(?:\\(([^)]+)\\))?\\s+FROM\\s+stdin\\s*;?$",
            Pattern.CASE_INSENSITIVE);

    public ParsedSqlScript parse(String sqlScript, PostgresConnectionConfig config) {
        long start = System.currentTimeMillis();
        PostgresIntrospectionResult result = new PostgresIntrospectionResult();
        result.setHost(config != null ? config.getHost() : "sql-script");
        result.setPort(config != null ? config.getPort() : 5432);
        String defaultDb = (config != null && config.getTargetDatabase() != null && !config.getTargetDatabase().isBlank())
                ? config.getTargetDatabase()
                : (config != null && config.getDatabase() != null && !config.getDatabase().isBlank() ? config.getDatabase() : "migrated_db");
        String defaultSchema = (config != null && config.getSchema() != null && !config.getSchema().isBlank())
                ? config.getSchema() : "public";
        result.setDatabase(defaultDb);
        result.setSchema(defaultSchema);

        Map<String, List<Map<String, Object>>> tableRows = new LinkedHashMap<>();

        if (sqlScript == null || sqlScript.isBlank()) {
            result.setSuccess(false);
            result.setErrorMessage("El script SQL proporcionado está vacío.");
            result.setAnalysisTimeMs(System.currentTimeMillis() - start);
            return new ParsedSqlScript(result, tableRows);
        }

        Map<String, PostgresTableMeta> tablesByKey = new LinkedHashMap<>();
        Set<String> schemas = new LinkedHashSet<>();
        schemas.add(defaultSchema);
        List<String> databases = new ArrayList<>();

        List<CopyBlock> copyBlocks = new ArrayList<>();
        List<String> sqlStatements = extractStatementsAndCopyBlocks(sqlScript, copyBlocks);

        for (String rawStmt : sqlStatements) {
            String stmt = rawStmt.trim();
            if (stmt.isEmpty()) continue;

            // Handle psql meta-commands like \connect dbname
            if (stmt.startsWith("\\c ") || stmt.startsWith("\\connect ")) {
                String[] parts = stmt.split("\\s+");
                if (parts.length >= 2) {
                    String db = cleanIdentifier(parts[1]);
                    if (!db.isBlank() && !databases.contains(db)) {
                        databases.add(db);
                        result.setDatabase(db);
                    }
                }
                continue;
            }
            if (stmt.startsWith("\\")) {
                continue;
            }

            Matcher dbM = CREATE_DB_PATTERN.matcher(stmt);
            if (dbM.find()) {
                String dbName = cleanIdentifier(dbM.group(1));
                if (!dbName.isBlank()) {
                    if (!databases.contains(dbName)) databases.add(dbName);
                    result.setDatabase(dbName);
                }
                continue;
            }

            Matcher useM = USE_DB_PATTERN.matcher(stmt);
            if (useM.find()) {
                String dbName = cleanIdentifier(useM.group(1));
                if (!dbName.isBlank()) {
                    if (!databases.contains(dbName)) databases.add(dbName);
                    result.setDatabase(dbName);
                }
                continue;
            }

            Matcher scM = CREATE_SCHEMA_PATTERN.matcher(stmt);
            if (scM.find()) {
                String scName = cleanIdentifier(scM.group(1));
                if (!scName.isBlank() && !"AUTHORIZATION".equalsIgnoreCase(scName)) {
                    schemas.add(scName);
                }
                continue;
            }

            Matcher tblM = CREATE_TABLE_PATTERN.matcher(stmt);
            if (tblM.find()) {
                TableRef ref = parseTableRef(tblM.group(1), defaultSchema);
                schemas.add(ref.schema());
                PostgresTableMeta tableMeta = parseCreateTableBody(ref.table(), tblM.group(2));
                tablesByKey.put(ref.table().toLowerCase(Locale.ROOT), tableMeta);
                tableRows.putIfAbsent(tableMeta.getTableName(), new ArrayList<>());
                continue;
            }

            Matcher pkM = ALTER_TABLE_PK_PATTERN.matcher(stmt);
            if (pkM.find()) {
                TableRef ref = parseTableRef(pkM.group(1), defaultSchema);
                PostgresTableMeta tbl = tablesByKey.get(ref.table().toLowerCase(Locale.ROOT));
                if (tbl != null) {
                    String constraintName = pkM.group(2) != null ? cleanIdentifier(pkM.group(2)) : ("pk_" + tbl.getTableName());
                    for (String rawCol : splitTopLevelCommas(pkM.group(3))) {
                        String colName = cleanIdentifier(rawCol);
                        markPrimaryKey(tbl, colName, constraintName);
                    }
                }
                continue;
            }

            Matcher uniqM = ALTER_TABLE_UNIQUE_PATTERN.matcher(stmt);
            if (uniqM.find()) {
                TableRef ref = parseTableRef(uniqM.group(1), defaultSchema);
                PostgresTableMeta tbl = tablesByKey.get(ref.table().toLowerCase(Locale.ROOT));
                if (tbl != null) {
                    String constraintName = uniqM.group(2) != null ? cleanIdentifier(uniqM.group(2)) : ("uq_" + tbl.getTableName());
                    for (String rawCol : splitTopLevelCommas(uniqM.group(3))) {
                        String colName = cleanIdentifier(rawCol);
                        addIndexIfAbsent(tbl, constraintName, colName, true);
                    }
                }
                continue;
            }

            Matcher defM = ALTER_COLUMN_DEFAULT_PATTERN.matcher(stmt);
            if (defM.find()) {
                TableRef ref = parseTableRef(defM.group(1), defaultSchema);
                PostgresTableMeta tbl = tablesByKey.get(ref.table().toLowerCase(Locale.ROOT));
                if (tbl != null) {
                    String colName = cleanIdentifier(defM.group(2));
                    String defVal = defM.group(3).trim();
                    for (PostgresColumnMeta col : tbl.getColumns()) {
                        if (col.getColumnName().equalsIgnoreCase(colName)) {
                            col.setDefaultValue(defVal);
                            if (defVal.toLowerCase(Locale.ROOT).contains("nextval") || defVal.toLowerCase(Locale.ROOT).contains("identity")) {
                                col.setAutoIncrement(true);
                                updateAutoIncrementIndex(tbl, col);
                            }
                        }
                    }
                }
                continue;
            }

            Matcher nnM = ALTER_COLUMN_NOT_NULL_PATTERN.matcher(stmt);
            if (nnM.find()) {
                TableRef ref = parseTableRef(nnM.group(1), defaultSchema);
                PostgresTableMeta tbl = tablesByKey.get(ref.table().toLowerCase(Locale.ROOT));
                if (tbl != null) {
                    String colName = cleanIdentifier(nnM.group(2));
                    for (PostgresColumnMeta col : tbl.getColumns()) {
                        if (col.getColumnName().equalsIgnoreCase(colName)) {
                            col.setNullable(false);
                        }
                    }
                }
                continue;
            }

            Matcher idxM = CREATE_INDEX_PATTERN.matcher(stmt);
            if (idxM.find()) {
                boolean unique = idxM.group(1) != null;
                String idxName = cleanIdentifier(idxM.group(2));
                TableRef ref = parseTableRef(idxM.group(3), defaultSchema);
                PostgresTableMeta tbl = tablesByKey.get(ref.table().toLowerCase(Locale.ROOT));
                if (tbl != null) {
                    for (String rawCol : splitTopLevelCommas(idxM.group(4))) {
                        String colName = cleanIdentifier(rawCol.replaceAll("(?i)\\s+(ASC|DESC|NULLS\\s+FIRST|NULLS\\s+LAST)$", ""));
                        addIndexIfAbsent(tbl, idxName, colName, unique);
                    }
                }
                continue;
            }

            Matcher insM = INSERT_PATTERN.matcher(stmt);
            if (insM.find()) {
                TableRef ref = parseTableRef(insM.group(1), defaultSchema);
                PostgresTableMeta tbl = tablesByKey.get(ref.table().toLowerCase(Locale.ROOT));
                if (tbl != null) {
                    List<String> targetCols = new ArrayList<>();
                    if (insM.group(2) != null && !insM.group(2).isBlank()) {
                        for (String c : splitTopLevelCommas(insM.group(2))) {
                            targetCols.add(cleanIdentifier(c));
                        }
                    } else {
                        for (PostgresColumnMeta col : tbl.getColumns()) {
                            targetCols.add(col.getColumnName());
                        }
                    }
                    List<List<String>> tuples = parseValueTuples(insM.group(3));
                    List<Map<String, Object>> rows = tableRows.computeIfAbsent(tbl.getTableName(), k -> new ArrayList<>());
                    for (List<String> tuple : tuples) {
                        Map<String, Object> row = new LinkedHashMap<>();
                        for (int i = 0; i < Math.min(targetCols.size(), tuple.size()); i++) {
                            String colName = targetCols.get(i);
                            PostgresColumnMeta colMeta = findColumn(tbl, colName);
                            Object parsedVal = parseSqlLiteral(tuple.get(i), colMeta);
                            if (parsedVal != null) {
                                row.put(colName, parsedVal);
                            }
                        }
                        if (!row.isEmpty()) {
                            rows.add(row);
                        }
                    }
                } else {
                    result.addWarning("INSERT ignorado: tabla '" + ref.table() + "' no fue definida previamente en el script.");
                }
                continue;
            }

            // Registrar sentencias DDL/DML no soportadas (ignorando configuraciones benignas de pg_dump)
            String upperStmt = stmt.toUpperCase(Locale.ROOT);
            if (!upperStmt.startsWith("SET ") && !upperStmt.startsWith("SELECT PG_CATALOG.")
                    && !upperStmt.startsWith("COMMENT ON ") && !upperStmt.startsWith("OWNER ")
                    && !upperStmt.startsWith("GRANT ") && !upperStmt.startsWith("REVOKE ")
                    && !upperStmt.startsWith("CREATE SEQUENCE") && !upperStmt.startsWith("ALTER SEQUENCE")
                    && !upperStmt.startsWith("BEGIN") && !upperStmt.startsWith("COMMIT")
                    && !upperStmt.startsWith("START TRANSACTION")) {
                String preview = stmt.length() > 65 ? stmt.substring(0, 62) + "..." : stmt;
                result.addWarning("Sentencia omitida/no soportada: " + preview.replaceAll("\\s+", " "));
            }
        }

        // Process COPY ... FROM stdin blocks
        for (CopyBlock cb : copyBlocks) {
            PostgresTableMeta tbl = tablesByKey.get(cb.tableRef().table().toLowerCase(Locale.ROOT));
            if (tbl == null) continue;
            List<String> cols = cb.columns().isEmpty()
                    ? tbl.getColumns().stream().map(PostgresColumnMeta::getColumnName).toList()
                    : cb.columns();
            List<Map<String, Object>> rows = tableRows.computeIfAbsent(tbl.getTableName(), k -> new ArrayList<>());
            for (String line : cb.dataLines()) {
                String[] parts = line.split("\t", -1);
                Map<String, Object> row = new LinkedHashMap<>();
                for (int i = 0; i < Math.min(cols.size(), parts.length); i++) {
                    String raw = parts[i];
                    if ("\\N".equals(raw)) continue;
                    String colName = cols.get(i);
                    PostgresColumnMeta colMeta = findColumn(tbl, colName);
                    Object parsedVal = parseCopyValue(unescapeCopyValue(raw), colMeta);
                    if (parsedVal != null) {
                        row.put(colName, parsedVal);
                    }
                }
                if (!row.isEmpty()) {
                    rows.add(row);
                }
            }
        }

        long totalRows = 0L;
        for (PostgresTableMeta tbl : tablesByKey.values()) {
            long rc = tableRows.getOrDefault(tbl.getTableName(), Collections.emptyList()).size();
            tbl.setRowCount(rc);
            totalRows += rc;
            result.getTables().add(tbl);
        }

        if (databases.isEmpty() && result.getDatabase() != null && !result.getDatabase().isBlank()) {
            databases.add(result.getDatabase());
        }
        result.setAvailableDatabases(databases);
        result.setAvailableSchemas(new ArrayList<>(schemas));
        result.setTotalRows(totalRows);
        result.setAnalysisTimeMs(System.currentTimeMillis() - start);

        if (result.getTables().isEmpty()) {
            result.setSuccess(false);
            result.setErrorMessage("No se detectaron sentencias CREATE TABLE válidas en el script SQL.");
        } else {
            result.setSuccess(true);
        }

        return new ParsedSqlScript(result, tableRows);
    }

    private PostgresTableMeta parseCreateTableBody(String tableName, String body) {
        PostgresTableMeta tableMeta = new PostgresTableMeta(tableName);
        List<String> items = splitTopLevelCommas(body);
        List<String> deferredPrimaryKeys = new ArrayList<>();
        List<String[]> deferredUniques = new ArrayList<>();

        for (String rawItem : items) {
            String item = rawItem.trim();
            if (item.isEmpty()) continue;

            String upper = item.toUpperCase(Locale.ROOT);
            if (upper.startsWith("CONSTRAINT ") || upper.startsWith("PRIMARY KEY")
                    || upper.startsWith("UNIQUE") || upper.startsWith("FOREIGN KEY")
                    || upper.startsWith("CHECK ") || upper.startsWith("EXCLUDE ")) {
                Matcher pkM = Pattern.compile("(?:CONSTRAINT\\s+([^\s]+)\\s+)?PRIMARY\\s+KEY\\s*\\(([^)]+)\\)", Pattern.CASE_INSENSITIVE).matcher(item);
                if (pkM.find()) {
                    for (String c : splitTopLevelCommas(pkM.group(2))) {
                        deferredPrimaryKeys.add(cleanIdentifier(c));
                    }
                }
                Matcher uqM = Pattern.compile("(?:CONSTRAINT\\s+([^\s]+)\\s+)?UNIQUE\\s*\\(([^)]+)\\)", Pattern.CASE_INSENSITIVE).matcher(item);
                if (uqM.find()) {
                    String uqName = uqM.group(1) != null ? cleanIdentifier(uqM.group(1)) : ("uq_" + tableName);
                    for (String c : splitTopLevelCommas(uqM.group(2))) {
                        deferredUniques.add(new String[]{uqName, cleanIdentifier(c)});
                    }
                }
                continue;
            }

            PostgresColumnMeta col = parseColumnDefinition(item);
            if (col != null) {
                tableMeta.getColumns().add(col);
                if (col.isPrimaryKey() || col.isAutoIncrement()) {
                    String idxName = col.isPrimaryKey() ? ("pk_" + tableName + "_" + col.getColumnName()) : ("seq_" + tableName + "_" + col.getColumnName());
                    addIndexIfAbsent(tableMeta, idxName, col.getColumnName(), true);
                }
            }
        }

        for (String pkCol : deferredPrimaryKeys) {
            markPrimaryKey(tableMeta, pkCol, "pk_" + tableName + "_" + pkCol);
        }
        for (String[] uq : deferredUniques) {
            addIndexIfAbsent(tableMeta, uq[0], uq[1], true);
        }
        return tableMeta;
    }

    private PostgresColumnMeta parseColumnDefinition(String def) {
        // Extract column name (quoted or unquoted)
        String trimmed = def.trim();
        String colName;
        String rest;
        if (trimmed.startsWith("\"")) {
            int endQuote = trimmed.indexOf('"', 1);
            if (endQuote <= 1) return null;
            colName = trimmed.substring(1, endQuote);
            rest = trimmed.substring(endQuote + 1).trim();
        } else {
            int sp = findFirstWhitespace(trimmed);
            if (sp <= 0) return null;
            colName = trimmed.substring(0, sp);
            rest = trimmed.substring(sp).trim();
        }
        if (rest.isEmpty()) return null;

        // Find where constraints start (NOT NULL, NULL, PRIMARY KEY, UNIQUE, DEFAULT, CHECK, REFERENCES, GENERATED, COLLATE)
        String upperRest = rest.toUpperCase(Locale.ROOT);
        int constraintStart = rest.length();
        String[] keywords = {" NOT NULL", " NULL", " PRIMARY KEY", " UNIQUE", " AUTO_INCREMENT", " DEFAULT ", " CHECK", " REFERENCES", " GENERATED", " COLLATE"};
        for (String kw : keywords) {
            int idx = indexOfKeywordOutsideParens(upperRest, kw);
            if (idx >= 0 && idx < constraintStart) {
                constraintStart = idx;
            }
        }

        String rawType = rest.substring(0, constraintStart).trim();
        String constraints = rest.substring(constraintStart).trim();
        String upperConstraints = constraints.toUpperCase(Locale.ROOT);

        // Extract size and precision from type like NUMERIC(12,2) or VARCHAR(100)
        int colSize = 0;
        int decDigits = 0;
        String baseType = rawType;
        Matcher parenM = Pattern.compile("^([^(]+)\\(([^)]+)\\).*$").matcher(rawType);
        if (parenM.matches()) {
            baseType = parenM.group(1).trim();
            String[] dims = parenM.group(2).split(",");
            try {
                colSize = Integer.parseInt(dims[0].trim());
                if (dims.length > 1) decDigits = Integer.parseInt(dims[1].trim());
            } catch (NumberFormatException ignored) {}
        }

        boolean isPk = upperConstraints.contains("PRIMARY KEY");
        boolean isNotNull = isPk || upperConstraints.contains("NOT NULL");
        boolean isAutoInc = baseType.toLowerCase(Locale.ROOT).contains("serial")
                || upperConstraints.contains("AUTO_INCREMENT")
                || upperConstraints.contains("AS IDENTITY")
                || upperConstraints.contains("NEXTVAL(");

        String defaultVal = null;
        Matcher defValM = Pattern.compile("DEFAULT\\s+(.+?)(?=\\s+(?:NOT\\s+NULL|NULL|PRIMARY\\s+KEY|UNIQUE|CHECK|REFERENCES|CONSTRAINT)\\b|$)", Pattern.CASE_INSENSITIVE).matcher(constraints);
        if (defValM.find()) {
            defaultVal = defValM.group(1).trim();
        }

        PostgresColumnMeta col = new PostgresColumnMeta(
                colName,
                baseType.toLowerCase(Locale.ROOT),
                colSize,
                decDigits,
                !isNotNull,
                isPk,
                isAutoInc,
                defaultVal
        );
        return col;
    }

    private static int indexOfKeywordOutsideParens(String upper, String keyword) {
        int depth = 0;
        for (int i = 0; i < upper.length(); i++) {
            char c = upper.charAt(i);
            if (c == '(') depth++;
            else if (c == ')' && depth > 0) depth--;
            else if (depth == 0 && upper.startsWith(keyword, i)) {
                return i;
            }
        }
        return -1;
    }

    private void markPrimaryKey(PostgresTableMeta tbl, String colName, String idxName) {
        for (PostgresColumnMeta col : tbl.getColumns()) {
            if (col.getColumnName().equalsIgnoreCase(colName)) {
                col.setPrimaryKey(true);
                col.setNullable(false);
                addIndexIfAbsent(tbl, idxName, col.getColumnName(), true);
            }
        }
    }

    private void addIndexIfAbsent(PostgresTableMeta tbl, String idxName, String colName, boolean unique) {
        for (PostgresIndexMeta existing : tbl.getIndexes()) {
            if (existing.getColumnName().equalsIgnoreCase(colName) && existing.getIndexName().equalsIgnoreCase(idxName)) {
                return;
            }
        }
        PostgresColumnMeta colMeta = findColumn(tbl, colName);
        String idxType = resolveJettraIndexType(colMeta);
        tbl.getIndexes().add(new PostgresIndexMeta(idxName, tbl.getTableName(), colName, unique, idxType));
    }

    private void updateAutoIncrementIndex(PostgresTableMeta tbl, PostgresColumnMeta col) {
        for (PostgresIndexMeta idx : tbl.getIndexes()) {
            if (idx.getColumnName().equalsIgnoreCase(col.getColumnName())) {
                idx.setIndexType("AUTO_INCREMENT");
                idx.setUnique(true);
                return;
            }
        }
        tbl.getIndexes().add(new PostgresIndexMeta("seq_" + tbl.getTableName() + "_" + col.getColumnName(),
                tbl.getTableName(), col.getColumnName(), true, "AUTO_INCREMENT"));
    }

    private static String resolveJettraIndexType(PostgresColumnMeta colMeta) {
        if (colMeta == null) return "BTREE";
        if (colMeta.isAutoIncrement()) return "AUTO_INCREMENT";
        String jt = colMeta.getJavaType();
        if ("java.math.BigDecimal".equals(jt) || "Integer".equals(jt) || "Long".equals(jt)
                || "Double".equals(jt) || "Float".equals(jt)) {
            return "NUMERIC";
        }
        return "BTREE";
    }

    private static PostgresColumnMeta findColumn(PostgresTableMeta tbl, String colName) {
        if (tbl == null || colName == null) return null;
        for (PostgresColumnMeta c : tbl.getColumns()) {
            if (c.getColumnName().equalsIgnoreCase(colName)) return c;
        }
        return null;
    }

    private record TableRef(String schema, String table) {}

    private static TableRef parseTableRef(String raw, String defaultSchema) {
        String cleaned = raw.trim();
        // Split on dot outside quotes
        int dotIdx = -1;
        boolean inQuote = false;
        for (int i = 0; i < cleaned.length(); i++) {
            char c = cleaned.charAt(i);
            if (c == '"') inQuote = !inQuote;
            else if (c == '.' && !inQuote) {
                dotIdx = i;
                break;
            }
        }
        if (dotIdx > 0) {
            return new TableRef(cleanIdentifier(cleaned.substring(0, dotIdx)),
                    cleanIdentifier(cleaned.substring(dotIdx + 1)));
        }
        return new TableRef(defaultSchema, cleanIdentifier(cleaned));
    }

    private static String cleanIdentifier(String raw) {
        if (raw == null) return "";
        String s = raw.trim();
        if (s.endsWith(";")) s = s.substring(0, s.length() - 1).trim();
        if (s.startsWith("\"") && s.endsWith("\"") && s.length() >= 2) {
            s = s.substring(1, s.length() - 1).replace("\"\"", "\"");
        }
        return s.trim();
    }

    private static int findFirstWhitespace(String s) {
        for (int i = 0; i < s.length(); i++) {
            if (Character.isWhitespace(s.charAt(i))) return i;
        }
        return -1;
    }

    private static List<String> splitTopLevelCommas(String input) {
        List<String> out = new ArrayList<>();
        StringBuilder cur = new StringBuilder();
        int depth = 0;
        boolean inSingleQuote = false;
        boolean inDoubleQuote = false;
        for (int i = 0; i < input.length(); i++) {
            char c = input.charAt(i);
            if (c == '\'' && !inDoubleQuote) {
                cur.append(c);
                if (inSingleQuote && i + 1 < input.length() && input.charAt(i + 1) == '\'') {
                    cur.append(input.charAt(++i));
                } else {
                    inSingleQuote = !inSingleQuote;
                }
                continue;
            }
            if (c == '"' && !inSingleQuote) {
                inDoubleQuote = !inDoubleQuote;
                cur.append(c);
                continue;
            }
            if (!inSingleQuote && !inDoubleQuote) {
                if (c == '(') depth++;
                else if (c == ')' && depth > 0) depth--;
                else if (c == ',' && depth == 0) {
                    out.add(cur.toString().trim());
                    cur.setLength(0);
                    continue;
                }
            }
            cur.append(c);
        }
        if (cur.length() > 0) {
            out.add(cur.toString().trim());
        }
        return out;
    }

    private static List<List<String>> parseValueTuples(String valuesPart) {
        List<List<String>> tuples = new ArrayList<>();
        String s = valuesPart.trim();
        int i = 0;
        while (i < s.length()) {
            while (i < s.length() && (Character.isWhitespace(s.charAt(i)) || s.charAt(i) == ',')) i++;
            if (i >= s.length() || s.charAt(i) != '(') break;
            i++; // skip '('
            int start = i;
            int depth = 1;
            boolean inSingleQuote = false;
            while (i < s.length() && depth > 0) {
                char c = s.charAt(i);
                if (c == '\'') {
                    if (inSingleQuote && i + 1 < s.length() && s.charAt(i + 1) == '\'') {
                        i += 2;
                        continue;
                    }
                    inSingleQuote = !inSingleQuote;
                } else if (!inSingleQuote) {
                    if (c == '(') depth++;
                    else if (c == ')') depth--;
                }
                if (depth > 0) i++;
            }
            String inner = s.substring(start, i);
            tuples.add(splitTopLevelCommas(inner));
            if (i < s.length() && s.charAt(i) == ')') i++;
        }
        return tuples;
    }

    private static Object parseSqlLiteral(String raw, PostgresColumnMeta colMeta) {
        if (raw == null) return null;
        String trimmed = raw.trim();
        if (trimmed.isEmpty() || "NULL".equalsIgnoreCase(trimmed) || trimmed.toUpperCase(Locale.ROOT).startsWith("NULL::")) {
            return null;
        }
        // Strip PostgreSQL type cast suffix like ::numeric or ::character varying outside quotes
        trimmed = stripPostgresCast(trimmed);
        if (trimmed.startsWith("'") && trimmed.endsWith("'") && trimmed.length() >= 2) {
            String unquoted = trimmed.substring(1, trimmed.length() - 1).replace("''", "'");
            return convertByColumnType(unquoted, colMeta);
        }
        if ("TRUE".equalsIgnoreCase(trimmed)) return Boolean.TRUE;
        if ("FALSE".equalsIgnoreCase(trimmed)) return Boolean.FALSE;
        return convertByColumnType(trimmed, colMeta);
    }

    private static Object parseCopyValue(String val, PostgresColumnMeta colMeta) {
        if (val == null) return null;
        if (colMeta != null && "Boolean".equals(colMeta.getJavaType())) {
            if ("t".equalsIgnoreCase(val) || "true".equalsIgnoreCase(val) || "1".equals(val)) return Boolean.TRUE;
            if ("f".equalsIgnoreCase(val) || "false".equalsIgnoreCase(val) || "0".equals(val)) return Boolean.FALSE;
        }
        return convertByColumnType(val, colMeta);
    }

    private static Object convertByColumnType(String text, PostgresColumnMeta colMeta) {
        if (text == null) return null;
        if (colMeta == null) {
            // Best-effort numeric detection
            if (text.matches("-?\\d+")) {
                try { return Long.parseLong(text); } catch (Exception ignored) {}
            }
            return text;
        }
        String jt = colMeta.getJavaType();
        try {
            if ("java.math.BigDecimal".equals(jt)) {
                return new BigDecimal(text).toPlainString();
            }
            if ("Long".equals(jt)) {
                return Long.parseLong(text);
            }
            if ("Integer".equals(jt)) {
                return Integer.parseInt(text);
            }
            if ("Double".equals(jt) || "Float".equals(jt)) {
                return Double.parseDouble(text);
            }
            if ("Boolean".equals(jt)) {
                if ("true".equalsIgnoreCase(text) || "t".equalsIgnoreCase(text) || "1".equals(text)) return Boolean.TRUE;
                if ("false".equalsIgnoreCase(text) || "f".equalsIgnoreCase(text) || "0".equals(text)) return Boolean.FALSE;
            }
        } catch (Exception ignored) {}
        return text;
    }

    private static String stripPostgresCast(String s) {
        boolean inQuote = false;
        for (int i = 0; i < s.length() - 1; i++) {
            char c = s.charAt(i);
            if (c == '\'') {
                if (inQuote && i + 1 < s.length() && s.charAt(i + 1) == '\'') {
                    i++;
                } else {
                    inQuote = !inQuote;
                }
            } else if (!inQuote && c == ':' && s.charAt(i + 1) == ':') {
                return s.substring(0, i).trim();
            }
        }
        return s;
    }

    private static String unescapeCopyValue(String raw) {
        if (!raw.contains("\\")) return raw;
        return raw.replace("\\t", "\t")
                  .replace("\\n", "\n")
                  .replace("\\r", "\r")
                  .replace("\\\\", "\\");
    }

    private record CopyBlock(TableRef tableRef, List<String> columns, List<String> dataLines) {}

    private List<String> extractStatementsAndCopyBlocks(String sql, List<CopyBlock> copyBlocks) {
        List<String> statements = new ArrayList<>();
        StringBuilder current = new StringBuilder();

        String[] lines = sql.split("\\r?\\n", -1);
        boolean inBlockComment = false;
        boolean inSingleQuote = false;
        String dollarTag = null;
        CopyBlock activeCopy = null;

        for (String line : lines) {
            if (activeCopy != null) {
                if ("\\.".equals(line.trim())) {
                    copyBlocks.add(activeCopy);
                    activeCopy = null;
                } else {
                    activeCopy.dataLines().add(line);
                }
                continue;
            }

            // Detect psql backslash commands outside quotes/comments
            String trimmedLine = line.trim();
            if (!inBlockComment && !inSingleQuote && dollarTag == null && current.toString().isBlank() && trimmedLine.startsWith("\\")) {
                statements.add(trimmedLine);
                continue;
            }

            int i = 0;
            while (i < line.length()) {
                char c = line.charAt(i);
                char next = (i + 1 < line.length()) ? line.charAt(i + 1) : '\0';

                if (inBlockComment) {
                    if (c == '*' && next == '/') {
                        inBlockComment = false;
                        i += 2;
                    } else {
                        i++;
                    }
                    continue;
                }

                if (dollarTag != null) {
                    if (line.startsWith(dollarTag, i)) {
                        current.append(dollarTag);
                        i += dollarTag.length();
                        dollarTag = null;
                    } else {
                        current.append(c);
                        i++;
                    }
                    continue;
                }

                if (inSingleQuote) {
                    current.append(c);
                    if (c == '\'' && next == '\'') {
                        current.append(next);
                        i += 2;
                    } else if (c == '\'') {
                        inSingleQuote = false;
                        i++;
                    } else {
                        i++;
                    }
                    continue;
                }

                if (c == '-' && next == '-') {
                    break; // rest of line is comment
                }
                if (c == '/' && next == '*') {
                    inBlockComment = true;
                    i += 2;
                    continue;
                }
                if (c == '\'') {
                    inSingleQuote = true;
                    current.append(c);
                    i++;
                    continue;
                }
                if (c == '$') {
                    String tag = matchDollarTag(line, i);
                    if (tag != null) {
                        dollarTag = tag;
                        current.append(tag);
                        i += tag.length();
                        continue;
                    }
                }
                if (c == ';') {
                    String stmt = current.toString().trim();
                    current.setLength(0);
                    if (!stmt.isEmpty()) {
                        Matcher copyM = COPY_HEADER_PATTERN.matcher(stmt);
                        if (copyM.find()) {
                            TableRef ref = parseTableRef(copyM.group(1), "public");
                            List<String> cols = new ArrayList<>();
                            if (copyM.group(2) != null && !copyM.group(2).isBlank()) {
                                for (String col : splitTopLevelCommas(copyM.group(2))) {
                                    cols.add(cleanIdentifier(col));
                                }
                            }
                            activeCopy = new CopyBlock(ref, cols, new ArrayList<>());
                        } else {
                            statements.add(stmt);
                        }
                    }
                    i++;
                    continue;
                }

                current.append(c);
                i++;
            }
            current.append('\n');
        }

        String trailing = current.toString().trim();
        if (!trailing.isEmpty()) {
            statements.add(trailing);
        }
        return statements;
    }

    private static String matchDollarTag(String line, int pos) {
        if (pos >= line.length() || line.charAt(pos) != '$') return null;
        int end = pos + 1;
        while (end < line.length()) {
            char ch = line.charAt(end);
            if (ch == '$') {
                return line.substring(pos, end + 1);
            }
            if (!(Character.isLetterOrDigit(ch) || ch == '_')) {
                return null;
            }
            end++;
        }
        return null;
    }
}
