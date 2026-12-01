package io.jettra.driver.migrator;

import io.jettra.driver.JettraClient;
import io.jettra.store.core.JettraBucketSchema;
import io.jettra.store.core.JettraId;

import java.io.FileOutputStream;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.*;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

/**
 * Servicio integral de migración de datos desde PostgreSQL hacia JettraStore (RF-17).
 * Replica estructura de esquemas como Buckets (DEFINED/NONE), crea índices (BTREE, NUMERIC, AUTO_INCREMENT),
 * preserva la precisión crítica de decimales (BigDecimal) y marcas de tiempo/fechas ISO-8601,
 * y genera el artefacto backend descargable en formato .zip.
 */
public class JettraPostgresMigrator {

    private final PostgresIntrospector introspector = new PostgresIntrospector();
    private final PostgresSqlScriptParser sqlParser = new PostgresSqlScriptParser();
    private final JettraBackendProjectGenerator generator = new JettraBackendProjectGenerator();

    public PostgresIntrospectionResult introspect(PostgresConnectionConfig config) {
        return introspector.introspect(config);
    }

    public PostgresSqlScriptParser.ParsedSqlScript parseSqlScript(String sqlScript, PostgresConnectionConfig config) {
        return sqlParser.parse(sqlScript, config);
    }

    public PostgresIntrospectionResult introspectSqlScript(String sqlScript, PostgresConnectionConfig config) {
        return sqlParser.parse(sqlScript, config).introspection();
    }

    public List<String> listDatabases(PostgresConnectionConfig config) throws java.sql.SQLException {
        return introspector.listDatabases(config);
    }

    public List<String> listSchemas(PostgresConnectionConfig config) throws java.sql.SQLException {
        return introspector.listSchemas(config);
    }

    public MigrationProgress migrateFromSqlScript(String sqlScript, PostgresConnectionConfig config, JettraClient client,
                                                  Consumer<MigrationProgress> progressCallback) {
        return migrateFromSqlScript(sqlScript, config, client, progressCallback, null);
    }

    /**
     * Ejecuta la migración desde un script SQL aplicando el catálogo de motores (incluyendo overrides por tabla)
     * y soportando detención cooperativa mediante {@code cancelRequested}.
     */
    public MigrationProgress migrateFromSqlScript(String sqlScript, PostgresConnectionConfig config, JettraClient client,
                                                  Consumer<MigrationProgress> progressCallback,
                                                  AtomicBoolean cancelRequested) {
        MigrationProgress progress = new MigrationProgress();
        progress.setRunning(true);
        long startTime = System.currentTimeMillis();
        PostgresConnectionConfig effectiveConfig = config != null ? config : new PostgresConnectionConfig();

        Consumer<MigrationProgress> notify = cb -> {
            cb.setElapsedMs(System.currentTimeMillis() - startTime);
            if (progressCallback != null) {
                try { progressCallback.accept(cb); } catch (Exception ignored) {}
            }
        };

        progress.addLog("Iniciando análisis sintáctico del script SQL de PostgreSQL...");
        notify.accept(progress);

        PostgresSqlScriptParser.ParsedSqlScript parsed = sqlParser.parse(sqlScript, effectiveConfig);
        PostgresIntrospectionResult metadata = parsed.introspection();
        if (!metadata.isSuccess()) {
            progress.addError("Error analizando script SQL: " + metadata.getErrorMessage());
            progress.setRunning(false);
            progress.setCompleted(true);
            notify.accept(progress);
            return progress;
        }

        progress.setTotalTables(metadata.getTables().size());
        progress.setTotalRecords(metadata.getTotalRows());
        progress.addLog("Script SQL analizado: " + metadata.getTables().size() + " tablas y "
                + metadata.getTotalRows() + " registros detectados.");
        for (String w : metadata.getWarnings()) {
            progress.addLog("[WARN] " + w);
        }
        notify.accept(progress);

        if (abortIfCancelled(cancelRequested, progress, startTime, notify)) {
            return progress;
        }

        if (effectiveConfig.isDryRun()) {
            progress.addLog("Modo DRY-RUN activado: Simulación completada sin mutar JettraStore.");
            if (effectiveConfig.isGenerateBackend()) {
                generateAndAttachZip(metadata, effectiveConfig, progress);
            }
            progress.setRunning(false);
            progress.setCompleted(true);
            notify.accept(progress);
            return progress;
        }

        String targetDb = (effectiveConfig.getTargetDatabase() != null && !effectiveConfig.getTargetDatabase().isBlank())
                ? effectiveConfig.getTargetDatabase().trim()
                : metadata.getDatabase();
        if (targetDb == null || targetDb.isBlank()) {
            targetDb = "migrated_sql_db";
        }
        effectiveConfig.setTargetDatabase(targetDb);

        prepareTargetDatabase(targetDb, client, progress);

        for (PostgresTableMeta table : metadata.getTables()) {
            if (abortIfCancelled(cancelRequested, progress, startTime, notify)) {
                return progress;
            }
            String tableName = table.getTableName();
            String engine = effectiveConfig.resolveEngineForTable(tableName);
            progress.setCurrentTable(tableName);
            progress.addLog("Creando Bucket '" + tableName + "' (motor " + engine + ") desde script SQL...");
            notify.accept(progress);

            createBucketAndIndexes(targetDb, engine, table, client, progress);

            List<Map<String, Object>> rows = parsed.tableRows().getOrDefault(tableName, Collections.emptyList());
            long rowsInTable = 0;
            for (Map<String, Object> rawRow : rows) {
                if (abortIfCancelled(cancelRequested, progress, startTime, notify)) {
                    return progress;
                }
                Map<String, Object> record = new LinkedHashMap<>(rawRow);
                insertMigratedRecord(targetDb, engine, table, record, client, progress);
                rowsInTable++;
                progress.setRecordsMigrated(progress.getRecordsMigrated() + 1);
                if (rowsInTable % 25 == 0) {
                    notify.accept(progress);
                }
            }

            progress.setTablesMigrated(progress.getTablesMigrated() + 1);
            progress.addLog("Tabla '" + tableName + "' creada en JettraStore (" + engine + "): " + rowsInTable + " registro(s) insertado(s).");
            notify.accept(progress);
        }

        if (abortIfCancelled(cancelRequested, progress, startTime, notify)) {
            return progress;
        }

        if (effectiveConfig.isGenerateBackend()) {
            generateAndAttachZip(metadata, effectiveConfig, progress);
        }

        progress.setRunning(false);
        progress.setCompleted(true);
        progress.addLog("Migración desde script SQL finalizada en " + (System.currentTimeMillis() - startTime) + " ms ("
                + progress.getTablesMigrated() + " tablas, " + progress.getRecordsMigrated() + " registros).");
        notify.accept(progress);
        return progress;
    }

    public MigrationProgress migrate(PostgresConnectionConfig config, JettraClient client, Consumer<MigrationProgress> progressCallback) {
        return migrate(config, client, progressCallback, null);
    }

    /**
     * Ejecuta la migración en vivo desde PostgreSQL aplicando el motor seleccionado por tabla
     * y soportando cancelación cooperativa mediante {@code cancelRequested}.
     */
    public MigrationProgress migrate(PostgresConnectionConfig config, JettraClient client,
                                     Consumer<MigrationProgress> progressCallback, AtomicBoolean cancelRequested) {
        MigrationProgress progress = new MigrationProgress();
        progress.setRunning(true);
        long startTime = System.currentTimeMillis();
        PostgresConnectionConfig effectiveConfig = config != null ? config : new PostgresConnectionConfig();

        Consumer<MigrationProgress> notify = cb -> {
            cb.setElapsedMs(System.currentTimeMillis() - startTime);
            if (progressCallback != null) {
                try { progressCallback.accept(cb); } catch (Exception ignored) {}
            }
        };

        progress.addLog("Iniciando análisis e introspección de PostgreSQL en " + effectiveConfig.getHost() + ":" + effectiveConfig.getPort() + "/" + effectiveConfig.getDatabase());
        notify.accept(progress);

        // 1. Introspección del esquema
        PostgresIntrospectionResult metadata = introspector.introspect(effectiveConfig);
        if (!metadata.isSuccess()) {
            progress.addError("Error en introspección: " + metadata.getErrorMessage());
            progress.setRunning(false);
            progress.setCompleted(true);
            notify.accept(progress);
            return progress;
        }

        progress.setTotalTables(metadata.getTables().size());
        progress.setTotalRecords(metadata.getTotalRows());
        progress.addLog("Esquema analizado: " + metadata.getTables().size() + " tablas y " + metadata.getTotalRows() + " registros detectados.");
        notify.accept(progress);

        if (abortIfCancelled(cancelRequested, progress, startTime, notify)) {
            return progress;
        }

        if (effectiveConfig.isDryRun()) {
            progress.addLog("Modo DRY-RUN activado: Simulación completada sin mutar el almacenamiento.");
            if (effectiveConfig.isGenerateBackend()) {
                generateAndAttachZip(metadata, effectiveConfig, progress);
            }
            progress.setRunning(false);
            progress.setCompleted(true);
            notify.accept(progress);
            return progress;
        }

        // 2. Conectar a JettraStore y preparar Base de Datos
        String targetDb = effectiveConfig.getTargetDatabase();
        prepareTargetDatabase(targetDb, client, progress);

        String jdbcUrl = effectiveConfig.toJdbcUrl();
        Properties props = new Properties();
        if (effectiveConfig.getUser() != null) props.setProperty("user", effectiveConfig.getUser());
        if (effectiveConfig.getPassword() != null) props.setProperty("password", effectiveConfig.getPassword());

        try (Connection conn = DriverManager.getConnection(jdbcUrl, props)) {
            conn.setAutoCommit(false);

            for (PostgresTableMeta table : metadata.getTables()) {
                if (abortIfCancelled(cancelRequested, progress, startTime, notify)) {
                    return progress;
                }
                String tableName = table.getTableName();
                String engine = effectiveConfig.resolveEngineForTable(tableName);
                progress.setCurrentTable(tableName);
                progress.addLog("Migrando tabla '" + tableName + "' hacia Bucket '" + tableName + "' (motor " + engine + ")...");
                notify.accept(progress);

                // A y B. Crear Bucket estructurado (DEFINED) e Índices equivalentes
                createBucketAndIndexes(targetDb, engine, table, client, progress);

                // C. Transferir datos fila por fila preservando exactitud de decimales y fechas
                long rowsInTable = 0;
                String selectSql = "SELECT * FROM \"" + effectiveConfig.getSchema() + "\".\"" + tableName + "\"";

                try (Statement stmt = conn.createStatement(ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY)) {
                    stmt.setFetchSize(effectiveConfig.getBatchSize());
                    try (ResultSet rs = stmt.executeQuery(selectSql)) {
                        ResultSetMetaData rsmd = rs.getMetaData();
                        int colCount = rsmd.getColumnCount();

                        while (rs.next()) {
                            if (abortIfCancelled(cancelRequested, progress, startTime, notify)) {
                                return progress;
                            }
                            Map<String, Object> record = new LinkedHashMap<>();

                            for (int i = 1; i <= colCount; i++) {
                                String colName = rsmd.getColumnName(i);
                                int colType = rsmd.getColumnType(i);

                                Object val = extractTypedValue(rs, i, colType);
                                if (val != null) {
                                    record.put(colName, val);
                                }
                            }

                            insertMigratedRecord(targetDb, engine, table, record, client, progress);

                            rowsInTable++;
                            progress.setRecordsMigrated(progress.getRecordsMigrated() + 1);
                            if (rowsInTable % 25 == 0) {
                                notify.accept(progress);
                            }
                        }
                    }
                } catch (Exception ex) {
                    progress.addError("Fallo al consultar tabla '" + tableName + "': " + ex.getMessage());
                }

                progress.setTablesMigrated(progress.getTablesMigrated() + 1);
                progress.addLog("Tabla '" + tableName + "' completada (" + engine + "): " + rowsInTable + " registros migrados.");
                notify.accept(progress);
            }

        } catch (Exception e) {
            progress.addError("Error de migración de datos PostgreSQL: " + e.getMessage());
        }

        if (abortIfCancelled(cancelRequested, progress, startTime, notify)) {
            return progress;
        }

        // 3. Generación del proyecto backend descargable en .zip
        if (effectiveConfig.isGenerateBackend()) {
            generateAndAttachZip(metadata, effectiveConfig, progress);
        }

        progress.setRunning(false);
        progress.setCompleted(true);
        progress.addLog("Migración finalizada con éxito en " + (System.currentTimeMillis() - startTime) + " ms ("
                + progress.getTablesMigrated() + " tablas, " + progress.getRecordsMigrated() + " registros).");
        notify.accept(progress);

        return progress;
    }

    private boolean abortIfCancelled(AtomicBoolean cancelRequested, MigrationProgress progress,
                                     long startTime, Consumer<MigrationProgress> notify) {
        if ((cancelRequested != null && cancelRequested.get())
                || progress.isCancelled()
                || Thread.currentThread().isInterrupted()) {
            progress.setCancelled(true);
            progress.setRunning(false);
            progress.setCompleted(true);
            progress.addLog("[WARN] Migración detenida por el usuario ("
                    + progress.getTablesMigrated() + "/" + progress.getTotalTables() + " tablas, "
                    + progress.getRecordsMigrated() + " registros).");
            progress.setElapsedMs(System.currentTimeMillis() - startTime);
            notify.accept(progress);
            return true;
        }
        return false;
    }

    private void prepareTargetDatabase(String targetDb, JettraClient client, MigrationProgress progress) {
        try {
            if (client != null) {
                try {
                    client.createDatabase(targetDb);
                    progress.addLog("Base de datos destino '" + targetDb + "' verificada/creada en JettraStore.");
                } catch (Exception ex) {
                    progress.addLog("Base de datos '" + targetDb + "' ya existente o lista para recibir buckets.");
                }
            }
        } catch (Exception ex) {
            progress.addError("Error preparando base de datos destino: " + ex.getMessage());
        }
    }

    private void createBucketAndIndexes(String targetDb, String engine, PostgresTableMeta table,
                                        JettraClient client, MigrationProgress progress) {
        if (client == null) return;
        String tableName = table.getTableName();
        List<JettraBucketSchema.AttributeRule> schemaRules = new ArrayList<>();
        schemaRules.add(new JettraBucketSchema.AttributeRule("jettraId", "String", "NOT_NULL", "Clave única JettraId"));
        for (PostgresColumnMeta col : table.getColumns()) {
            String rule = col.isNullable() ? "" : "NOT_NULL";
            if (col.isAutoIncrement()) {
                rule = (rule.isBlank() ? "" : rule + ",") + "AUTO_INCREMENT";
            }
            schemaRules.add(new JettraBucketSchema.AttributeRule(
                    col.getColumnName(),
                    col.getJettraStoreType(),
                    rule,
                    "Campo migrado desde PostgreSQL (" + col.getDataType() + ")"
            ));
        }
        try {
            client.createBucket(targetDb, engine, tableName, JettraBucketSchema.StructureType.DEFINED, schemaRules);
        } catch (Exception ex) {
            progress.addLog("Bucket '" + tableName + "' creado o reutilizado.");
        }

        for (PostgresIndexMeta idx : table.getIndexes()) {
            try {
                if ("AUTO_INCREMENT".equalsIgnoreCase(idx.getIndexType())) {
                    client.createAutoIncrementIndex(targetDb, tableName, idx.getIndexName(), idx.getColumnName());
                } else {
                    client.createBucketIndex(targetDb, tableName, idx.getIndexName(), idx.getColumnName(), idx.getIndexType(), idx.isUnique());
                }
            } catch (Exception ignored) {}
        }
    }

    private void insertMigratedRecord(String targetDb, String engine, PostgresTableMeta table,
                                      Map<String, Object> record, JettraClient client, MigrationProgress progress) {
        String tableName = table.getTableName();
        String explicitId = null;
        if (table.getPrimaryKeyColumn() != null) {
            String pkCol = table.getPrimaryKeyColumn().getColumnName();
            for (Map.Entry<String, Object> entry : record.entrySet()) {
                if (entry.getKey().equalsIgnoreCase(pkCol) && entry.getValue() != null) {
                    explicitId = entry.getValue().toString();
                    break;
                }
            }
        }
        if (!record.containsKey("jettraId")) {
            String finalId = (explicitId != null && !explicitId.isBlank())
                    ? explicitId
                    : JettraId.generate(targetDb, tableName).toHexString();
            record.put("jettraId", finalId);
        }
        if (client != null) {
            try {
                String recId = record.get("jettraId") != null ? record.get("jettraId").toString() : null;
                client.insertBucketRecord(targetDb, engine, tableName, recId, record);
            } catch (Exception ex) {
                progress.addError("Error insertando registro en '" + tableName + "': " + ex.getMessage());
            }
        }
    }

    private void generateAndAttachZip(PostgresIntrospectionResult metadata, PostgresConnectionConfig config, MigrationProgress progress) {
        try {
            progress.addLog("Generando proyecto backend Java 25+ descargable en .zip...");
            byte[] zipBytes = generator.generateZip(metadata, config);
            progress.setGeneratedZipBytes(zipBytes);

            if (config.getOutputZipPath() != null && !config.getOutputZipPath().isBlank()) {
                Path outPath = Path.of(config.getOutputZipPath());
                if (outPath.getParent() != null) Files.createDirectories(outPath.getParent());
                try (FileOutputStream fos = new FileOutputStream(outPath.toFile())) {
                    fos.write(zipBytes);
                }
                progress.addLog("Proyecto backend empaquetado y guardado en: " + outPath.toAbsolutePath());
            } else {
                progress.addLog("Proyecto backend empaquetado en memoria (" + (zipBytes.length / 1024) + " KB) listo para descarga.");
            }
        } catch (Exception ex) {
            progress.addError("Error generando proyecto backend .zip: " + ex.getMessage());
        }
    }

    /**
     * Extrae el valor de la columna preservando la máxima fidelidad de tipos:
     * - DECIMAL / NUMERIC -> BigDecimal sin redondeo ni distorsión IEEE 754.
     * - TIMESTAMP / TIMESTAMPTZ -> ISO-8601 string exacto con zona y nanosegundos.
     * - DATE -> ISO-8601 YYYY-MM-DD.
     */
    private Object extractTypedValue(ResultSet rs, int colIdx, int colType) throws SQLException {
        switch (colType) {
            case Types.NUMERIC:
            case Types.DECIMAL: {
                BigDecimal bd = rs.getBigDecimal(colIdx);
                return bd != null ? bd.toPlainString() : null;
            }
            case Types.TIMESTAMP:
            case Types.TIMESTAMP_WITH_TIMEZONE: {
                try {
                    OffsetDateTime odt = rs.getObject(colIdx, OffsetDateTime.class);
                    if (odt != null) {
                        return odt.format(DateTimeFormatter.ISO_OFFSET_DATE_TIME);
                    }
                } catch (Exception ignored) {}
                Timestamp ts = rs.getTimestamp(colIdx);
                return ts != null ? ts.toInstant().toString() : null;
            }
            case Types.DATE: {
                java.sql.Date d = rs.getDate(colIdx);
                return d != null ? d.toLocalDate().toString() : null;
            }
            case Types.TIME:
            case Types.TIME_WITH_TIMEZONE: {
                Time t = rs.getTime(colIdx);
                return t != null ? t.toString() : null;
            }
            case Types.BIGINT: {
                long l = rs.getLong(colIdx);
                return rs.wasNull() ? null : l;
            }
            case Types.INTEGER:
            case Types.SMALLINT:
            case Types.TINYINT: {
                int n = rs.getInt(colIdx);
                return rs.wasNull() ? null : n;
            }
            case Types.BOOLEAN:
            case Types.BIT: {
                boolean b = rs.getBoolean(colIdx);
                return rs.wasNull() ? null : b;
            }
            case Types.DOUBLE:
            case Types.FLOAT: {
                double d = rs.getDouble(colIdx);
                return rs.wasNull() ? null : d;
            }
            case Types.BINARY:
            case Types.VARBINARY:
            case Types.LONGVARBINARY: {
                byte[] bytes = rs.getBytes(colIdx);
                return bytes != null ? Base64.getEncoder().encodeToString(bytes) : null;
            }
            default: {
                return rs.getString(colIdx);
            }
        }
    }
}
