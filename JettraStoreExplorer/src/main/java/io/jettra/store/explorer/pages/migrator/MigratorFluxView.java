package io.jettra.store.explorer.pages.migrator;

import io.jettra.driver.migrator.*;
import io.jettra.flux.core.FluxView;
import io.jettra.flux.core.Modifier;
import io.jettra.flux.core.Widget;
import io.jettra.flux.widgets.*;
import io.jettra.store.explorer.pages.template.FluxUi;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;

/**
 * Vista reactiva JettraFlux para el Migrador de PostgreSQL a JettraStore y Generador de Proyecto Backend (RF-17).
 * Permite migrar tanto conectándose en vivo a PostgreSQL (JDBC) como cargando un script .sql para analizarlo
 * y crear automáticamente la base de datos, buckets, índices y registros en JettraStore.
 */
public class MigratorFluxView extends FluxView {

    private final PostgresConnectionConfig config;
    private final List<String> discoveredDatabases;
    private final List<String> discoveredSchemas;
    private final PostgresIntrospectionResult introspection;
    private final MigrationProgress progress;
    private final String flashMessage;
    private final boolean isErrorFlash;
    private final boolean canDownloadZip;
    private final String loadedSqlName;
    private final String loadedSqlContent;
    private final String activeTab;

    public MigratorFluxView(PostgresConnectionConfig config,
                            List<String> discoveredDatabases,
                            List<String> discoveredSchemas,
                            PostgresIntrospectionResult introspection,
                            MigrationProgress progress,
                            String flashMessage,
                            boolean isErrorFlash,
                            boolean canDownloadZip) {
        this(config, discoveredDatabases, discoveredSchemas, introspection, progress,
                flashMessage, isErrorFlash, canDownloadZip, null, null, "sql");
    }

    public MigratorFluxView(PostgresConnectionConfig config,
                            List<String> discoveredDatabases,
                            List<String> discoveredSchemas,
                            PostgresIntrospectionResult introspection,
                            MigrationProgress progress,
                            String flashMessage,
                            boolean isErrorFlash,
                            boolean canDownloadZip,
                            String loadedSqlName,
                            String loadedSqlContent) {
        this(config, discoveredDatabases, discoveredSchemas, introspection, progress,
                flashMessage, isErrorFlash, canDownloadZip, loadedSqlName, loadedSqlContent, "sql");
    }

    public MigratorFluxView(PostgresConnectionConfig config,
                            List<String> discoveredDatabases,
                            List<String> discoveredSchemas,
                            PostgresIntrospectionResult introspection,
                            MigrationProgress progress,
                            String flashMessage,
                            boolean isErrorFlash,
                            boolean canDownloadZip,
                            String loadedSqlName,
                            String loadedSqlContent,
                            String activeTab) {
        this.config = config != null ? config : new PostgresConnectionConfig();
        this.discoveredDatabases = discoveredDatabases != null ? discoveredDatabases : Collections.emptyList();
        this.discoveredSchemas = discoveredSchemas != null ? discoveredSchemas : Collections.emptyList();
        this.introspection = introspection;
        this.progress = progress;
        this.flashMessage = flashMessage;
        this.isErrorFlash = isErrorFlash;
        this.canDownloadZip = canDownloadZip;
        this.loadedSqlName = loadedSqlName;
        this.loadedSqlContent = loadedSqlContent;
        this.activeTab = "jdbc".equalsIgnoreCase(activeTab) ? "jdbc" : "sql";
    }

    public MigratorFluxView(PostgresConnectionConfig config, PostgresIntrospectionResult introspection,
                            MigrationProgress progress, String flashMessage, boolean isErrorFlash, boolean canDownloadZip) {
        this(config, Collections.emptyList(), Collections.emptyList(), introspection, progress, flashMessage, isErrorFlash, canDownloadZip, null, null);
    }

    @Override
    public Widget build() {
        List<Widget> root = new ArrayList<>();

        // Encabezado de la página
        Header mainTitle = Header.of(2, "🐘 Migrador PostgreSQL a JettraStore y Generador Backend");
        mainTitle.modifier(new Modifier().style("margin: 0 0 0.4rem 0; font-size: 1.5rem; font-weight: 800; color: var(--text-main);"));
        Paragraph subtitle = Paragraph.of("Cargue un script SQL (.sql / pg_dump) o conéctese a PostgreSQL, analice tablas, columnas, llaves e índices, cree automáticamente la base de datos en JettraStore conservando precisión BigDecimal e ISO-8601 y descargue el backend Java 25+ (.zip).");
        subtitle.modifier(new Modifier().style("color: var(--text-muted); margin: 0 0 1.2rem 0; font-size: 0.92rem; line-height: 1.5;"));
        root.add(Div.of(mainTitle, subtitle));

        // Mensaje Flash
        if (flashMessage != null && !flashMessage.isBlank()) {
            Div alert = Div.of(Text.of((isErrorFlash ? "❌ " : "✅ ") + flashMessage));
            alert.modifier(new Modifier()
                    .cssClass(isErrorFlash ? "app-alert-danger" : "app-alert-success")
                    .style("margin-bottom: 1.2rem; padding: 0.85rem 1.2rem; border-radius: 8px; font-weight: 600; font-size: 0.95rem;"));
            root.add(alert);
        }

        boolean jdbcActive = "jdbc".equals(activeTab);

        // Barra de Pestañas (Tabs): Script SQL activo por defecto, Conexión PostgreSQL colapsada por defecto
        Button tabSqlBtn = Button.of("📄 Migrar desde Script SQL de PostgreSQL (.sql)");
        tabSqlBtn.modifier(new Modifier()
                .attribute("type", "button")
                .attribute("id", "tab-btn-sql")
                .attribute("data-migrator-tab-btn", "sql")
                .attribute("aria-selected", String.valueOf(!jdbcActive))
                .style("padding: 0.7rem 1.25rem; font-size: 0.92rem; font-weight: 700; border-radius: 8px 8px 0 0; cursor: pointer; border: 1px solid var(--border-color); "
                        + (!jdbcActive ? "background: #4f46e5; color: white;" : "background: var(--bg-hover); color: var(--text-muted);")));

        Button tabJdbcBtn = Button.of("🔌 Parámetros de Conexión PostgreSQL y Destino JettraStore");
        tabJdbcBtn.modifier(new Modifier()
                .attribute("type", "button")
                .attribute("id", "tab-btn-jdbc")
                .attribute("data-migrator-tab-btn", "jdbc")
                .attribute("aria-selected", String.valueOf(jdbcActive))
                .style("padding: 0.7rem 1.25rem; font-size: 0.92rem; font-weight: 700; border-radius: 8px 8px 0 0; cursor: pointer; border: 1px solid var(--border-color); "
                        + (jdbcActive ? "background: #0284c7; color: white;" : "background: var(--bg-hover); color: var(--text-muted);")));

        Div tabsBar = Div.of(tabSqlBtn, tabJdbcBtn);
        tabsBar.modifier(new Modifier()
                .attribute("id", "migrator-tabs-bar")
                .attribute("role", "tablist")
                .style("display: flex; gap: 0.5rem; flex-wrap: wrap; border-bottom: 2px solid var(--border-color); margin-bottom: -0.4rem;"));
        root.add(tabsBar);

        // Pestaña 1 (Predeterminada): Carga y Análisis de Script SQL PostgreSQL (.sql)
        Div sqlTabPanel = Div.of(buildSqlScriptUploadCard());
        sqlTabPanel.modifier(new Modifier()
                .attribute("id", "migrator-tab-panel-sql")
                .attribute("data-migrator-tab-panel", "sql")
                .style(!jdbcActive ? "display: block;" : "display: none;"));
        root.add(sqlTabPanel);

        // Pestaña 2 (Colapsada/oculta al inicio): Conexión Directa JDBC PostgreSQL
        Div jdbcTabPanel = Div.of(buildConnectionFormCard());
        jdbcTabPanel.modifier(new Modifier()
                .attribute("id", "migrator-tab-panel-jdbc")
                .attribute("data-migrator-tab-panel", "jdbc")
                .style(jdbcActive ? "display: block;" : "display: none;"));
        root.add(jdbcTabPanel);

        // Panel de Descarga y Progreso de Migración (siempre presente para soporte en vivo y detención)
        root.add(buildProgressCard());

        // Panel de Resultados de Introspección de Esquema
        if (introspection != null && introspection.isSuccess()) {
            root.add(buildIntrospectionCard());
        } else if (introspection != null && !introspection.isSuccess()) {
            Div errBox = Div.of(
                    Header.of(4, "❌ Error al conectar o analizar PostgreSQL").modifier(new Modifier().style("color: #ef4444; margin: 0 0 0.5rem 0;")),
                    Paragraph.of(introspection.getErrorMessage()).modifier(new Modifier().style("color: var(--text-main); font-family: monospace;"))
            );
            errBox.modifier(new Modifier().cssClass("ui-card").style("border-left: 4px solid #ef4444; margin-top: 1.4rem;"));
            root.add(errBox);
        }

        root.add(buildMigratorClientScript());

        Div container = Div.of(root.toArray(new Widget[0]));
        container.modifier(new Modifier().style("display: flex; flex-direction: column; gap: 1.4rem; padding-bottom: 2rem;"));
        return container;
    }

    private Widget buildSqlScriptUploadCard() {
        Header cardTitle = Header.of(3, "📄 Migrar desde Script SQL de PostgreSQL (.sql)");
        cardTitle.modifier(new Modifier().style("margin: 0 0 0.4rem 0; font-size: 1.15rem; font-weight: 700; color: var(--text-main);"));

        Paragraph hint = Paragraph.of("Suba un archivo .sql (DDL CREATE TABLE, ALTER TABLE, CREATE INDEX e INSERT/COPY) o pegue el contenido SQL. JettraStore analizará las tablas y creará la base de datos, buckets, índices y registros automáticamente.");
        hint.modifier(new Modifier().style("color: var(--text-muted); font-size: 0.85rem; margin: 0 0 1rem 0;"));

        List<Widget> children = new ArrayList<>();
        children.add(cardTitle);
        children.add(hint);

        if (loadedSqlName != null && !loadedSqlName.isBlank()) {
            Badge loadedBadge = Badge.of("📎 Script cargado en memoria: " + loadedSqlName);
            loadedBadge.modifier(new Modifier().style("display: inline-block; margin-bottom: 0.85rem; background: rgba(16, 185, 129, 0.16); border: 1px solid #10b981; color: #34d399; padding: 0.35rem 0.75rem; border-radius: 6px; font-weight: 700; font-size: 0.82rem;"));
            children.add(loadedBadge);
        }

        FileUpload sqlUpload = FileUpload.file("sql_file", "Seleccionar Script SQL (.sql)", ".sql,.txt");

        String targetDbDefault = (config.getTargetDatabase() != null && !config.getTargetDatabase().isBlank())
                ? config.getTargetDatabase() : "";
        Div colTargetDb = FluxUi.fieldColumn("Base de Datos Destino en JettraStore (opcional)",
                FluxUi.textInput("targetDatabase", targetDbDefault, "Auto-detectar del script o nombre archivo", false), null);
        Dropdown sqlEngineSelect = FluxUi.dropdown("targetEngine", PostgresConnectionConfig.SUPPORTED_JETTRA_ENGINES, config.getTargetEngine());
        sqlEngineSelect.modifier(new Modifier().cssClass("app-input").attribute("name", "targetEngine")
                .attribute("id", "sql-target-engine").attribute("data-global-engine-select", "true"));
        Div colTargetEngine = FluxUi.fieldColumn("Motor Destino JettraStore", sqlEngineSelect, null);
        Div colPkg = FluxUi.fieldColumn("Paquete Java Backend (.zip)",
                FluxUi.textInput("backendPackageName", config.getBackendPackageName(), "com.example.jettra.backend", false), null);

        Div uploadRow = Div.of(
                Div.of(sqlUpload),
                colTargetDb,
                colTargetEngine,
                colPkg
        );
        uploadRow.modifier(new Modifier().style("display: grid; grid-template-columns: repeat(auto-fit, minmax(210px, 1fr)); gap: 1rem; margin-bottom: 1rem; align-items: end;"));

        String previewVal = (loadedSqlContent != null && !loadedSqlContent.isBlank()) ? loadedSqlContent : "";
        TextArea sqlTextArea = FluxUi.textArea("sql_content", previewVal, 6, false,
                "width: 100%; box-sizing: border-box;");
        sqlTextArea.modifier(new Modifier().attribute("placeholder",
                "-- Opcional: pegue aquí su script SQL si no adjunta archivo...\nCREATE TABLE clientes (id SERIAL PRIMARY KEY, nombre VARCHAR(120) NOT NULL, saldo NUMERIC(12,2));"));
        Div sqlEditorCol = FluxUi.fieldColumn("Contenido SQL (opcional si adjunta archivo .sql)", sqlTextArea, "margin-bottom: 1rem;");

        TextInput backendCheck = FluxUi.textInput("generateBackend", config.isGenerateBackend() ? "true" : "false", "", false);
        backendCheck.modifier(new Modifier().attribute("type", "checkbox").style("margin-left: 0.5rem;"));
        Div checkBackend = Div.of(Text.of("📦 Generar Backend Java 25+ (.zip)"), backendCheck);
        checkBackend.modifier(new Modifier().style("display: flex; align-items: center; font-size: 0.88rem; font-weight: 600; margin-bottom: 0.9rem;"));

        Button btnAnalyzeSql = Button.of("🔍 Analizar Script SQL");
        btnAnalyzeSql.modifier(new Modifier()
                .cssClass("app-btn-secondary")
                .attribute("type", "submit")
                .attribute("name", "action")
                .attribute("value", "analyze_sql")
                .style("padding: 0.72rem 1.3rem; font-size: 0.92rem; font-weight: 700; cursor: pointer; background: #0284c7; color: white; border: none; border-radius: 6px;"));

        Button btnMigrateSql = Button.of("🚀 Analizar y Crear Base de Datos en JettraStore");
        btnMigrateSql.modifier(new Modifier()
                .cssClass("app-btn-primary")
                .attribute("type", "submit")
                .attribute("name", "action")
                .attribute("value", "migrate_sql")
                .style("padding: 0.72rem 1.5rem; font-size: 0.92rem; font-weight: 700; cursor: pointer; background: #4f46e5; color: white; border: none; border-radius: 6px;"));

        Button btnClearSql = Button.of("🧹 Limpiar");
        btnClearSql.modifier(new Modifier()
                .cssClass("app-btn-secondary")
                .attribute("id", "btn-clear-sql")
                .attribute("type", "submit")
                .attribute("name", "action")
                .attribute("value", "clear")
                .attribute("formnovalidate", "formnovalidate")
                .style("padding: 0.72rem 1.2rem; font-size: 0.92rem; font-weight: 700; cursor: pointer; background: #475569; color: white; border: none; border-radius: 6px;"));

        Div buttonsRow = Div.of(btnAnalyzeSql, btnMigrateSql, btnClearSql);
        buttonsRow.modifier(new Modifier().style("display: flex; gap: 0.85rem; flex-wrap: wrap; align-items: center; padding-top: 0.5rem; border-top: 1px solid var(--border-color);"));

        Form sqlForm = Form.of(uploadRow, sqlEditorCol, checkBackend, buttonsRow)
                .action("/migrator")
                .method("POST");
        sqlForm.modifier(new Modifier()
                .attribute("id", "migrator-sql-form")
                .attribute("enctype", "multipart/form-data"));

        children.add(sqlForm);

        Div card = Div.of(children.toArray(new Widget[0]));
        card.modifier(new Modifier().cssClass("ui-card").style("border-left: 4px solid #4f46e5;"));
        return card;
    }

    private Widget buildConnectionFormCard() {
        Header cardTitle = Header.of(3, "🔌 Parámetros de Conexión PostgreSQL y Destino JettraStore");
        cardTitle.modifier(new Modifier().style("margin: 0 0 1rem 0; font-size: 1.15rem; font-weight: 700; color: var(--text-main);"));

        // Fila 1: Host, Puerto, Base de datos origen, Esquema
        Div colHost = FluxUi.fieldColumn("Servidor Host PostgreSQL", FluxUi.textInput("host", config.getHost(), "127.0.0.1", true), null);
        Div colPort = FluxUi.fieldColumn("Puerto", FluxUi.textInput("port", String.valueOf(config.getPort()), "5432", true), null);

        // Selector o campo de Base de Datos Origen
        Div colDb;
        if (!discoveredDatabases.isEmpty()) {
            List<String> dbOpts = new ArrayList<>(discoveredDatabases);
            String currentDb = config.getDatabase();
            if (currentDb == null || currentDb.isBlank() || !dbOpts.contains(currentDb)) {
                currentDb = dbOpts.get(0);
            }
            Widget dbWidget = FluxUi.dropdown("database", dbOpts, currentDb);
            colDb = FluxUi.fieldColumn("Base de Datos Origen (" + discoveredDatabases.size() + " detectadas)", dbWidget, null);
        } else {
            String dbVal = (config.getDatabase() != null && !config.getDatabase().isBlank()) ? config.getDatabase() : "postgres";
            colDb = FluxUi.fieldColumn("Base de Datos Origen", FluxUi.textInput("database", dbVal, "postgres", true), null);
        }

        // Selector o campo de Esquema PostgreSQL
        Div colSchema;
        if (!discoveredSchemas.isEmpty()) {
            List<String> scOpts = new ArrayList<>(discoveredSchemas);
            String currentSc = config.getSchema();
            if (currentSc == null || currentSc.isBlank() || !scOpts.contains(currentSc)) {
                currentSc = scOpts.contains("public") ? "public" : scOpts.get(0);
            }
            Widget scWidget = FluxUi.dropdown("schema", scOpts, currentSc);
            colSchema = FluxUi.fieldColumn("Esquema (" + discoveredSchemas.size() + " detectados)", scWidget, null);
        } else {
            String scVal = (config.getSchema() != null && !config.getSchema().isBlank()) ? config.getSchema() : "public";
            colSchema = FluxUi.fieldColumn("Esquema PostgreSQL", FluxUi.textInput("schema", scVal, "public", true), null);
        }

        Div row1 = Div.of(colHost, colPort, colDb, colSchema);
        row1.modifier(new Modifier().style("display: grid; grid-template-columns: repeat(auto-fit, minmax(200px, 1fr)); gap: 1rem; margin-bottom: 1rem;"));

        // Panel visual informativo de Bases de Datos y Esquemas descubiertos
        Div discoveryPanel = null;
        if (!discoveredDatabases.isEmpty()) {
            List<Widget> badges = new ArrayList<>();
            badges.add(Div.of(Text.of("🗄️ Bases en PostgreSQL:")).modifier(new Modifier().style("font-size: 0.85rem; font-weight: 700; margin-right: 0.5rem; color: var(--text-main); align-self: center;")));
            String currentDb = config.getDatabase();
            for (String dbName : discoveredDatabases) {
                boolean isSelected = dbName.equalsIgnoreCase(currentDb);
                Badge b = Badge.of((isSelected ? "⭐ " : "📦 ") + dbName + (isSelected ? " [Seleccionada]" : ""));
                b.modifier(new Modifier().style(isSelected
                        ? "background: #0284c7; color: white; font-weight: 700; padding: 0.35rem 0.75rem; border-radius: 6px; font-size: 0.82rem;"
                        : "background: var(--bg-hover); color: var(--text-muted); padding: 0.35rem 0.75rem; border-radius: 6px; font-size: 0.82rem; border: 1px solid var(--border-color);"));
                badges.add(b);
            }
            if (!discoveredSchemas.isEmpty()) {
                badges.add(Div.of(Text.of(" | 📑 Esquemas en " + (currentDb != null ? currentDb : "BD") + ":")).modifier(new Modifier().style("font-size: 0.85rem; font-weight: 700; margin: 0 0.5rem; color: var(--text-main); align-self: center;")));
                String currentSchema = config.getSchema();
                for (String scName : discoveredSchemas) {
                    boolean isSelected = scName.equalsIgnoreCase(currentSchema);
                    Badge b = Badge.of((isSelected ? "✔ " : "") + scName);
                    b.modifier(new Modifier().style(isSelected
                            ? "background: #10b981; color: white; font-weight: 700; padding: 0.3rem 0.6rem; border-radius: 6px; font-size: 0.8rem;"
                            : "background: var(--bg-hover); color: var(--text-muted); padding: 0.3rem 0.6rem; border-radius: 6px; font-size: 0.8rem; border: 1px solid var(--border-color);"));
                    badges.add(b);
                }
            }
            discoveryPanel = Div.of(badges.toArray(new Widget[0]));
            discoveryPanel.modifier(new Modifier().style("display: flex; flex-wrap: wrap; gap: 0.5rem; align-items: center; margin-bottom: 1.2rem; padding: 0.8rem 1rem; background: var(--bg-hover); border-radius: 8px; border: 1px solid var(--border-color);"));
        }

        // Fila 2: Usuario, Contraseña, Base de datos JettraStore destino, Motor JettraStore
        Div colUser = FluxUi.fieldColumn("Usuario PostgreSQL", FluxUi.textInput("user", config.getUser(), "postgres", true), null);
        Div colPass = FluxUi.fieldColumn("Contraseña", FluxUi.passwordInput("password", "••••••••", false), null);
        Div colTargetDb = FluxUi.fieldColumn("Base de Datos Destino JettraStore", FluxUi.textInput("targetDatabase", config.getTargetDatabase(), "migrated_db", true), null);
        Dropdown pgEngineSelect = FluxUi.dropdown("targetEngine", PostgresConnectionConfig.SUPPORTED_JETTRA_ENGINES, config.getTargetEngine());
        pgEngineSelect.modifier(new Modifier().cssClass("app-input").attribute("name", "targetEngine")
                .attribute("id", "pg-target-engine").attribute("data-global-engine-select", "true"));
        Div colTargetEngine = FluxUi.fieldColumn("Motor Destino JettraStore", pgEngineSelect, null);

        Div row2 = Div.of(colUser, colPass, colTargetDb, colTargetEngine);
        row2.modifier(new Modifier().style("display: grid; grid-template-columns: repeat(auto-fit, minmax(200px, 1fr)); gap: 1rem; margin-bottom: 1rem;"));

        // Fila 3: Paquete Backend, Opciones (SSL, Generar Backend)
        Div colPkg = FluxUi.fieldColumn("Paquete Java Backend (.zip)", FluxUi.textInput("backendPackageName", config.getBackendPackageName(), "com.example.jettra.backend", false), null);

        TextInput sslInput = FluxUi.textInput("ssl", config.isSsl() ? "true" : "false", "", false);
        sslInput.modifier(new Modifier().attribute("type", "checkbox").style("margin-left: 0.5rem;"));
        Div checkSsl = Div.of(
                FluxUi.fieldLabel("Opciones de Red"),
                Div.of(Text.of("🔒 Conexión SSL"), sslInput).modifier(new Modifier().style("display: flex; align-items: center; height: 38px; font-size: 0.88rem; font-weight: 600;"))
        );

        TextInput backendInput = FluxUi.textInput("generateBackend", config.isGenerateBackend() ? "true" : "false", "", false);
        backendInput.modifier(new Modifier().attribute("type", "checkbox").style("margin-left: 0.5rem;"));
        Div checkBackend = Div.of(
                FluxUi.fieldLabel("Artefacto"),
                Div.of(Text.of("📦 Generar Backend (.zip)"), backendInput).modifier(new Modifier().style("display: flex; align-items: center; height: 38px; font-size: 0.88rem; font-weight: 600;"))
        );

        Div row3 = Div.of(colPkg, checkSsl, checkBackend);
        row3.modifier(new Modifier().style("display: grid; grid-template-columns: 2fr 1fr 1fr; gap: 1rem; margin-bottom: 1.5rem; align-items: flex-end;"));

        // Botones de Acción
        Button btnConnect = Button.of("🔌 Conectar y Listar BDs");
        btnConnect.modifier(new Modifier()
                .cssClass("app-btn-secondary")
                .attribute("type", "submit")
                .attribute("name", "action")
                .attribute("value", "connect")
                .style("padding: 0.75rem 1.4rem; font-size: 0.95rem; font-weight: 700; cursor: pointer; background: #059669; color: white; border: none; border-radius: 6px;"));

        Button btnAnalyze = Button.of("🔍 Analizar Esquema");
        btnAnalyze.modifier(new Modifier()
                .cssClass("app-btn-secondary")
                .attribute("type", "submit")
                .attribute("name", "action")
                .attribute("value", "analyze")
                .style("padding: 0.75rem 1.4rem; font-size: 0.95rem; font-weight: 700; cursor: pointer; background: #0284c7; color: white; border: none; border-radius: 6px;"));

        Button btnMigrate = Button.of("🚀 Iniciar Migración Completa");
        btnMigrate.modifier(new Modifier()
                .cssClass("app-btn-primary")
                .attribute("type", "submit")
                .attribute("name", "action")
                .attribute("value", "migrate")
                .style("padding: 0.75rem 1.6rem; font-size: 0.95rem; font-weight: 700; cursor: pointer; background: #4f46e5; color: white; border: none; border-radius: 6px;"));

        Button btnDryRun = Button.of("🧪 Simulación (Dry-Run)");
        btnDryRun.modifier(new Modifier()
                .cssClass("app-btn-secondary")
                .attribute("type", "submit")
                .attribute("name", "action")
                .attribute("value", "dry-run")
                .style("padding: 0.75rem 1.2rem; font-size: 0.95rem; font-weight: 600; cursor: pointer; border-radius: 6px;"));

        Button btnClearPg = Button.of("🧹 Limpiar");
        btnClearPg.modifier(new Modifier()
                .cssClass("app-btn-secondary")
                .attribute("id", "btn-clear-pg")
                .attribute("type", "submit")
                .attribute("name", "action")
                .attribute("value", "clear")
                .attribute("formnovalidate", "formnovalidate")
                .style("padding: 0.75rem 1.2rem; font-size: 0.95rem; font-weight: 700; cursor: pointer; background: #475569; color: white; border: none; border-radius: 6px;"));

        Div buttonsRow = Div.of(btnConnect, btnAnalyze, btnMigrate, btnDryRun, btnClearPg);
        buttonsRow.modifier(new Modifier().style("display: flex; gap: 1rem; flex-wrap: wrap; align-items: center; padding-top: 0.5rem; border-top: 1px solid var(--border-color);"));

        Form form = (discoveryPanel != null)
                ? Form.of(row1, discoveryPanel, row2, row3, buttonsRow).action("/migrator").method("POST")
                : Form.of(row1, row2, row3, buttonsRow).action("/migrator").method("POST");
        form.modifier(new Modifier().attribute("id", "migrator-pg-form"));

        Div card = Div.of(cardTitle, form);
        card.modifier(new Modifier().cssClass("ui-card"));
        return card;
    }

    private Widget buildProgressCard() {
        boolean hasProgress = progress != null;
        boolean runningNow = hasProgress && progress.isRunning();
        boolean cancelledNow = hasProgress && progress.isCancelled();
        int pct = hasProgress ? progress.getPercentComplete() : 0;
        int tablesMigrated = hasProgress ? progress.getTablesMigrated() : 0;
        int totalTables = hasProgress ? progress.getTotalTables() : 0;
        long recordsMigrated = hasProgress ? progress.getRecordsMigrated() : 0;
        long totalRecords = hasProgress ? progress.getTotalRecords() : 0;
        long elapsedMs = hasProgress ? progress.getElapsedMs() : 0;
        String currentTbl = hasProgress && progress.getCurrentTable() != null && !progress.getCurrentTable().isBlank()
                ? progress.getCurrentTable() : "-";

        String statusLabel = runningNow
                ? "⏳ En ejecución..."
                : (cancelledNow ? "⏹️ Detenida por el usuario"
                : (hasProgress && progress.isHasErrors() ? "⚠️ Finalizada con advertencias"
                : (hasProgress && progress.isCompleted() ? "✅ Completada" : "Listo")));
        String statusBg = runningNow
                ? "rgba(2,132,199,0.2); border: 1px solid #0284c7; color: #38bdf8;"
                : (cancelledNow ? "rgba(245,158,11,0.2); border: 1px solid #f59e0b; color: #fbbf24;"
                : "rgba(16,185,129,0.2); border: 1px solid #10b981; color: #34d399;");

        Badge statusBadge = Badge.of(statusLabel);
        statusBadge.modifier(new Modifier().attribute("id", "migrator-status-badge")
                .style("padding: 0.3rem 0.7rem; border-radius: 6px; font-weight: 700; font-size: 0.82rem; background: " + statusBg));

        Header title = Header.of(3, "📊 Estado de Ejecución y Métricas de Migración");
        title.modifier(new Modifier().style("margin: 0; font-size: 1.15rem; font-weight: 700;"));
        Div titleBar = Div.of(title, statusBadge);
        titleBar.modifier(new Modifier().style("display: flex; justify-content: space-between; align-items: center; gap: 0.8rem; flex-wrap: wrap; margin-bottom: 1rem;"));

        // Badges de métricas
        Div tablesVal = Div.of(Text.of(tablesMigrated + " / " + totalTables));
        tablesVal.modifier(new Modifier().attribute("id", "migrator-tables-metric").style("font-size: 1.3rem; font-weight: 800; color: #0284c7;"));
        Div badgeTables = Div.of(
                Div.of(Text.of("Tablas Migradas")).modifier(new Modifier().style("font-size: 0.75rem; color: var(--text-muted); text-transform: uppercase;")),
                tablesVal
        );
        badgeTables.modifier(new Modifier().style("padding: 0.8rem; background: var(--bg-hover); border-radius: 8px; text-align: center;"));

        Div recordsVal = Div.of(Text.of(recordsMigrated + " / " + totalRecords));
        recordsVal.modifier(new Modifier().attribute("id", "migrator-records-metric").style("font-size: 1.3rem; font-weight: 800; color: #10b981;"));
        Div badgeRecords = Div.of(
                Div.of(Text.of("Registros Transferidos")).modifier(new Modifier().style("font-size: 0.75rem; color: var(--text-muted); text-transform: uppercase;")),
                recordsVal
        );
        badgeRecords.modifier(new Modifier().style("padding: 0.8rem; background: var(--bg-hover); border-radius: 8px; text-align: center;"));

        Div timeVal = Div.of(Text.of(elapsedMs + " ms"));
        timeVal.modifier(new Modifier().attribute("id", "migrator-elapsed-metric").style("font-size: 1.3rem; font-weight: 800; color: var(--text-main);"));
        Div badgeTime = Div.of(
                Div.of(Text.of("Tiempo")).modifier(new Modifier().style("font-size: 0.75rem; color: var(--text-muted); text-transform: uppercase;")),
                timeVal
        );
        badgeTime.modifier(new Modifier().style("padding: 0.8rem; background: var(--bg-hover); border-radius: 8px; text-align: center;"));

        Div curTableVal = Div.of(Text.of(currentTbl));
        curTableVal.modifier(new Modifier().attribute("id", "migrator-current-table").style("font-size: 1.05rem; font-weight: 700; color: #a78bfa; word-break: break-word;"));
        Div badgeCurrent = Div.of(
                Div.of(Text.of("Bucket Actual")).modifier(new Modifier().style("font-size: 0.75rem; color: var(--text-muted); text-transform: uppercase;")),
                curTableVal
        );
        badgeCurrent.modifier(new Modifier().style("padding: 0.8rem; background: var(--bg-hover); border-radius: 8px; text-align: center;"));

        Div metricsRow = Div.of(badgeTables, badgeRecords, badgeTime, badgeCurrent);
        metricsRow.modifier(new Modifier().style("display: grid; grid-template-columns: repeat(auto-fit, minmax(155px, 1fr)); gap: 1rem; margin-bottom: 1.1rem;"));

        // Barra de progreso con porcentaje visible
        Div progressPctLabel = Div.of(Text.of("Progreso: " + pct + "%"));
        progressPctLabel.modifier(new Modifier().attribute("id", "migrator-progress-pct")
                .style("font-size: 0.82rem; font-weight: 700; color: var(--text-main); margin-bottom: 0.35rem;"));

        Div progressBar = Div.of();
        progressBar.modifier(new Modifier().attribute("id", "migrator-progress-bar")
                .style("width: " + pct + "%; height: 100%; background: linear-gradient(90deg, #0284c7, #10b981); border-radius: 6px; transition: width 0.25s ease;"));
        Div progressTrack = Div.of(progressBar);
        progressTrack.modifier(new Modifier().style("width: 100%; height: 14px; background: var(--border-color); border-radius: 6px; overflow: hidden; margin-bottom: 1rem;"));

        // Acciones del progreso: Detener Migración + Descargar ZIP
        Button btnStop = Button.of("⏹️ Detener Migración");
        btnStop.modifier(new Modifier()
                .cssClass("app-btn-danger")
                .attribute("id", "btn-stop-migration")
                .attribute("type", "submit")
                .attribute("name", "action")
                .attribute("value", "stop_migration")
                .style("background: #dc2626; color: white; padding: 0.72rem 1.35rem; font-size: 0.92rem; font-weight: 700; border: none; border-radius: 8px; cursor: pointer;"
                        + (runningNow ? "" : " display: none;")));
        Form stopForm = Form.of(btnStop).action("/migrator").method("POST");
        stopForm.modifier(new Modifier().attribute("id", "migrator-stop-form").style("display: inline-block; margin: 0;"));

        boolean showDownload = canDownloadZip || (hasProgress && progress.getGeneratedZipBytes() != null);
        Link downloadLink = Link.of("/api/migrator/download", "📦 Descargar Proyecto Backend (.zip)");
        downloadLink.modifier(new Modifier()
                .cssClass("app-btn-primary")
                .attribute("id", "migrator-download-zip-link")
                .style("background: #10b981; color: white; padding: 0.8rem 1.6rem; font-size: 1rem; font-weight: 700; text-decoration: none; border-radius: 8px; align-items: center; gap: 0.5rem; display: "
                        + (showDownload ? "inline-flex;" : "none;")));

        Div actionContainer = Div.of(stopForm, downloadLink);
        actionContainer.modifier(new Modifier().style("display: flex; flex-wrap: wrap; gap: 0.85rem; align-items: center; margin-bottom: 1rem;"));

        // Terminal de logs
        StringBuilder logSb = new StringBuilder();
        if (hasProgress) {
            for (String log : progress.getLogs()) {
                logSb.append(log).append("\n");
            }
        }
        TextArea logArea = TextArea.of(logSb.toString());
        logArea.modifier(new Modifier()
                .attribute("id", "migrator-logs-area")
                .attribute("readonly", "true")
                .style("width: 100%; height: 180px; font-family: monospace; font-size: 0.84rem; background: #0f172a; color: #38bdf8; padding: 0.8rem; border-radius: 8px; border: 1px solid #1e293b; resize: vertical; box-sizing: border-box;"));

        Div card = Div.of(
                titleBar,
                metricsRow,
                progressPctLabel,
                progressTrack,
                actionContainer,
                Div.of(Text.of("📜 Consola de Actividad")).modifier(new Modifier().style("font-size: 0.85rem; font-weight: 700; margin-bottom: 0.4rem; color: var(--text-muted);")),
                logArea
        );
        card.modifier(new Modifier()
                .cssClass("ui-card")
                .attribute("id", "migrator-live-progress-wrapper")
                .style("border-left: 4px solid #10b981;" + (hasProgress ? "" : " display: none;")));
        return card;
    }

    private Widget buildIntrospectionCard() {
        Header title = Header.of(3, "🗂️ Estructura y Mapeo de Tablas PostgreSQL a JettraStore");
        title.modifier(new Modifier().style("margin: 0 0 0.75rem 0; font-size: 1.15rem; font-weight: 700;"));

        boolean isSqlMode = loadedSqlContent != null && !loadedSqlContent.isBlank();
        String targetDb = (config.getTargetDatabase() != null && !config.getTargetDatabase().isBlank())
                ? config.getTargetDatabase()
                : (introspection.getDatabase() != null ? introspection.getDatabase() : "migrated_db");
        String targetEngineDefault = (config.getTargetEngine() != null && !config.getTargetEngine().isBlank())
                ? config.getTargetEngine() : "DOCUMENT";

        List<Widget> formChildren = new ArrayList<>();
        formChildren.add(FluxUi.hidden("action", isSqlMode ? "migrate_sql" : "migrate"));
        formChildren.add(FluxUi.hidden("targetDatabase", targetDb));
        formChildren.add(FluxUi.hidden("targetEngine", targetEngineDefault)
                .modifier(new Modifier().attribute("id", "mapping-hidden-target-engine")));
        formChildren.add(FluxUi.hidden("backendPackageName", config.getBackendPackageName()));
        formChildren.add(FluxUi.hidden("generateBackend", String.valueOf(config.isGenerateBackend())));
        if (!isSqlMode) {
            formChildren.add(FluxUi.hidden("host", config.getHost()));
            formChildren.add(FluxUi.hidden("port", String.valueOf(config.getPort())));
            formChildren.add(FluxUi.hidden("database", config.getDatabase()));
            formChildren.add(FluxUi.hidden("schema", config.getSchema()));
            formChildren.add(FluxUi.hidden("user", config.getUser()));
            formChildren.add(FluxUi.hidden("password", config.getPassword()));
            formChildren.add(FluxUi.hidden("ssl", String.valueOf(config.isSsl())));
        }

        Div quickBar = Div.of(
                Badge.of((isSqlMode ? "📄 Origen: " + (loadedSqlName != null ? loadedSqlName : "Script SQL")
                        : "🗄️ Esquema JDBC: " + targetDb)
                        + " • " + introspection.getTables().size() + " tabla(s) • "
                        + introspection.getTotalRows() + " registro(s) listos")
                        .modifier(new Modifier().style("background: rgba(2,132,199,0.18); border: 1px solid #0284c7; color: #38bdf8; padding: 0.4rem 0.8rem; border-radius: 6px; font-weight: 700; font-size: 0.82rem;"))
//                ,
//                FluxUi.submitButton("🚀 Crear Base de Datos '" + targetDb + "' en JettraStore ahora",
//                        "app-btn-primary",
//                        "padding: 0.65rem 1.25rem; font-size: 0.9rem; font-weight: 700; background: #10b981; border: none; color: white; border-radius: 6px; cursor: pointer;")
        );
        quickBar.modifier(new Modifier().style("display: flex; flex-wrap: wrap; align-items: center; justify-content: space-between; gap: 0.8rem; padding: 0.8rem 1rem; margin-bottom: 1rem; background: var(--bg-hover); border-radius: 8px; border: 1px solid var(--border-color);"));
        formChildren.add(quickBar);

        List<Widget> tableCards = new ArrayList<>();
        for (PostgresTableMeta table : introspection.getTables()) {
            Div tableCard = buildTableDetailCard(table);
            tableCards.add(tableCard);
        }

        Div tablesContainer = Div.of(tableCards.toArray(new Widget[0]));
        tablesContainer.modifier(new Modifier().style("display: flex; flex-direction: column; gap: 1rem;"));
        formChildren.add(tablesContainer);

        Form mappingForm = Form.of(formChildren.toArray(new Widget[0]))
                .action("/migrator")
                .method("POST");
        mappingForm.modifier(new Modifier().attribute("id", "migrator-mapping-form"));

        Div card = Div.of(title, mappingForm);
        card.modifier(new Modifier().cssClass("ui-card").attribute("id", "migrator-introspection-card"));
        return card;
    }

    private Div buildTableDetailCard(PostgresTableMeta table) {
        String tableName = table.getTableName();
        boolean hasOverride = config.getTableEngineOverrides() != null
                && config.getTableEngineOverrides().keySet().stream().anyMatch(k -> k.equalsIgnoreCase(tableName));
        String selectedTableEngine = config.resolveEngineForTable(tableName);

        Header tblHeader = Header.of(4, "📋 Tabla: " + tableName + " ➔ Bucket: " + tableName + " / Record: " + table.getJavaClassName());
        tblHeader.modifier(new Modifier().style("margin: 0 0 0.3rem 0; font-size: 1rem; font-weight: 700; color: #0284c7;"));

        Paragraph summary = Paragraph.of(table.getRowCount() + " registros detectados | " + table.getColumns().size() + " columnas | " + table.getIndexes().size() + " índices");
        summary.modifier(new Modifier().style("margin: 0; font-size: 0.84rem; color: var(--text-muted);"));

        Div leftTitle = Div.of(tblHeader, summary);

        Dropdown tableEngineDropdown = FluxUi.dropdown(
                "tableEngine_" + tableName,
                PostgresConnectionConfig.SUPPORTED_JETTRA_ENGINES,
                selectedTableEngine
        );
        tableEngineDropdown.modifier(new Modifier()
                .cssClass("app-input")
                .attribute("name", "tableEngine_" + tableName)
                .attribute("id", "tableEngine_" + tableName.replaceAll("[^a-zA-Z0-9_-]", "_"))
                .attribute("data-table-engine-select", "true")
                .attribute("data-table-name", tableName)
                .attribute("data-overridden", String.valueOf(hasOverride))
                .style("min-width: 190px; font-weight: 700;"));
        Div rightEngineSelector = FluxUi.fieldColumn("Motor Bucket Destino (" + tableName + ")", tableEngineDropdown, "min-width: 210px;");

        Div tableHeaderBar = Div.of(leftTitle, rightEngineSelector);
        tableHeaderBar.modifier(new Modifier().style("display: flex; justify-content: space-between; align-items: center; flex-wrap: wrap; gap: 0.8rem; margin-bottom: 0.8rem; padding-bottom: 0.6rem; border-bottom: 1px solid var(--border-color);"));

        // Tabla de Columnas
        List<Widget> rows = new ArrayList<>();
        Div thRow = Div.of(
                Div.of(Text.of("Columna")).modifier(new Modifier().style("font-weight: 700;")),
                Div.of(Text.of("Tipo PostgreSQL")).modifier(new Modifier().style("font-weight: 700;")),
                Div.of(Text.of("Tipo Java")).modifier(new Modifier().style("font-weight: 700;")),
                Div.of(Text.of("Tipo JettraStore")).modifier(new Modifier().style("font-weight: 700;")),
                Div.of(Text.of("PK / Nulo")).modifier(new Modifier().style("font-weight: 700;")),
                Div.of(Text.of("Regla JettraRules")).modifier(new Modifier().style("font-weight: 700;"))
        );
        thRow.modifier(new Modifier().style("display: grid; grid-template-columns: 2fr 1.5fr 1.5fr 1.5fr 1fr 2fr; gap: 0.5rem; padding: 0.4rem 0.6rem; background: var(--bg-hover); font-size: 0.82rem; border-radius: 4px;"));
        rows.add(thRow);

        for (PostgresColumnMeta col : table.getColumns()) {
            String pkNull = (col.isPrimaryKey() ? "🔑 PK " : "") + (col.isNullable() ? "NULL" : "NOT NULL");
            Div r = Div.of(
                    Div.of(Text.of(col.getColumnName())).modifier(new Modifier().style("font-family: monospace; font-weight: 600;")),
                    Div.of(Text.of(col.getDataType())).modifier(new Modifier().style("color: var(--text-muted);")),
                    Div.of(Text.of(col.getJavaType())).modifier(new Modifier().style("color: #10b981; font-weight: 600;")),
                    Div.of(Text.of(col.getJettraStoreType())).modifier(new Modifier().style("color: #0284c7; font-weight: 600;")),
                    Div.of(Text.of(pkNull)).modifier(new Modifier().style("font-size: 0.78rem; font-weight: 600;")),
                    Div.of(Text.of(col.getJettraRuleAnnotation() != null ? col.getJettraRuleAnnotation().replace("\n", " ") : "-")).modifier(new Modifier().style("color: #f59e0b; font-size: 0.8rem;"))
            );
            r.modifier(new Modifier().style("display: grid; grid-template-columns: 2fr 1.5fr 1.5fr 1.5fr 1fr 2fr; gap: 0.5rem; padding: 0.4rem 0.6rem; border-bottom: 1px solid var(--border-color); font-size: 0.82rem; align-items: center;"));
            rows.add(r);
        }

        Div tableWrapper = Div.of(rows.toArray(new Widget[0]));
        tableWrapper.modifier(new Modifier().style("display: flex; flex-direction: column; gap: 0.2rem; margin-bottom: 0.8rem;"));

        // Índices detectados
        List<Widget> idxBadges = new ArrayList<>();
        idxBadges.add(Div.of(Text.of("Índices equivalentes:")).modifier(new Modifier().style("font-size: 0.82rem; font-weight: 600; margin-right: 0.5rem;")));
        for (PostgresIndexMeta idx : table.getIndexes()) {
            Badge b = Badge.of("📌 " + idx.getIndexName() + " (" + idx.getColumnName() + " ➔ " + idx.getIndexType() + ")");
            b.modifier(new Modifier().style("background: #0284c7; color: white; font-size: 0.75rem; padding: 0.2rem 0.5rem; border-radius: 4px;"));
            idxBadges.add(b);
        }
        Div idxRow = Div.of(idxBadges.toArray(new Widget[0]));
        idxRow.modifier(new Modifier().style("display: flex; gap: 0.4rem; flex-wrap: wrap; align-items: center;"));

        Div card = Div.of(tableHeaderBar, tableWrapper, idxRow);
        card.modifier(new Modifier().style("padding: 1rem; border: 1px solid var(--border-color); border-radius: 8px; background: var(--bg-card);"));
        return card;
    }

    private Widget buildMigratorClientScript() {
        return RawScript.of("""
                (function() {
                    // 0. Alternar pestañas en /migrator (Script SQL predeterminado vs Conexión JDBC colapsada)
                    const tabButtons = document.querySelectorAll('[data-migrator-tab-btn]');
                    const tabPanels = document.querySelectorAll('[data-migrator-tab-panel]');
                    function activateMigratorTab(tabId) {
                        tabButtons.forEach(btn => {
                            const isSelected = btn.getAttribute('data-migrator-tab-btn') === tabId;
                            btn.setAttribute('aria-selected', String(isSelected));
                            btn.style.background = isSelected ? (tabId === 'sql' ? '#4f46e5' : '#0284c7') : 'var(--bg-hover)';
                            btn.style.color = isSelected ? 'white' : 'var(--text-muted)';
                        });
                        tabPanels.forEach(panel => {
                            const show = panel.getAttribute('data-migrator-tab-panel') === tabId;
                            panel.style.display = show ? 'block' : 'none';
                        });
                    }
                    tabButtons.forEach(btn => {
                        btn.addEventListener('click', () => {
                            activateMigratorTab(btn.getAttribute('data-migrator-tab-btn'));
                        });
                    });

                    const globalSelects = document.querySelectorAll('select[data-global-engine-select="true"]');
                    const tableSelects = () => document.querySelectorAll('select[data-table-engine-select="true"]');
                    const mappingHiddenEngine = document.getElementById('mapping-hidden-target-engine');

                    // 1. Propagar motor destino global hacia las tablas sin override manual
                    globalSelects.forEach(sel => {
                        sel.addEventListener('change', () => {
                            const val = sel.value;
                            globalSelects.forEach(other => {
                                if (other !== sel) other.value = val;
                            });
                            if (mappingHiddenEngine) mappingHiddenEngine.value = val;
                            tableSelects().forEach(tSel => {
                                if (tSel.dataset.overridden !== 'true') {
                                    tSel.value = val;
                                }
                            });
                        });
                    });

                    // 2. Marcar override individual al cambiar el selector de una tabla puntual
                    tableSelects().forEach(tSel => {
                        tSel.addEventListener('change', () => {
                            tSel.dataset.overridden = 'true';
                        });
                    });

                    // 3. Copiar overrides de tabla antes de enviar formularios SQL o JDBC
                    function appendTableOverrides(formDataOrForm, isFormData) {
                        tableSelects().forEach(tSel => {
                            if (!tSel.name) return;
                            if (isFormData) {
                                formDataOrForm.set(tSel.name, tSel.value);
                            } else {
                                let existing = formDataOrForm.querySelector('input[type="hidden"][data-synced-table-engine="' + tSel.name + '"]');
                                if (!existing) {
                                    existing = document.createElement('input');
                                    existing.type = 'hidden';
                                    existing.name = tSel.name;
                                    existing.setAttribute('data-synced-table-engine', tSel.name);
                                    formDataOrForm.appendChild(existing);
                                }
                                existing.value = tSel.value;
                            }
                        });
                    }

                    // 4. Progreso en vivo + Detención de migración vía /api/migrator/start, /status y /stop
                    const progressWrapper = document.getElementById('migrator-live-progress-wrapper');
                    const statusBadge = document.getElementById('migrator-status-badge');
                    const tablesMetric = document.getElementById('migrator-tables-metric');
                    const recordsMetric = document.getElementById('migrator-records-metric');
                    const elapsedMetric = document.getElementById('migrator-elapsed-metric');
                    const currentTableEl = document.getElementById('migrator-current-table');
                    const pctLabel = document.getElementById('migrator-progress-pct');
                    const progressBar = document.getElementById('migrator-progress-bar');
                    const logsArea = document.getElementById('migrator-logs-area');
                    const stopBtn = document.getElementById('btn-stop-migration');
                    const stopForm = document.getElementById('migrator-stop-form');
                    const zipLink = document.getElementById('migrator-download-zip-link');
                    let pollTimer = null;

                    function applyProgressStatus(st) {
                        if (!st || !progressWrapper) return;
                        progressWrapper.style.display = 'block';
                        if (tablesMetric) tablesMetric.textContent = (st.tablesMigrated || 0) + ' / ' + (st.totalTables || 0);
                        if (recordsMetric) recordsMetric.textContent = (st.recordsMigrated || 0) + ' / ' + (st.totalRecords || 0);
                        if (elapsedMetric) elapsedMetric.textContent = (st.elapsedMs || 0) + ' ms';
                        if (currentTableEl) currentTableEl.textContent = st.currentTable || '-';
                        const pct = typeof st.percentComplete === 'number' ? st.percentComplete : 0;
                        if (pctLabel) pctLabel.textContent = 'Progreso: ' + pct + '%';
                        if (progressBar) progressBar.style.width = pct + '%';
                        if (logsArea && Array.isArray(st.logs)) {
                            logsArea.value = st.logs.join('\\n');
                            logsArea.scrollTop = logsArea.scrollHeight;
                        }
                        if (zipLink) {
                            zipLink.style.display = st.canDownloadZip ? 'inline-flex' : 'none';
                        }
                        if (statusBadge) {
                            if (st.running) {
                                statusBadge.textContent = '⏳ En ejecución...';
                                statusBadge.style.borderColor = '#0284c7';
                                statusBadge.style.color = '#38bdf8';
                            } else if (st.cancelled) {
                                statusBadge.textContent = '⏹️ Detenida por el usuario';
                                statusBadge.style.borderColor = '#f59e0b';
                                statusBadge.style.color = '#fbbf24';
                            } else if (st.hasErrors) {
                                statusBadge.textContent = '⚠️ Finalizada con advertencias';
                                statusBadge.style.borderColor = '#f59e0b';
                                statusBadge.style.color = '#fbbf24';
                            } else {
                                statusBadge.textContent = '✅ Completada';
                                statusBadge.style.borderColor = '#10b981';
                                statusBadge.style.color = '#34d399';
                            }
                        }
                        if (stopBtn) {
                            stopBtn.style.display = st.running ? 'inline-block' : 'none';
                            stopBtn.disabled = false;
                        }
                        if (!st.running && pollTimer) {
                            clearInterval(pollTimer);
                            pollTimer = null;
                        }
                    }

                    function startPolling() {
                        if (pollTimer) clearInterval(pollTimer);
                        pollTimer = setInterval(async () => {
                            try {
                                const r = await fetch('/api/migrator/status', { headers: { 'Accept': 'application/json' } });
                                if (r.ok) {
                                    const st = await r.json();
                                    applyProgressStatus(st);
                                }
                            } catch (e) {}
                        }, 400);
                    }

                    const asyncActions = new Set(['migrate_sql', 'migrate', 'dry-run']);
                    ['migrator-sql-form', 'migrator-pg-form', 'migrator-mapping-form'].forEach(formId => {
                        const form = document.getElementById(formId);
                        if (!form) return;
                        form.addEventListener('submit', async (ev) => {
                            const submitter = ev.submitter;
                            const actionVal = (submitter && submitter.name === 'action')
                                    ? submitter.value
                                    : (form.querySelector('input[name="action"]')?.value || '');
                            if (formId !== 'migrator-mapping-form') {
                                appendTableOverrides(form, false);
                            }
                            if (!asyncActions.has((actionVal || '').toLowerCase())) {
                                return; // clear, analyze, analyze_sql, connect usan submit normal
                            }
                            if (typeof window.fetch !== 'function' || typeof window.FormData !== 'function') {
                                return;
                            }
                            ev.preventDefault();
                            const fd = new FormData(form);
                            fd.set('action', actionVal);
                            appendTableOverrides(fd, true);
                            if (progressWrapper) progressWrapper.style.display = 'block';
                            if (stopBtn) {
                                stopBtn.style.display = 'inline-block';
                                stopBtn.disabled = false;
                            }
                            if (statusBadge) statusBadge.textContent = '⏳ En ejecución...';
                            try {
                                const res = await fetch('/api/migrator/start', { method: 'POST', body: fd });
                                if (res.ok) {
                                    const st = await res.json();
                                    applyProgressStatus(st);
                                    if (st.running) {
                                        startPolling();
                                    }
                                } else {
                                    form.submit();
                                }
                            } catch (err) {
                                form.submit();
                            }
                        });
                    });

                    if (stopForm) {
                        stopForm.addEventListener('submit', async (ev) => {
                            if (typeof window.fetch !== 'function') return;
                            ev.preventDefault();
                            if (stopBtn) stopBtn.disabled = true;
                            try {
                                const r = await fetch('/api/migrator/stop', { method: 'POST' });
                                if (r.ok) {
                                    const st = await r.json();
                                    applyProgressStatus(st);
                                }
                            } catch (e) {
                                stopForm.submit();
                            }
                        });
                    }
                })();
                """);
    }
}
