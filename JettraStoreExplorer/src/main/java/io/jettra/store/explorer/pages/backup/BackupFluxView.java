package io.jettra.store.explorer.pages.backup;

import io.jettra.flux.core.FluxView;
import io.jettra.flux.core.Modifier;
import io.jettra.flux.core.Widget;
import io.jettra.flux.widgets.Badge;
import io.jettra.flux.widgets.Datatable;
import io.jettra.flux.widgets.Div;
import io.jettra.flux.widgets.Dropdown;
import io.jettra.flux.widgets.FileUpload;
import io.jettra.flux.widgets.Form;
import io.jettra.flux.widgets.Header;
import io.jettra.flux.widgets.Link;
import io.jettra.flux.widgets.Paragraph;
import io.jettra.flux.widgets.Text;
import io.jettra.store.explorer.model.BackupSnapshotInfo;
import io.jettra.store.explorer.pages.template.FluxUi;
import io.jettra.store.explorer.plugin.JettraStorePlugin;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Gestión de Copias de Seguridad, Descarga de Respaldos y Restauración desde Archivo/Directorio en JettraFlux.
 */
public class BackupFluxView extends FluxView {

    private final String message;
    private final boolean isError;
    private final String downloadId;
    private final String scanDir;
    private final List<JettraStorePlugin.BackupFileEntry> directoryFiles;

    public BackupFluxView(String message) {
        this(message, false, null, null, Collections.emptyList());
    }

    public BackupFluxView(String message, boolean isError, String downloadId, String scanDir,
                          List<JettraStorePlugin.BackupFileEntry> directoryFiles) {
        this.message = message;
        this.isError = isError;
        this.downloadId = downloadId;
        this.scanDir = scanDir;
        this.directoryFiles = directoryFiles != null ? directoryFiles : Collections.emptyList();
    }

    @Override
    public Widget build() {
        JettraStorePlugin plugin = JettraStorePlugin.getInstance();
        List<BackupSnapshotInfo> snapshots = plugin.getBackupSnapshots();
        List<String> dbs = plugin.getDatabaseNames();
        String defaultDir = (scanDir != null && !scanDir.isBlank())
                ? scanDir
                : plugin.resolveBackupDirectory().toString();
        List<JettraStorePlugin.BackupFileEntry> dirFiles = (directoryFiles != null && !directoryFiles.isEmpty())
                ? directoryFiles
                : plugin.listBackupFilesInDirectory(defaultDir);

        // 1. Mensaje Flash (con enlace directo de descarga tras crear backup)
        Widget flashWidget = null;
        if (message != null && !message.isBlank()) {
            List<Widget> flashParts = new ArrayList<>();
            flashParts.add(Text.of((isError ? "⛔ " : "ℹ️ ") + message));
            if (!isError && downloadId != null && !downloadId.isBlank()) {
                Link dlBtn = FluxUi.linkButton(
                        "/backups/download?id=" + URLEncoder.encode(downloadId, StandardCharsets.UTF_8),
                        "⬇️ Descargar Archivo de Respaldo (.jettraback)",
                        "app-btn-primary",
                        "margin-left: 1rem; padding: 0.35rem 0.85rem; font-size: 0.82rem; text-decoration: none; display: inline-flex; align-items: center;"
                );
                flashParts.add(dlBtn);
            }
            Div flash = Div.of(flashParts.toArray(new Widget[0]));
            String bg = isError ? "rgba(239, 68, 68, 0.15)" : "rgba(0, 212, 255, 0.15)";
            String border = isError ? "#ef4444" : "#00d4ff";
            String color = isError ? "#ef4444" : "#00d4ff";
            flash.modifier(new Modifier()
                    .style("background: " + bg + "; border: 1px solid " + border + "; color: " + color
                            + "; padding: 0.75rem 1rem; border-radius: 8px; margin-bottom: 1.25rem; font-weight: 600; font-size: 0.9rem; display: flex; flex-wrap: wrap; align-items: center; gap: 0.5rem;"));
            flashWidget = flash;
        }

        // 2. Tarjeta para Crear y Descargar Backup
        Widget createSnapshotCard = buildCreateSnapshotCard(dbs, plugin.resolveBackupDirectory().toString());

        // 3. Tarjeta para Restauración desde Archivo Local o Directorio del Servidor
        Widget restoreFromSourceCard = buildRestoreFromSourceCard(defaultDir, dirFiles);

        // 4. Tabla de Snapshots
        Header tableHeader = Header.of(3, "💾 Snapshots y Copias de Seguridad Disponibles");
        tableHeader.modifier(new Modifier().style("font-size: 1.15rem; color: var(--text-main); margin: 0 0 1rem 0;"));

        List<Widget> headers = List.of(
                Text.of("ID Snapshot"),
                Text.of("Base de Datos"),
                Text.of("Motor"),
                Text.of("Fecha"),
                Text.of("Objetos"),
                Text.of("Tamaño"),
                Text.of("Ratio"),
                Text.of("Algoritmo"),
                Text.of("Firma SHA-256"),
                Div.of(Text.of("Acciones")).modifier(new Modifier().style("text-align:right;"))
        );

        List<List<Widget>> rows = new ArrayList<>();
        for (BackupSnapshotInfo b : snapshots) {
            String shaShort = b.getChecksumSha256() != null && b.getChecksumSha256().length() > 12
                    ? b.getChecksumSha256().substring(0, 12) + "..."
                    : (b.getChecksumSha256() != null ? b.getChecksumSha256() : "-");

            Widget idCell = Div.of(Text.of(b.getId()))
                    .modifier(new Modifier().style("font-family: monospace; font-weight: 700; color: #ffd700;")
                            .attribute("title", b.getFilePath() != null ? b.getFilePath() : ""));
            Widget dbCell = Div.of(Text.of(b.getDatabaseName()))
                    .modifier(new Modifier().style("font-weight: 700; color: var(--text-main);"));
            Widget engineCell = Badge.of(b.getEngineType())
                    .modifier(new Modifier().style("background: rgba(255,255,255,0.06); border: 1px solid #00d4ff; color: #00d4ff; font-weight: 700; font-size: 0.72rem;"));
            Widget dateCell = Div.of(Text.of(b.getTimestamp()))
                    .modifier(new Modifier().style("color: var(--text-muted); font-size: 0.8rem;"));
            Widget objCell = Text.of(String.format("%,d", b.getTotalObjects()));
            Widget sizeCell = Div.of(Text.of(b.getFormattedSize()))
                    .modifier(new Modifier().style("color: #10b981; font-weight: 700;"));
            Widget ratioCell = Div.of(Text.of(String.format("%.2f:1", b.getCompressionRatio())))
                    .modifier(new Modifier().style("color: #ffd700; font-weight: 700;"));
            Widget algoCell = Text.of(b.getCompressionAlgo());
            Widget shaCell = Div.of(Text.of(shaShort))
                    .modifier(new Modifier().style("color: var(--text-muted); font-family: monospace; font-size: 0.75rem;")
                            .attribute("title", b.getChecksumSha256()));

            Link downloadBtn = FluxUi.linkButton(
                    "/backups/download?id=" + URLEncoder.encode(b.getId(), StandardCharsets.UTF_8),
                    "⬇️ Descargar",
                    "app-btn-secondary",
                    "padding:0.3rem 0.65rem; font-size:0.78rem; margin-right:5px; text-decoration:none; display:inline-block;"
            );

            Form restoreForm = Form.of(
                    FluxUi.hidden("action", "restore"),
                    FluxUi.hidden("id", b.getId()),
                    FluxUi.hidden("target_db", b.getDatabaseName()),
                    FluxUi.submitButton("♻️ Restaurar", "app-btn-primary", "padding:0.3rem 0.65rem; font-size:0.78rem; margin-right:5px;")
            ).action("/backups").method("POST");
            restoreForm.modifier(new Modifier().style("display:inline;")
                    .attribute("onsubmit", "return confirm('¿Restaurar snapshot " + b.getId() + " en la base de datos?');"));

            Form deleteForm = Form.of(
                    FluxUi.hidden("action", "delete"),
                    FluxUi.hidden("id", b.getId()),
                    FluxUi.submitButton("🗑️", "app-btn-danger", "padding:0.3rem 0.65rem; font-size:0.78rem;")
            ).action("/backups").method("POST");
            deleteForm.modifier(new Modifier().style("display:inline;")
                    .attribute("onsubmit", "return confirm('¿Eliminar snapshot?');"));

            Widget actionCell = Div.of(downloadBtn, restoreForm, deleteForm)
                    .modifier(new Modifier().style("text-align:right; white-space:nowrap;"));

            rows.add(List.of(idCell, dbCell, engineCell, dateCell, objCell, sizeCell, ratioCell, algoCell, shaCell, actionCell));
        }

        Datatable datatable = Datatable.ofWidgets(headers, rows);
        datatable.modifier(new Modifier().cssClass("app-table"));

        Div card = Div.of(tableHeader, datatable);
        card.modifier(new Modifier().cssClass("ui-card"));

        List<Widget> rootChildren = new ArrayList<>();
        if (flashWidget != null) rootChildren.add(flashWidget);
        rootChildren.add(createSnapshotCard);
        rootChildren.add(restoreFromSourceCard);
        rootChildren.add(card);

        return Div.of(rootChildren.toArray(new Widget[0]));
    }

    private Widget buildCreateSnapshotCard(List<String> dbs, String defaultBackupDir) {
        Header header = Header.of(3, "➕ Crear Nueva Copia de Seguridad (.jettraback Descargable)");
        header.modifier(new Modifier().style("font-size: 1.15rem; color: var(--text-main); margin: 0 0 0.4rem 0;"));
        Paragraph desc = Paragraph.of("Genera un archivo de respaldo compacto (.jettraback, formato columnar JTBK0001 + GZIP) con todos los buckets, esquemas, índices y registros de la base de datos, listo para descargar.");
        desc.modifier(new Modifier().style("color: var(--text-muted); font-size: 0.84rem; margin: 0 0 0.85rem 0;"));

        Form form = Form.of(
                FluxUi.hidden("action", "create"),
                FluxUi.fieldColumn("Base de Datos Origen", FluxUi.dropdown("db_name", dbs, dbs.isEmpty() ? "" : dbs.get(0)), "flex: 1.5; min-width: 180px;"),
                FluxUi.fieldColumn("Algoritmo Compresión", FluxUi.dropdown("algo", List.of("JETTRABACK_GZIP", "ZSTD_SIMD", "LZ4_PANAMA"), "JETTRABACK_GZIP"), "flex: 1.1; min-width: 140px;"),
                FluxUi.fieldColumn("Directorio o Ruta Destino", FluxUi.textInput("path", defaultBackupDir, defaultBackupDir, false), "flex: 2; min-width: 220px;"),
                Div.of(FluxUi.submitButton("💾 Generar Respaldo .jettraback", "app-btn-primary", "height: 38px;"))
        ).action("/backups").method("POST");
        form.modifier(new Modifier()
                .attribute("onsubmit", "var p=document.getElementById('explorer-backup-progress');if(p){p.style.display='block';}")
                .style("display: flex; flex-wrap: wrap; gap: 0.85rem; align-items: flex-end;"));

        Widget progressBar = Div.of(Text.of("Generando respaldo compacto .jettraback..."))
                .modifier(new Modifier().attribute("id", "explorer-backup-progress-bar")
                        .attribute("role", "progressbar")
                        .attribute("aria-valuemin", "0")
                        .attribute("aria-valuemax", "100")
                        .attribute("aria-valuenow", "65")
                        .style("width: 100%; padding: 0.4rem 0.75rem; border-radius: 6px; background: linear-gradient(90deg, #00d4ff, #10b981); color: #0b1120; font-weight: 700; font-size: 0.8rem;"));
        Widget progressBox = Div.of(progressBar)
                .modifier(new Modifier().attribute("id", "explorer-backup-progress")
                        .style("display: none; margin-top: 0.75rem; background: rgba(255,255,255,0.06); border-radius: 8px; padding: 4px;"));

        Div card = Div.of(header, desc, form, progressBox);
        card.modifier(new Modifier().cssClass("ui-card").style("margin-bottom: 1.5rem; background: var(--bg-subtle);"));
        return card;
    }

    private Widget buildRestoreFromSourceCard(String defaultDir, List<JettraStorePlugin.BackupFileEntry> dirFiles) {
        Header header = Header.of(3, "♻️ Restaurar Base de Datos desde Archivo .jettraback o Directorio");
        header.modifier(new Modifier().style("font-size: 1.15rem; color: var(--text-main); margin: 0 0 0.4rem 0;"));
        Paragraph desc = Paragraph.of("Seleccione un archivo de respaldo (.jettraback — y compatible con archivos heredados .jbk, .snap, .json, .jettra) directamente desde su equipo o explore un directorio específico del servidor para restaurar la base de datos.");
        desc.modifier(new Modifier().style("color: var(--text-muted); font-size: 0.84rem; margin: 0 0 1rem 0;"));

        // Panel A: Subir archivo desde cualquier directorio local del usuario
        Header uploadTitle = Header.of(4, "📤 Opción A: Seleccionar Archivo .jettraback desde su Equipo");
        uploadTitle.modifier(new Modifier().style("font-size: 0.95rem; margin: 0 0 0.65rem 0; color: #00d4ff;"));

        FileUpload fileUpload = FileUpload.file("backup_file", "Archivo de Respaldo (.jettraback)", ".jettraback,.jbk,.snap,.json,.gz,.jettra");
        Form uploadForm = Form.of(
                FluxUi.hidden("action", "restore_upload"),
                Div.of(fileUpload).modifier(new Modifier().style("flex: 2; min-width: 240px;")),
                FluxUi.fieldColumn("Base de Datos Destino (opcional)", FluxUi.textInput("target_db", "", "Auto-detectar del archivo .jettraback", false), "flex: 1.3; min-width: 180px;"),
                Div.of(FluxUi.submitButton("♻️ Cargar y Restaurar .jettraback", "app-btn-primary", "height: 38px;"))
        ).action("/backups").method("POST");
        uploadForm.modifier(new Modifier()
                .attribute("enctype", "multipart/form-data")
                .attribute("onsubmit", "var p=document.getElementById('explorer-restore-progress');if(p){p.style.display='block';}")
                .style("display: flex; flex-wrap: wrap; gap: 0.85rem; align-items: flex-end;"));

        Widget restoreProgressBar = Div.of(Text.of("Restaurando respaldo .jettraback en JettraStore..."))
                .modifier(new Modifier().attribute("id", "explorer-restore-progress-bar")
                        .attribute("role", "progressbar")
                        .attribute("aria-valuemin", "0")
                        .attribute("aria-valuemax", "100")
                        .attribute("aria-valuenow", "65")
                        .style("width: 100%; padding: 0.4rem 0.75rem; border-radius: 6px; background: linear-gradient(90deg, #10b981, #00d4ff); color: #0b1120; font-weight: 700; font-size: 0.8rem;"));
        Widget restoreProgressBox = Div.of(restoreProgressBar)
                .modifier(new Modifier().attribute("id", "explorer-restore-progress")
                        .style("display: none; margin-top: 0.75rem; background: rgba(255,255,255,0.06); border-radius: 8px; padding: 4px;"));

        Div panelUpload = Div.of(uploadTitle, uploadForm, restoreProgressBox);
        panelUpload.modifier(new Modifier().style("padding: 1rem; border: 1px solid var(--border-color); border-radius: 8px; background: var(--bg-card); margin-bottom: 1rem;"));

        // Panel B: Explorar directorio en servidor y restaurar archivo seleccionado
        Header dirTitle = Header.of(4, "📂 Opción B: Seleccionar Archivo .jettraback desde un Directorio Específico");
        dirTitle.modifier(new Modifier().style("font-size: 0.95rem; margin: 0 0 0.65rem 0; color: #10b981;"));

        Form scanForm = Form.of(
                FluxUi.hidden("action", "list_dir"),
                FluxUi.fieldColumn("Directorio de Respaldos", FluxUi.textInput("scan_dir", defaultDir, "~/jettra/backups", true), "flex: 2.5; min-width: 240px;"),
                Div.of(FluxUi.submitButton("📂 Explorar Directorio", "app-btn-secondary", "height: 38px;"))
        ).action("/backups").method("POST");
        scanForm.modifier(new Modifier().style("display: flex; flex-wrap: wrap; gap: 0.85rem; align-items: flex-end; margin-bottom: 0.9rem;"));

        Widget fileSelectorWidget;
        if (!dirFiles.isEmpty()) {
            List<String> fileOptions = new ArrayList<>();
            for (JettraStorePlugin.BackupFileEntry entry : dirFiles) {
                fileOptions.add(entry.fullPath());
            }
            Dropdown dd = FluxUi.dropdown("selected_file", fileOptions, fileOptions.get(0));
            fileSelectorWidget = FluxUi.fieldColumn("Archivo detectado (" + dirFiles.size() + " encontrados en " + defaultDir + ")", dd, "flex: 2.2; min-width: 240px;");
        } else {
            fileSelectorWidget = FluxUi.fieldColumn("Ruta Completa del Archivo (.jettraback)",
                    FluxUi.textInput("selected_file", "", defaultDir + "/database.jettraback", true), "flex: 2.2; min-width: 240px;");
        }

        Form restorePathForm = Form.of(
                FluxUi.hidden("action", "restore_path"),
                FluxUi.hidden("scan_dir", defaultDir),
                fileSelectorWidget,
                FluxUi.fieldColumn("Base de Datos Destino (opcional)", FluxUi.textInput("target_db", "", "Auto-detectar del archivo .jettraback", false), "flex: 1.2; min-width: 170px;"),
                Div.of(FluxUi.submitButton("♻️ Restaurar Archivo Seleccionado", "app-btn-primary", "height: 38px;"))
        ).action("/backups").method("POST");
        restorePathForm.modifier(new Modifier()
                .attribute("onsubmit", "if(!confirm('¿Restaurar la base de datos desde el archivo seleccionado?')){return false;}var p=document.getElementById('explorer-restore-progress');if(p){p.style.display='block';}return true;")
                .style("display: flex; flex-wrap: wrap; gap: 0.85rem; align-items: flex-end;"));

        Div panelDir = Div.of(dirTitle, scanForm, restorePathForm);
        panelDir.modifier(new Modifier().style("padding: 1rem; border: 1px solid var(--border-color); border-radius: 8px; background: var(--bg-card);"));

        Div card = Div.of(header, desc, panelUpload, panelDir);
        card.modifier(new Modifier().cssClass("ui-card").style("margin-bottom: 1.5rem;"));
        return card;
    }
}
