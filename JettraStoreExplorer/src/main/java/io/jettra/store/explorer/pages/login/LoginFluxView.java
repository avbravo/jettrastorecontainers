package io.jettra.store.explorer.pages.login;

import io.jettra.flux.core.FluxView;
import io.jettra.flux.core.Modifier;
import io.jettra.flux.core.Widget;
import io.jettra.flux.widgets.Div;
import io.jettra.flux.widgets.Form;
import io.jettra.flux.widgets.Header;
import io.jettra.flux.widgets.JettraFluxSelect;
import io.jettra.flux.widgets.Label;
import io.jettra.flux.widgets.Paragraph;
import io.jettra.flux.widgets.RawScript;
import io.jettra.flux.widgets.Text;
import io.jettra.store.explorer.model.ConnectionProfile;
import io.jettra.store.explorer.pages.template.FluxUi;
import io.jettra.store.explorer.plugin.JettraStorePlugin;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Página de Inicio de Sesión y Autenticación en JettraFlux.
 */
public class LoginFluxView extends FluxView {

    private final String error;
    private final List<ConnectionProfile> connections;
    private final String selectedConnectionId;

    public LoginFluxView() {
        this(null, null, null);
    }

    public LoginFluxView(String error) {
        this(error, null, null);
    }

    public LoginFluxView(String error, List<ConnectionProfile> connections, String selectedConnectionId) {
        this.error = error;
        this.connections = connections;
        this.selectedConnectionId = selectedConnectionId;
    }

    @Override
    public Widget build() {
        JettraStorePlugin plugin = JettraStorePlugin.getInstance();
        List<ConnectionProfile> availableConnections = (this.connections != null)
                ? this.connections
                : plugin.getConnectionProfiles();
        ConnectionProfile activeConn = plugin.getActiveConnection();
        String defaultId = this.selectedConnectionId;
        if (defaultId == null || defaultId.isBlank()) {
            if (activeConn != null && activeConn.getId() != null) {
                defaultId = activeConn.getId();
            } else {
                defaultId = availableConnections.stream()
                        .filter(ConnectionProfile::isDefault)
                        .map(ConnectionProfile::getId)
                        .findFirst()
                        .orElse(!availableConnections.isEmpty() ? availableConnections.get(0).getId() : "");
            }
        }

        String errorMsg = null;
        if ("invalid_credentials".equals(error)) {
            errorMsg = "Credenciales incorrectas. Verifique su usuario y contraseña.";
        } else if ("empty_fields".equals(error)) {
            errorMsg = "Por favor ingrese tanto el usuario como la contraseña.";
        } else if ("session_expired".equals(error)) {
            errorMsg = "La sesión fue cerrada o el servidor se reinició. Por favor inicie sesión nuevamente.";
        } else if (error != null) {
            errorMsg = error;
        }

        Div logoBox = Div.of(Text.of("JS"));
        logoBox.modifier(new Modifier().style(
                "display: inline-flex; width: 48px; height: 48px; border-radius: 12px; background: linear-gradient(135deg, #00d4ff, #2563eb); align-items: center; justify-content: center; font-weight: 900; color: #ffffff; font-size: 1.3rem; margin-bottom: 0.75rem;"));

        Header title = Header.of(1, "JettraStore Explorer");
        title.modifier(new Modifier().style("color: #ffffff; font-size: 1.4rem; font-weight: 800; margin: 0 0 0.35rem 0;"));

        Paragraph subtitle = Paragraph.of("Panel de Administración y Gestión Multimodelo");
        subtitle.modifier(new Modifier().style("color: #94a3b8; font-size: 0.85rem; margin: 0;"));

        Div headerBlock = Div.of(logoBox, title, subtitle);
        headerBlock.modifier(new Modifier().style("text-align: center; margin-bottom: 1.5rem;"));

        Label connLbl = Label.of("Conexión al Clúster");
        connLbl.modifier(new Modifier().style("display: block; font-size: 0.8rem; font-weight: 600; color: #94a3b8; margin-bottom: 0.4rem;"));

        JettraFluxSelect connSelect = JettraFluxSelect.of("login-connection", "connectionId")
                .required(true)
                .modifier(new Modifier().style(
                        "width: 100%; box-sizing: border-box; padding: 0.65rem 0.85rem; background: #050b14; border: 1px solid #1e3a5f; border-radius: 8px; color: #00d4ff; font-size: 0.88rem; font-weight: 600; outline: none; cursor: pointer;"));

        String selectedUrl = "";
        Map<String, String> connUrlsJsonMap = new LinkedHashMap<>();
        for (ConnectionProfile cp : availableConnections) {
            if (cp == null || cp.getId() == null) {
                continue;
            }
            boolean sel = cp.getId().equalsIgnoreCase(defaultId);
            if (sel || selectedUrl.isEmpty()) {
                selectedUrl = cp.getUrl() != null ? cp.getUrl() : "";
            }
            String optionLabel = escapeHtml(cp.getName() + " (" + cp.getUrl() + ")" + (cp.isDefault() ? " ★" : ""));
            connSelect.addOption(escapeHtml(cp.getId()), optionLabel, sel);
            connUrlsJsonMap.put(cp.getId(), cp.getUrl() != null ? cp.getUrl() : "");
        }
        if (defaultId != null && !defaultId.isBlank()) {
            connSelect.selected(defaultId);
        }

        Div connPreview = Div.of(
                Text.of("🔄 Al ingresar se conectará a: "),
                FluxUi.coloredSpan(selectedUrl.isEmpty() ? "N/A" : selectedUrl, "color: #34d399; font-family: monospace; font-weight: 700;")
                        .modifier(new Modifier().attribute("id", "login-conn-url-preview")),
                Text.of(" (descarga cluster-state.config del PRIMARY)")
        );
        connPreview.modifier(new Modifier().style(
                "margin-top: 0.4rem; padding: 0.45rem 0.65rem; background: rgba(0, 212, 255, 0.08); border: 1px solid rgba(0, 212, 255, 0.25); border-radius: 6px; font-size: 0.74rem; color: #94a3b8; line-height: 1.4;"));

        Div connGroup = Div.of(connLbl, connSelect, connPreview);
        connGroup.modifier(new Modifier().style("margin-bottom: 1.15rem;"));

        Label userLbl = Label.of("Usuario");
        userLbl.modifier(new Modifier().style("display: block; font-size: 0.8rem; font-weight: 600; color: #94a3b8; margin-bottom: 0.4rem;"));
        Widget userInput = FluxUi.textInput("username", "admin", "", true)
                .id("login-username")
                .modifier(new Modifier().style("width: 100%; box-sizing: border-box; padding: 0.65rem 0.85rem; background: #050b14; border: 1px solid #1e3a5f; border-radius: 8px; color: #ffffff; font-size: 0.9rem; outline: none;").attribute("required", "required").attribute("autocomplete", "username"));
        Div userGroup = Div.of(userLbl, userInput);
        userGroup.modifier(new Modifier().style("margin-bottom: 1.15rem;"));

        Label passLbl = Label.of("Contraseña");
        passLbl.modifier(new Modifier().style("display: block; font-size: 0.8rem; font-weight: 600; color: #94a3b8; margin-bottom: 0.4rem;"));
        Widget passInput = FluxUi.passwordInput("password", "", true)
                .value("admin123")
                .id("login-password")
                .modifier(new Modifier().style("width: 100%; box-sizing: border-box; padding: 0.65rem 0.85rem; background: #050b14; border: 1px solid #1e3a5f; border-radius: 8px; color: #ffffff; font-size: 0.9rem; outline: none;").attribute("required", "required").attribute("autocomplete", "current-password"));
        Div passGroup = Div.of(passLbl, passInput);
        passGroup.modifier(new Modifier().style("margin-bottom: 1.4rem;"));

        Widget submitBtn = FluxUi.submitButton("⚡ Iniciar Sesión y Sincronizar Clúster", "",
                "width: 100%; padding: 0.75rem; background: #00d4ff; color: #050b14; font-weight: 800; border: none; border-radius: 8px; font-size: 0.95rem; cursor: pointer; transition: opacity 0.2s;");

        Form loginForm = Form.of(connGroup, userGroup, passGroup, submitBtn).action("/login").method("POST");

        Div footer = Div.of(
                Paragraph.of("Credenciales por defecto: admin / admin123").modifier(new Modifier().style("margin: 0 0 0.25rem 0; font-weight: 700;")),
                Paragraph.of("Powered by JettraServer & Project Loom Virtual Threads").modifier(new Modifier().style("margin: 0;"))
        );
        footer.modifier(new Modifier().style("margin-top: 1.5rem; text-align: center; border-top: 1px solid #1e3a5f; padding-top: 1rem; font-size: 0.78rem; color: #64748b;"));

        StringBuilder mapJs = new StringBuilder("{");
        boolean firstEntry = true;
        for (Map.Entry<String, String> entry : connUrlsJsonMap.entrySet()) {
            if (!firstEntry) mapJs.append(",");
            firstEntry = false;
            mapJs.append("\"").append(escapeJs(entry.getKey())).append("\":\"")
                 .append(escapeJs(entry.getValue())).append("\"");
        }
        mapJs.append("}");
        RawScript previewScript = RawScript.of(
                "(function(){var urls=" + mapJs + ";var sel=document.getElementById('login-connection');var prev=document.getElementById('login-conn-url-preview');"
                + "if(sel&&prev){sel.addEventListener('change',function(){prev.textContent=urls[sel.value]||'N/A';});}})();"
        );

        java.util.List<Widget> cardChildren = new java.util.ArrayList<>();
        cardChildren.add(headerBlock);
        if (errorMsg != null) {
            Div errBox = Div.of(Text.of("⚠️ " + errorMsg));
            errBox.modifier(new Modifier().style(
                    "background:rgba(239,68,68,0.15); border:1px solid #ef4444; color:#ef4444; padding:0.65rem 0.85rem; border-radius:8px; font-size:0.85rem; font-weight:600; margin-bottom:1.25rem;"));
            cardChildren.add(errBox);
        }
        cardChildren.add(loginForm);
        cardChildren.add(footer);
        cardChildren.add(previewScript);

        Widget card = Div.of(cardChildren.toArray(new Widget[0]))
                .modifier(new Modifier().style(
                        "margin: 0 auto; width: 100%; max-width: 460px; background: #0c1626; border: 1px solid #1e3a5f; border-radius: 14px; padding: 2.25rem; box-shadow: 0 10px 30px rgba(0,0,0,0.6);"));

        Widget resetCss = FluxUi.styleSheet(
                "html, body { margin: 0; padding: 0; width: 100%; min-height: 100vh; background: #050b14; } "
                + "* { box-sizing: border-box; }");

        return Div.of(resetCss, card).modifier(new Modifier().style(
                "position: fixed; inset: 0; width: 100vw; min-height: 100vh; display: flex; align-items: center; justify-content: center; background: #050b14; font-family: 'Inter', -apple-system, sans-serif; padding: 1rem; overflow-y: auto;"));
    }

    private static String escapeHtml(String s) {
        if (s == null) return "";
        return s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace("\"", "&quot;");
    }

    private static String escapeJs(String s) {
        if (s == null) return "";
        return s.replace("\\", "\\\\").replace("\"", "\\\"").replace("<", "\\u003c");
    }
}
