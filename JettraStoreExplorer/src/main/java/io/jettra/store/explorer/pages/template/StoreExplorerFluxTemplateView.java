package io.jettra.store.explorer.pages.template;

import io.jettra.flux.core.FluxView;
import io.jettra.flux.core.Modifier;
import io.jettra.flux.core.Widget;
import io.jettra.flux.widgets.Badge;
import io.jettra.flux.widgets.Button;
import io.jettra.flux.widgets.Div;
import io.jettra.flux.widgets.Form;
import io.jettra.flux.widgets.Header;
import io.jettra.flux.widgets.JettraFluxSelect;
import io.jettra.flux.widgets.Link;
import io.jettra.flux.widgets.Paragraph;
import io.jettra.flux.widgets.RawScript;
import io.jettra.flux.widgets.Row;
import io.jettra.flux.widgets.Span;
import io.jettra.flux.widgets.Text;
import io.jettra.server.core.JettraServer;
import io.jettra.server.core.storage.StorageMetrics;
import io.jettra.store.explorer.model.ConnectionProfile;
import io.jettra.store.explorer.model.ServerNodeInfo;
import io.jettra.store.explorer.plugin.JettraStorePlugin;
import java.util.ArrayList;
import java.util.List;

/**
 * Plantilla Web JettraFlux para JettraStore Explorer.
 * Basada en la arquitectura y componentes de WebExample:
 * - Árbol jerárquico 100% de componentes JettraFlux (Div, Row, Column, Header, Button, Link, Badge, etc.)
 * - Diseño web responsive con menú hamburguesa para móviles y colapsable en escritorio.
 * - Conmutador de temas Claro / Oscuro con persistencia en localStorage y variables CSS dinámicas.
 * - Barra superior (TopBar) con métricas en vivo, modo de almacenamiento, conmutador de multinodo y estado de conexión.
 * - Navegación lateral organizada por áreas (Clúster & Telemetría, Catálogo & Motores, Gestión & Seguridad).
 */
public class StoreExplorerFluxTemplateView extends FluxView {

    private final String title;
    private final String activeSection;
    private final String storageMode;
    private final String username;
    private final Widget contentWidget;
    private final String extraCenterHtml;

    public StoreExplorerFluxTemplateView(String title, String activeSection, JettraServer server, String username, Widget contentWidget) {
        this(title, activeSection, resolveStorageMode(server), username, contentWidget, null);
    }

    public StoreExplorerFluxTemplateView(String title, String activeSection, String storageMode, String username, Widget contentWidget, String extraCenterHtml) {
        this.title = title != null ? title : "JettraStore Explorer";
        this.activeSection = activeSection != null ? activeSection : "cluster";
        this.storageMode = (storageMode != null && !storageMode.isBlank()) ? storageMode : "OFF_HEAP";
        this.username = (username != null && !username.isBlank()) ? username : "admin";
        this.contentWidget = contentWidget;
        this.extraCenterHtml = extraCenterHtml;
    }

    public static String resolveStorageMode(JettraServer server) {
        if (server != null && server.storage() != null) {
            StorageMetrics sm = server.storage().getMetrics();
            if (sm != null && sm.mode() != null) {
                return sm.mode().name();
            }
            if (server.storage().getMode() != null) {
                return server.storage().getMode().name();
            }
        }
        String prop = System.getProperty("storage.mode");
        if (prop == null || prop.isBlank()) prop = System.getProperty("jettra.storage.mode");
        if (prop == null || prop.isBlank()) prop = System.getenv("STORAGE_MODE");
        return (prop != null && !prop.isBlank()) ? prop.trim() : "OFF_HEAP";
    }

    @Override
    public Widget build() {
        JettraStorePlugin plugin = JettraStorePlugin.getInstance();
        // Sincronizar en tiempo real el estado TCP de los nodos antes de construir la barra superior y el contenido
        plugin.refreshAllNodeStatuses(true);

        // Estilos CSS y scripts reactivos encapsulados en widgets nativos JettraFlux
        Widget stylesAndScripts = Div.of(
                FluxUi.styleSheet(getTemplateCss()),
                RawScript.of(getTemplateScript())
        );

        // Backdrop para apertura de menú en dispositivos móviles
        Div backdrop = Div.of();
        backdrop.id("sidebarBackdrop");
        backdrop.modifier(new Modifier()
                .cssClass("sidebar-backdrop")
                .attribute("onclick", "toggleSidebar()"));

        // Barra superior (TopBar)
        Widget topbar = buildTopBar(plugin);

        // Contenedor principal: Sidebar lateral + Área central
        Widget layoutWrapper = buildLayoutWrapper(plugin);

        // Pie de página (Footer)
        Widget footer = buildFooter();

        // Indicador global de progreso para cambio de conexión u operaciones lentas de clúster
        Widget progressOverlay = buildOperationProgressOverlay();

        Div pageRoot = Div.of(stylesAndScripts, backdrop, topbar, layoutWrapper, footer, progressOverlay);
        pageRoot.modifier(new Modifier()
                .cssClass("app-body flux-template-body")
                .style("margin: 0; display: flex; flex-direction: column; min-height: 100vh; width: 100%;"));
        return pageRoot;
    }

    private Widget buildTopBar(JettraStorePlugin plugin) {
        // Botón hamburguesa
        Button hamburgerBtn = Button.of(
                Div.of().modifier(new Modifier().cssClass("hamburger-bar")),
                Div.of().modifier(new Modifier().cssClass("hamburger-bar")),
                Div.of().modifier(new Modifier().cssClass("hamburger-bar"))
        );
        hamburgerBtn.modifier(new Modifier()
                .cssClass("hamburger-btn")
                .attribute("type", "button")
                .attribute("onclick", "toggleSidebar()")
                .attribute("aria-label", "Alternar menú lateral")
                .attribute("title", "Colapsar / Expandir menú lateral"));

        // Insignia de marca JS (JettraStore)
        Div brandBadge = Div.of(Text.of("JS"));
        brandBadge.modifier(new Modifier().cssClass("flux-brand-badge"));

        // Título del estudio JettraStore con insignias de estado
        Div brandTitle = Div.of(
                Text.of("JettraStore Explorer").modifier(new Modifier().style("font-weight: 800; font-size: 1.15rem; letter-spacing: -0.02em; color: #ffffff;")),
                Badge.of("Loom Java 25 & Slotted-Pages").modifier(new Modifier().cssClass("hide-mobile").style("font-size: 0.72rem; font-weight: 700; background: rgba(0, 212, 255, 0.22); border: 1px solid rgba(0, 212, 255, 0.45); color: #00d4ff; padding: 0.15rem 0.55rem; border-radius: 9999px;"))
        );
        brandTitle.modifier(new Modifier().style("display: flex; align-items: center; gap: 0.5rem; flex-wrap: wrap;"));

        Row leftGroup = Row.of(hamburgerBtn, brandBadge, brandTitle);
        leftGroup.modifier(new Modifier().style("display: flex; align-items: center; gap: 0.75rem;"));

        // Estado del nodo PRIMARY y réplicas en vivo (alineado con consenso Raft)
        ServerNodeInfo activePrimaryNode = plugin.getActivePrimaryNode();
        final ServerNodeInfo primaryNode = activePrimaryNode != null ? activePrimaryNode : plugin.getPrimaryNode();
        boolean primaryOnline = activePrimaryNode != null;
        long offlineSecondaries = plugin.getServerNodes().stream()
                .filter(n -> n != primaryNode && !n.isOnline())
                .count();

        String primaryNodeIdLabel = primaryNode != null ? primaryNode.getId() : "Sin PRIMARY";
        String primaryTooltip = primaryOnline
                ? "Nodo maestro PRIMARY (" + primaryNodeIdLabel + ") en línea y receptivo (" + (primaryNode != null ? primaryNode.getHost() + ":" + primaryNode.getPort() : "") + ")"
                : plugin.getPrimaryUnavailableReason();

        Link primaryStatusBadge = Link.of(
                "/cluster",
                primaryOnline ? "● PRIMARY: ONLINE" : "○ PRIMARY: OFFLINE"
        );
        primaryStatusBadge.id("topbar-primary-status");
        primaryStatusBadge.modifier(new Modifier()
                .attribute("data-online", String.valueOf(primaryOnline))
                .attribute("data-primary-id", primaryNodeIdLabel)
                .attribute("title", primaryTooltip)
                .style(primaryOnline
                        ? "text-decoration:none; font-size:0.75rem; font-weight:700; padding:0.32rem 0.65rem; border-radius:9999px; display:inline-flex; align-items:center; gap:0.3rem; background:rgba(16,185,129,0.18); border:1px solid #10b981; color:#34d399;"
                        : "text-decoration:none; font-size:0.75rem; font-weight:800; padding:0.32rem 0.65rem; border-radius:9999px; display:inline-flex; align-items:center; gap:0.3rem; background:rgba(239,68,68,0.25); border:1px solid #ef4444; color:#ef4444;"));

        Link primaryNodeChip = Link.of("/cluster", "[" + primaryNodeIdLabel + "]");
        primaryNodeChip.id("topbar-primary-node");
        primaryNodeChip.modifier(new Modifier()
                .cssClass("hide-mobile")
                .attribute("title", "Nodo líder PRIMARY vigente por consenso Raft")
                .style("text-decoration:none; font-size:0.72rem; font-weight:700; padding:0.28rem 0.55rem; border-radius:9999px; display:inline-flex; align-items:center; background:rgba(255,215,0,0.14); border:1px solid #ffd700; color:#ffd700;"));

        List<Widget> rightItems = new ArrayList<>();
        rightItems.add(primaryStatusBadge);
        rightItems.add(primaryNodeChip);

        if (offlineSecondaries > 0) {
            Link secBadge = Link.of("/cluster", "⚠️ " + offlineSecondaries + " RÉPLICAS OFFLINE");
            secBadge.modifier(new Modifier()
                    .cssClass("hide-mobile")
                    .attribute("title", offlineSecondaries + " nodos réplica se encuentran en estado OFFLINE")
                    .style("text-decoration:none; font-size:0.72rem; font-weight:700; padding:0.28rem 0.55rem; border-radius:9999px; display:inline-flex; align-items:center; background:rgba(245,158,11,0.2); border:1px solid #f59e0b; color:#fbbf24;"));
            rightItems.add(secBadge);
        }

        // Conmutador de Multinodo (Raft Quorum vs Mononodo Standalone)
        String multiClass = plugin.isMultinodeActive() ? "badge-multinode-on" : "badge-multinode-off";
        String multiIcon = plugin.isMultinodeActive() ? "🌐" : "💻";
        String multiLabel = plugin.isMultinodeActive() ? "MULTINODO: ON (Raft)" : "STANDALONE: OFF";
        Link multinodeToggle = Link.of(
                "/cluster?action=toggle_multinode",
                multiIcon + " " + multiLabel
        );
        multinodeToggle.modifier(new Modifier()
                .cssClass(multiClass)
                .attribute("title", "Clic para conmutar modo de topología clúster")
                .style("text-decoration:none; font-size:0.75rem; font-weight:700; padding:0.32rem 0.65rem; border-radius:9999px; display:inline-flex; align-items:center; gap:0.3rem;"));

        // Indicador de Modo de Almacenamiento
        Div storageBadge = Div.of(
                Text.of("Modo: "),
                FluxUi.coloredSpan(storageMode, "color:#38bdf8; font-weight:700;")
        );
        storageBadge.modifier(new Modifier()
                .cssClass("hide-mobile")
                .style("background: rgba(15, 23, 42, 0.55); border: 1px solid rgba(148, 163, 184, 0.25); color: #e2e8f0; font-size: 0.8rem; padding: 0.3rem 0.65rem; border-radius: 6px;"));

        // Conexión Activa
        ConnectionProfile conn = plugin.getActiveConnection();
        String connName = conn != null ? conn.getName() : (plugin.isClusterConnected() ? "Local Clúster" : "Sin conexión activa");
        Div connBadge = Div.of(Text.of("🔌 " + connName));
        connBadge.id("topbar-connection-name");
        connBadge.modifier(new Modifier()
                .attribute("id", "topbar-connection-name")
                .style("background: rgba(16, 185, 129, 0.15); border: 1px solid rgba(16, 185, 129, 0.35); color: #34d399; font-size: 0.8rem; padding: 0.3rem 0.65rem; border-radius: 6px; font-weight:600;"));

        // Conmutador de tema Claro / Oscuro
        Span themeIcon = Span.of("🌙");
        themeIcon.id("themeIcon");
        Span themeLabel = Span.of("Oscuro");
        themeLabel.id("themeLabel");
        themeLabel.modifier(new Modifier().cssClass("hide-mobile"));
        Button themeBtn = Button.of(themeIcon, Text.of(" "), themeLabel);
        themeBtn.id("btnThemeToggle");
        themeBtn.modifier(new Modifier()
                .cssClass("theme-toggle-btn")
                .attribute("type", "button")
                .attribute("onclick", "toggleTheme()")
                .attribute("title", "Alternar Tema Claro / Oscuro"));

        // Usuario autenticado
        Div userInfo = Div.of(Text.of("👤 " + escapeHtml(username)));
        userInfo.modifier(new Modifier()
                .cssClass("hide-mobile")
                .style("font-size: 0.85rem; color: #f1f5f9; font-weight:600;"));

        // Enlace de cierre de sesión
        Link logoutLink = Link.of("/login?logout=true", "Salir");
        logoutLink.modifier(new Modifier()
                .cssClass("app-btn-danger")
                .style("text-decoration: none; font-size: 0.8rem; padding: 0.35rem 0.75rem; color: #ffffff; border-radius: 6px; font-weight: 600; display: inline-flex; align-items: center;"));

        rightItems.add(multinodeToggle);
        rightItems.add(storageBadge);
        rightItems.add(connBadge);
        rightItems.add(themeBtn);
        rightItems.add(userInfo);
        rightItems.add(logoutLink);

        Row rightGroup = Row.of(rightItems.toArray(new Widget[0]));
        rightGroup.modifier(new Modifier().cssClass("top-right-group"));

        Div topbar = Div.of(leftGroup, rightGroup);
        topbar.modifier(new Modifier().cssClass("ui-layout-top flux-layout-top"));
        return topbar;
    }

    private Widget buildLayoutWrapper(JettraStorePlugin plugin) {
        boolean clusterHasOnlineNodes = plugin != null && plugin.hasAnyOnlineNode();
        boolean primaryOnline = plugin != null && plugin.hasActivePrimaryNode();
        boolean canManageUsers = plugin != null && plugin.canManageUsers();
        String primaryReason = plugin != null ? plugin.getPrimaryUnavailableReason() : PRIMARY_OFFLINE_TOOLTIP;
        String usersReason = plugin != null ? plugin.getUsersUnavailableReason() : USERS_OFFLINE_TOOLTIP;
        Widget sidebar = buildSidebar(plugin, clusterHasOnlineNodes, primaryOnline, primaryReason, canManageUsers, usersReason);
        Widget center = buildCenter(clusterHasOnlineNodes, primaryOnline, primaryReason, canManageUsers, usersReason);

        Div layoutWrapper = Div.of(sidebar, center);
        layoutWrapper.modifier(new Modifier().cssClass("ui-layout-wrapper flux-layout-wrapper"));
        return layoutWrapper;
    }

    private Widget buildSidebar(JettraStorePlugin plugin, boolean clusterHasOnlineNodes,
            boolean primaryOnline, String primaryReason, boolean canManageUsers, String usersReason) {
        // Banner introductorio
        Div banner = Div.of(
                Div.of(Text.of("⚡ JettraStore Engine")).modifier(new Modifier().style("font-weight: 800; font-size: 0.88rem; color: #00d4ff; display: flex; align-items: center; gap: 0.4rem;")),
                Div.of(Text.of("Multi-Model DB Management Console")).modifier(new Modifier().style("font-size: 0.75rem; color: var(--text-muted); margin-top: 0.2rem;"))
        );
        banner.modifier(new Modifier().cssClass("flux-sidebar-banner"));

        // Grupo 1: Clúster y Telemetría
        Widget headingCluster = Div.of(Text.of("🌐 Clúster y Telemetría")).modifier(new Modifier().cssClass("flux-menu-heading"));
        Div navCluster = Div.of(
                createClusterDependentNavLink("/cluster", "🌐 Nodos del Clúster", isActive("cluster", "nodes"), clusterHasOnlineNodes),
                createClusterDependentNavLink("/map", "🗺️ Mapa de Transferencia", isActive("map", "transfer"), clusterHasOnlineNodes),
                createClusterDependentNavLink("/real", "🧊 Grafo 3D Tiempo Real", isActive("real"), clusterHasOnlineNodes),
                createClusterDependentNavLink("/status", "🩺 Estatus y Telemetría", isActive("status", "telemetry"), clusterHasOnlineNodes),
                createNavLink("/police", "🚨 Centinelas Police", isActive("police", "sentinels"))
        );
        navCluster.modifier(new Modifier().style("display: flex; flex-direction: column; gap: 0.28rem; margin-bottom: 1.4rem;"));

        // Grupo 2: Catálogo y Motores de Datos
        Widget headingCatalog = Div.of(Text.of("🗄️ Catálogo y Motores")).modifier(new Modifier().cssClass("flux-menu-heading"));
        Div navCatalog = Div.of(
                createClusterDependentNavLink("/databases", "🗄️ Bases de Datos y Motores", isActive("databases", "engines"), clusterHasOnlineNodes),
                createClusterDependentNavLink("/examples", "📚 Bases de Ejemplo", isActive("examples"), clusterHasOnlineNodes),
//                createClusterDependentNavLink("/explorer", "📦 Explorador de Registros CRUD", isActive("explorer", "records"), clusterHasOnlineNodes),
                createPrimaryDependentNavLink("/query", "💻 Consola SQL / JQL", isActive("query", "console"), primaryOnline, primaryReason),
                createClusterDependentNavLink("/migrator", "🐘 Migrar PostgreSQL a JettraStore", isActive("migrator"), clusterHasOnlineNodes)
        );
        navCatalog.modifier(new Modifier().style("display: flex; flex-direction: column; gap: 0.28rem; margin-bottom: 1.4rem;"));

        boolean isAdmin = plugin != null && plugin.findUser(username)
                .map(u -> u.getGlobalRole() == io.jettra.store.explorer.model.JettraUser.GlobalRole.ADMIN)
                .orElse(false);

        // Grupo 3: Gestión y Seguridad
        Widget headingAdmin = Div.of(Text.of("⚙️ Gestión y Seguridad")).modifier(new Modifier().cssClass("flux-menu-heading"));
        List<Widget> adminLinks = new ArrayList<>();
        adminLinks.add(createProgressNavLink("/connections", "🔌 Conexiones de Base de Datos", isActive("connections"),
                "⏳ Cargando Conexiones...",
                "Consultando perfiles de conexión y sincronizando cluster-state.config. Por favor espere..."));
        adminLinks.add(createUsersDependentNavLink("/users", "👥 Seguridad y Roles de Usuario", isActive("users", "security"),
                canManageUsers, usersReason));
        if (isAdmin) {
            adminLinks.add(createClusterConfigActionLink("sidebar-cluster-config-btn", "/cluster-config",
                    "📄 Estado Clúster (cluster-state.config)", "nav-link", isActive("cluster-config")));
        }
        adminLinks.add(createClusterDependentNavLink("/backups", "💾 Copias de Respaldo y Snapshots", isActive("backups"), clusterHasOnlineNodes));
        adminLinks.add(createExternalNavLink("/swagger-ui", "📄 OpenAPI / Swagger UI"));
        Div navAdmin = Div.of(adminLinks.toArray(new Widget[0]));
        navAdmin.modifier(new Modifier().style("display: flex; flex-direction: column; gap: 0.28rem; margin-bottom: 1.4rem;"));

        // Grupo 4: Endpoints del Servidor
        Widget headingApi = Div.of(Text.of("🔗 API Rest & Métricas")).modifier(new Modifier().cssClass("flux-menu-heading"));
        Div navApi = Div.of(
                createExternalNavLink("/metrics", "📊 /metrics (JSON)"),
                createExternalNavLink("/health", "🩺 /health (JSON)"),
                createExternalNavLink("/openapi.json", "📑 /openapi.json")
        );
        navApi.modifier(new Modifier().style("display: flex; flex-direction: column; gap: 0.25rem;"));

        Div sidebar = Div.of(banner, headingCluster, navCluster, headingCatalog, navCatalog, headingAdmin, navAdmin, headingApi, navApi);
        sidebar.id("appSidebar");
        sidebar.modifier(new Modifier().cssClass("ui-layout-left flux-layout-left"));
        return sidebar;
    }

    private Widget buildCenter(boolean clusterHasOnlineNodes, boolean primaryOnline, String primaryReason,
            boolean canManageUsers, String usersReason) {
        // Cabecera de la barra de herramientas central
        Badge pillBadge = Badge.of("⚡ JETTRASTORE EXPLORER");
        pillBadge.modifier(new Modifier().cssClass("flux-pill-badge"));

        Header titleHeader = Header.of(1, title);
        titleHeader.modifier(new Modifier().style("font-size: 1.45rem; font-weight: 800; color: var(--text-main); margin: 0;"));

        Div titleRow = Div.of(pillBadge, titleHeader);
        titleRow.modifier(new Modifier().style("display: flex; align-items: center; gap: 0.55rem; flex-wrap: wrap;"));

        Paragraph subtitle = Paragraph.of("Gestor Web para la Base de Datos Multimodelo JettraStore en JettraServer");
        subtitle.modifier(new Modifier().style("color: var(--text-muted); margin: 0.25rem 0 0 0; font-size: 0.85rem;"));

        JettraStorePlugin tabPlugin = JettraStorePlugin.getInstance();
        Widget activeConnSwitcherBar = buildActiveConnectionSwitchBar(tabPlugin);

        Div toolbarLeft = Div.of(titleRow, subtitle, activeConnSwitcherBar);

        // Barra de pestañas superiores de acceso rápido
        boolean isAdminTab = tabPlugin != null && tabPlugin.findUser(username)
                .map(u -> u.getGlobalRole() == io.jettra.store.explorer.model.JettraUser.GlobalRole.ADMIN)
                .orElse(false);
        List<Widget> tabWidgets = new ArrayList<>();
        tabWidgets.add(createClusterDependentTabLink("/cluster", "🌐 Nodos", isActive("cluster", "nodes"), clusterHasOnlineNodes));
        tabWidgets.add(createClusterDependentTabLink("/map", "🗺️ Mapa", isActive("map", "transfer"), clusterHasOnlineNodes));
        tabWidgets.add(createClusterDependentTabLink("/real", "🧊 Grafo 3D", isActive("real"), clusterHasOnlineNodes));
        tabWidgets.add(createClusterDependentTabLink("/status", "🩺 Estatus", isActive("status", "telemetry"), clusterHasOnlineNodes));
        tabWidgets.add(createClusterDependentTabLink("/databases", "🗄️ Bases de Datos", isActive("databases", "engines"), clusterHasOnlineNodes));
        tabWidgets.add(createClusterDependentTabLink("/examples", "📚 Ejemplos", isActive("examples"), clusterHasOnlineNodes));
//        tabWidgets.add(createClusterDependentTabLink("/explorer", "📦 Registros CRUD", isActive("explorer", "records"), clusterHasOnlineNodes));
        tabWidgets.add(createClusterDependentTabLink("/migrator", "🐘 Migrar PostgreSQL", isActive("migrator"), clusterHasOnlineNodes));
        tabWidgets.add(createPrimaryDependentTabLink("/query", "💻 Consola SQL", isActive("query"), primaryOnline, primaryReason));
        tabWidgets.add(createProgressTabLink("/connections", "🔌 Conexiones", isActive("connections"),
                "⏳ Cargando Conexiones...",
                "Consultando perfiles de conexión y sincronizando cluster-state.config. Por favor espere..."));
        tabWidgets.add(createUsersDependentTabLink("/users", "👥 Usuarios", isActive("users"),
                canManageUsers, usersReason));
        if (isAdminTab) {
            tabWidgets.add(createClusterConfigActionLink("topbar-cluster-config-btn", "/cluster-config",
                    "📄 cluster-state.config", "tab-pill", isActive("cluster-config")));
        }
        tabWidgets.add(createClusterDependentTabLink("/backups", "💾 Backups", isActive("backups"), clusterHasOnlineNodes));
        Div tabs = Div.of(tabWidgets.toArray(new Widget[0]));
        tabs.modifier(new Modifier().cssClass("flux-tabs"));

        Div toolbar = Div.of(toolbarLeft, tabs);
        toolbar.modifier(new Modifier().cssClass("flux-center-toolbar"));

        // Superficie de contenido que encapsula el widget hijo
        Widget innerContent;
        if (contentWidget != null && extraCenterHtml != null && !extraCenterHtml.isBlank()) {
            innerContent = Div.of(contentWidget, Text.of(extraCenterHtml));
        } else if (contentWidget != null) {
            innerContent = contentWidget;
        } else if (extraCenterHtml != null && !extraCenterHtml.isBlank()) {
            innerContent = Text.of(extraCenterHtml);
        } else {
            innerContent = Div.of();
        }

        Div globalAlert = Div.of();
        globalAlert.id("jettra-cluster-config-alert");
        globalAlert.modifier(new Modifier()
                .attribute("id", "jettra-cluster-config-alert")
                .attribute("role", "alert")
                .style("display:none; padding: 0.75rem 1rem; border-radius: 8px; margin-bottom: 1rem; font-weight: 600; font-size: 0.88rem;"));

        Div contentSurface = Div.of(innerContent);
        contentSurface.id("fluxContentSurface");
        contentSurface.modifier(new Modifier().cssClass("ui-card flux-content-surface"));

        Div center = Div.of(toolbar, globalAlert, contentSurface);
        center.modifier(new Modifier().cssClass("ui-layout-center flux-layout-center"));
        return center;
    }

    private Widget buildActiveConnectionSwitchBar(JettraStorePlugin plugin) {
        ConnectionProfile activeConn = plugin != null ? plugin.getActiveConnection() : null;
        String activeId = (activeConn != null && activeConn.getId() != null) ? activeConn.getId() : "";
        String activeName = (activeConn != null && activeConn.getName() != null && !activeConn.getName().isBlank())
                ? activeConn.getName()
                : ((plugin != null && plugin.isClusterConnected()) ? "Local Clúster" : "Sin conexión activa");
        String activeUrl = (activeConn != null && activeConn.getUrl() != null && !activeConn.getUrl().isBlank())
                ? activeConn.getUrl()
                : ((plugin != null && plugin.isClusterConnected()) ? "tcp://127.0.0.1:50001" : "Desconectado");

        Span prefixLbl = Span.of("🔌 Conexión actual:");
        prefixLbl.modifier(new Modifier().style("font-size: 0.78rem; color: var(--text-muted); font-weight: 700;"));

        Span connNameSpan = Span.of(escapeHtml(activeName));
        connNameSpan.id("active-connection-banner-name");
        connNameSpan.modifier(new Modifier()
                .attribute("id", "active-connection-banner-name")
                .style("font-size: 0.82rem; font-weight: 800; color: #34d399;"));

        Span connUrlSpan = Span.of("(" + escapeHtml(activeUrl) + ")");
        connUrlSpan.id("active-connection-banner-url");
        connUrlSpan.modifier(new Modifier()
                .attribute("id", "active-connection-banner-url")
                .style("font-size: 0.76rem; color: #38bdf8; font-family: monospace;"));

        Div infoGroup = Div.of(prefixLbl, connNameSpan, connUrlSpan);
        infoGroup.id("active-connection-banner");
        infoGroup.modifier(new Modifier()
                .attribute("id", "active-connection-banner")
                .style("display: inline-flex; align-items: center; gap: 0.45rem; flex-wrap: wrap;"));

        JettraFluxSelect connSelect = JettraFluxSelect.of("global-connection-switcher", "connectionId")
                .modifier(new Modifier()
                        .attribute("aria-label", "Cambiar conexión de clúster sin cerrar sesión")
                        .style("width: auto; min-width: 240px; padding: 0.3rem 0.65rem; font-size: 0.8rem; font-weight: 600;"));

        List<ConnectionProfile> profiles = plugin != null ? plugin.getConnectionProfiles() : List.of();
        for (ConnectionProfile cp : profiles) {
            if (cp == null || cp.getId() == null) {
                continue;
            }
            boolean isSel = cp.getId().equalsIgnoreCase(activeId);
            String label = escapeHtml(cp.getName() + " (" + cp.getUrl() + ")" + (cp.isDefault() ? " ★" : ""));
            connSelect.addOption(escapeHtml(cp.getId()), label, isSel);
        }
        if (!activeId.isBlank()) {
            connSelect.selected(activeId);
        }

        String defaultRedirect = "/" + (activeSection != null && !activeSection.isBlank() ? activeSection : "cluster");
        Span switchLbl = Span.of("Cambiar conexión:");
        switchLbl.modifier(new Modifier().style("font-size: 0.76rem; color: var(--text-muted); font-weight: 600; white-space: nowrap;"));

        Form switchForm = Form.of(
                FluxUi.hidden("redirectTo", defaultRedirect),
                switchLbl,
                connSelect
        ).action("/connections/switch").method("POST");
        switchForm.id("connection-switch-form");
        switchForm.modifier(new Modifier()
                .attribute("id", "connection-switch-form")
                .style("display: inline-flex; align-items: center; gap: 0.45rem; margin: 0; flex-wrap: wrap;"));

        Div bar = Div.of(infoGroup, switchForm);
        bar.id("active-connection-bar");
        bar.modifier(new Modifier()
                .attribute("id", "active-connection-bar")
                .style("display: flex; align-items: center; justify-content: space-between; gap: 0.75rem; flex-wrap: wrap; margin-top: 0.65rem; padding: 0.45rem 0.75rem; background: rgba(15, 23, 42, 0.35); border: 1px solid rgba(56, 189, 248, 0.25); border-radius: 10px;"));
        return bar;
    }

    private Widget buildFooter() {
        Div footerLeft = Div.of(Text.of("JettraStore Explorer • Powered by JettraFlux & JettraServer (Java 25 Virtual Threads) • Pure JettraFlux Widgets"));
        Div footerRight = Div.of(
                Text.of("Estado: "),
                FluxUi.coloredSpan("● OPERATIVO", "color: var(--success); font-weight: bold;"),
                Text.of(" • Modo Persistencia: "),
                FluxUi.coloredSpan("[" + storageMode + "]", "font-weight: 700;")
        );

        Div footer = Div.of(footerLeft, footerRight);
        footer.modifier(new Modifier().cssClass("ui-layout-footer flux-layout-footer"));
        return footer;
    }

    private Widget buildOperationProgressOverlay() {
        Header progTitle = Header.of(3, "⏳ Conectando con el clúster...");
        progTitle.id("jettra-operation-progress-title");
        progTitle.modifier(new Modifier()
                .attribute("id", "jettra-operation-progress-title")
                .style("margin: 0 0 0.45rem 0; font-size: 1.05rem; font-weight: 800; color: #38bdf8;"));

        Paragraph progDetail = Paragraph.of("Estableciendo conexión y sincronizando cluster-state.config desde el nodo PRIMARY. Esta operación puede tardar unos segundos...");
        progDetail.id("jettra-operation-progress-detail");
        progDetail.modifier(new Modifier()
                .attribute("id", "jettra-operation-progress-detail")
                .style("margin: 0 0 0.9rem 0; font-size: 0.85rem; color: var(--text-muted); line-height: 1.45;"));

        Div bar = Div.of();
        bar.modifier(new Modifier().cssClass("jettra-progress-bar"));

        Div track = Div.of(bar);
        track.modifier(new Modifier()
                .cssClass("jettra-progress-track")
                .attribute("role", "progressbar")
                .attribute("aria-valuemin", "0")
                .attribute("aria-valuemax", "100")
                .attribute("aria-busy", "true"));

        Div card = Div.of(progTitle, progDetail, track);
        card.modifier(new Modifier().cssClass("jettra-progress-card"));

        Div overlay = Div.of(card);
        overlay.id("jettra-operation-progress-overlay");
        overlay.modifier(new Modifier()
                .attribute("id", "jettra-operation-progress-overlay")
                .attribute("role", "status")
                .attribute("aria-live", "polite")
                .attribute("data-progress-active", "false")
                .cssClass("jettra-progress-overlay"));
        return overlay;
    }

    private static final String CLUSTER_OFFLINE_TOOLTIP =
            "Todos los nodos del clúster están detenidos. Inicie al menos un nodo del clúster para habilitar Nodos, Mapa, Grafo 3D, Estatus, Bases de Datos, Ejemplos y Backups.";

    private static final String PRIMARY_OFFLINE_TOOLTIP =
            "Consola SQL deshabilitada: no hay ningún nodo PRIMARY activo y saludable en el clúster.";

    private static final String USERS_OFFLINE_TOOLTIP =
            "Gestión de usuarios deshabilitada: se requiere una conexión activa con el clúster y un nodo PRIMARY activo.";

    private Link createNavLink(String href, String label, boolean active) {
        Link link = Link.of(href, label);
        String classes = active ? "nav-link active" : "nav-link";
        link.modifier(new Modifier().cssClass(classes));
        return link;
    }

    private Link createClusterConfigActionLink(String id, String href, String label, String baseClass, boolean active) {
        Link link = Link.of(href, label);
        link.id(id);
        String classes = (active ? baseClass + " active" : baseClass) + " js-cluster-config-btn";
        link.modifier(new Modifier()
                .cssClass(classes)
                .attribute("data-cluster-config-action", "true")
                .attribute("data-href", href)
                .attribute("data-base-label", label)
                .attribute("data-progress-title", "⏳ Procesando cluster-state.config...")
                .attribute("data-progress-detail", "Consultando y sincronizando cluster-state.config con el clúster activo. Por favor espere...")
                .attribute("onclick", "if(window.handleClusterConfigAction){return window.handleClusterConfigAction(event,this);}"));
        return link;
    }

    private Link createProgressLink(String href, String label, String baseClass, boolean active,
            String progressTitle, String progressDetail) {
        Link link = Link.of(href, label);
        String classes = (active ? baseClass + " active" : baseClass) + " js-nav-progress";
        String safeTitle = progressTitle != null ? progressTitle.replace("'", "\\'") : "⏳ Cargando...";
        String safeDetail = progressDetail != null ? progressDetail.replace("'", "\\'") : "Procesando operación...";
        link.modifier(new Modifier()
                .cssClass(classes)
                .attribute("data-progress-title", progressTitle != null ? progressTitle : "⏳ Cargando...")
                .attribute("data-progress-detail", progressDetail != null ? progressDetail : "Procesando operación...")
                .attribute("onclick", "if(window.showJettraProgressBar){window.showJettraProgressBar('" + safeTitle + "','" + safeDetail + "');}"));
        return link;
    }

    private Link createProgressNavLink(String href, String label, boolean active,
            String progressTitle, String progressDetail) {
        return createProgressLink(href, label, "nav-link", active, progressTitle, progressDetail);
    }

    private Link createProgressTabLink(String href, String label, boolean active,
            String progressTitle, String progressDetail) {
        return createProgressLink(href, label, "tab-pill", active, progressTitle, progressDetail);
    }

    private Link createPrimaryDependentLink(String id, String href, String baseLabel, String baseClass,
            String disabledClass, boolean active, boolean primaryOnline, String primaryReason) {
        String effectiveTooltip = (primaryReason != null && !primaryReason.isBlank())
                ? primaryReason
                : PRIMARY_OFFLINE_TOOLTIP;
        String displayLabel = primaryOnline ? baseLabel : (baseLabel + " (Sin PRIMARY)");
        Link link = Link.of(primaryOnline ? href : "#", displayLabel);
        link.id(id);
        String classes = (active ? baseClass + " active" : baseClass) + (primaryOnline ? "" : " " + disabledClass);
        Modifier mod = new Modifier()
                .cssClass(classes)
                .attribute("data-requires-primary-online", "true")
                .attribute("data-href", href)
                .attribute("data-base-label", baseLabel);
        if (!primaryOnline) {
            mod.attribute("disabled", "disabled")
               .attribute("aria-disabled", "true")
               .attribute("tabindex", "-1")
               .attribute("onclick", "return false;")
               .attribute("title", effectiveTooltip);
        } else {
            mod.attribute("title", "Consola SQL habilitada: conexión activa con nodo PRIMARY");
        }
        link.modifier(mod);
        return link;
    }

    private Link createUsersDependentLink(String id, String href, String baseLabel, String baseClass,
            String disabledClass, boolean active, boolean canManageUsers, String usersReason) {
        String effectiveTooltip = (usersReason != null && !usersReason.isBlank())
                ? usersReason
                : USERS_OFFLINE_TOOLTIP;
        Link link = Link.of(canManageUsers ? href : "#", baseLabel);
        link.id(id);
        String classes = (active ? baseClass + " active" : baseClass)
                + (canManageUsers ? " js-nav-progress" : " " + disabledClass);
        String pTitle = "⏳ Cargando Usuarios...";
        String pDetail = "Cargando cuentas de usuario, roles y permisos de seguridad. Por favor espere...";
        Modifier mod = new Modifier()
                .cssClass(classes)
                .attribute("data-requires-users-access", "true")
                .attribute("data-href", href)
                .attribute("data-base-label", baseLabel)
                .attribute("data-progress-title", pTitle)
                .attribute("data-progress-detail", pDetail);
        if (!canManageUsers) {
            mod.attribute("disabled", "disabled")
               .attribute("aria-disabled", "true")
               .attribute("tabindex", "-1")
               .attribute("onclick", "return false;")
               .attribute("title", effectiveTooltip);
        } else {
            mod.attribute("onclick", "if(window.showJettraProgressBar){window.showJettraProgressBar('"
                    + pTitle.replace("'", "\\'") + "','" + pDetail.replace("'", "\\'") + "');}")
               .attribute("title", "Gestión de usuarios habilitada: conexión activa con clúster y nodo PRIMARY disponible");
        }
        link.modifier(mod);
        return link;
    }

    private Link createUsersDependentNavLink(String href, String label, boolean active,
            boolean canManageUsers, String usersReason) {
        return createUsersDependentLink("sidebar-users-btn", href, label,
                "nav-link", "flux-nav-disabled", active, canManageUsers, usersReason);
    }

    private Link createUsersDependentTabLink(String href, String label, boolean active,
            boolean canManageUsers, String usersReason) {
        return createUsersDependentLink("topbar-users-btn", href, label,
                "tab-pill", "flux-tab-disabled", active, canManageUsers, usersReason);
    }

    private Link createPrimaryDependentNavLink(String href, String label, boolean active,
            boolean primaryOnline, String primaryReason) {
        return createPrimaryDependentLink("sidebar-query-console-link", href, label,
                "nav-link", "flux-nav-disabled", active, primaryOnline, primaryReason);
    }

    private Link createPrimaryDependentTabLink(String href, String label, boolean active,
            boolean primaryOnline, String primaryReason) {
        return createPrimaryDependentLink("topbar-query-console-btn", href, label,
                "tab-pill", "flux-tab-disabled", active, primaryOnline, primaryReason);
    }

    private Link createClusterDependentNavLink(String href, String label, boolean active, boolean clusterOnline) {
        Link link = Link.of(clusterOnline ? href : "#", label);
        String classes = (active ? "nav-link active" : "nav-link") + (clusterOnline ? "" : " flux-nav-disabled");
        Modifier mod = new Modifier()
                .cssClass(classes)
                .attribute("data-requires-cluster-online", "true")
                .attribute("data-href", href);
        if (!clusterOnline) {
            mod.attribute("disabled", "disabled")
               .attribute("aria-disabled", "true")
               .attribute("tabindex", "-1")
               .attribute("onclick", "return false;")
               .attribute("title", CLUSTER_OFFLINE_TOOLTIP);
        }
        link.modifier(mod);
        return link;
    }

    private Link createExternalNavLink(String href, String label) {
        Link link = Link.of(href, label);
        link.target("_blank");
        link.modifier(new Modifier().cssClass("nav-link"));
        return link;
    }

    private Link createTabLink(String href, String label, boolean active) {
        Link link = Link.of(href, label);
        String classes = active ? "tab-pill active" : "tab-pill";
        link.modifier(new Modifier().cssClass(classes));
        return link;
    }

    private Link createClusterDependentTabLink(String href, String label, boolean active, boolean clusterOnline) {
        Link link = Link.of(clusterOnline ? href : "#", label);
        String classes = (active ? "tab-pill active" : "tab-pill") + (clusterOnline ? "" : " flux-tab-disabled");
        Modifier mod = new Modifier()
                .cssClass(classes)
                .attribute("data-requires-cluster-online", "true")
                .attribute("data-href", href);
        if (!clusterOnline) {
            mod.attribute("disabled", "disabled")
               .attribute("aria-disabled", "true")
               .attribute("tabindex", "-1")
               .attribute("onclick", "return false;")
               .attribute("title", CLUSTER_OFFLINE_TOOLTIP);
        }
        link.modifier(mod);
        return link;
    }

    private boolean isActive(String... keys) {
        for (String k : keys) {
            if (k != null && k.equalsIgnoreCase(activeSection)) {
                return true;
            }
        }
        return false;
    }

    public static String escapeHtml(String text) {
        if (text == null) return "";
        return text.replace("&", "&amp;")
                   .replace("<", "&lt;")
                   .replace(">", "&gt;")
                   .replace("\"", "&quot;")
                   .replace("'", "&#39;");
    }

    private static String getTemplateCss() {
        return """
            :root, [data-theme="dark"] {
              color-scheme: dark;
              --bg-body: #050b14;
              --bg-card: #0c1626;
              --bg-subtle: #132238;
              --bg-top: linear-gradient(90deg, #091a33 0%, #0d284f 50%, #071324 100%);
              --bg-sidebar: #091322;
              --bg-footer: #03080f;
              --text-main: #f8fafc;
              --text-muted: #94a3b8;
              --text-light: #38bdf8;
              --border-subtle: #1e3a5f;
              --primary: #00d4ff;
              --primary-hover: #00b4d8;
              --primary-light: rgba(0, 212, 255, 0.15);
              --success: #10b981;
              --success-light: rgba(16, 185, 129, 0.15);
              --warning: #f59e0b;
              --warning-light: rgba(245, 158, 11, 0.15);
              --danger: #ef4444;
              --danger-light: rgba(239, 68, 68, 0.15);
              --shadow-sm: 0 4px 16px rgba(0, 0, 0, 0.4);
              --sidebar-width: 275px;
            }

            [data-theme="white"] {
              color-scheme: light;
              --bg-body: #f0f6fc;
              --bg-card: #ffffff;
              --bg-subtle: #f1f5f9;
              --bg-top: linear-gradient(90deg, #0284c7 0%, #0369a1 60%, #0f172a 100%);
              --bg-sidebar: #ffffff;
              --bg-footer: #e2e8f0;
              --text-main: #0f172a;
              --text-muted: #475569;
              --text-light: #0284c7;
              --border-subtle: #cbd5e1;
              --primary: #0284c7;
              --primary-hover: #0369a1;
              --primary-light: #e0f2fe;
              --success: #059669;
              --success-light: #d1fae5;
              --warning: #d97706;
              --warning-light: #fef3c7;
              --danger: #dc2626;
              --danger-light: #fee2e2;
              --shadow-sm: 0 2px 8px rgba(2, 132, 199, 0.1);
              --sidebar-width: 275px;
            }

            * { box-sizing: border-box; }

            body.flux-template-body, .flux-template-body {
              font-family: 'Inter', -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
              background-color: var(--bg-body) !important;
              color: var(--text-main) !important;
              transition: background-color 0.2s ease, color 0.2s ease;
            }

            #jettra-flux-root {
              min-height: 100vh;
              display: flex;
              flex-direction: column;
            }

            .flux-layout-top {
              height: 62px;
              background: var(--bg-top);
              color: #ffffff;
              display: flex;
              align-items: center;
              justify-content: space-between;
              padding: 0 1.25rem;
              position: sticky;
              top: 0;
              z-index: 100;
              box-shadow: 0 2px 10px rgba(0,0,0,0.3);
              border-bottom: 1px solid rgba(0, 212, 255, 0.25);
            }

            .flux-brand-badge {
              background: linear-gradient(135deg, #00d4ff, #2563eb);
              color: #ffffff;
              width: 38px;
              height: 38px;
              border-radius: 10px;
              display: flex;
              align-items: center;
              justify-content: center;
              font-weight: 900;
              font-size: 1rem;
              box-shadow: 0 2px 8px rgba(0, 212, 255, 0.45);
            }

            .top-right-group {
              display: flex;
              align-items: center;
              gap: 0.75rem;
            }

            .badge-multinode-on {
              background: rgba(16, 185, 129, 0.2);
              border: 1px solid #10b981;
              color: #34d399 !important;
              transition: all 0.2s ease;
            }
            .badge-multinode-on:hover {
              background: rgba(16, 185, 129, 0.35);
            }
            .badge-multinode-off {
              background: rgba(245, 158, 11, 0.2);
              border: 1px solid #f59e0b;
              color: #fbbf24 !important;
              transition: all 0.2s ease;
            }
            .badge-multinode-off:hover {
              background: rgba(245, 158, 11, 0.35);
            }

            .hamburger-btn {
              display: inline-flex !important;
              flex-direction: column !important;
              justify-content: space-around !important;
              width: 36px !important;
              height: 36px !important;
              background: rgba(255, 255, 255, 0.12) !important;
              border: 1px solid rgba(255, 255, 255, 0.25) !important;
              border-radius: 8px !important;
              cursor: pointer !important;
              padding: 8px !important;
              transition: background 0.2s !important;
            }
            .hamburger-btn:hover { background: rgba(255, 255, 255, 0.22) !important; }
            .hamburger-bar {
              width: 100%;
              height: 2px;
              background-color: #ffffff;
              border-radius: 2px;
              display: block;
            }

            .theme-toggle-btn {
              background: rgba(255, 255, 255, 0.14) !important;
              color: #ffffff !important;
              border: 1px solid rgba(255, 255, 255, 0.28) !important;
              padding: 0.35rem 0.75rem !important;
              border-radius: 9999px !important;
              cursor: pointer !important;
              font-size: 0.8rem !important;
              font-weight: 600 !important;
              display: inline-flex !important;
              align-items: center !important;
              gap: 0.35rem !important;
            }

            .flux-layout-wrapper {
              display: flex;
              flex: 1;
              position: relative;
            }

            .flux-layout-left {
              width: var(--sidebar-width);
              background: var(--bg-sidebar);
              border-right: 1px solid var(--border-subtle);
              padding: 1.25rem 1rem;
              flex-shrink: 0;
              transition: margin-left 0.28s ease, transform 0.28s ease, opacity 0.25s ease;
            }

            .flux-sidebar-banner {
              background: var(--primary-light);
              border: 1px solid rgba(0, 212, 255, 0.35);
              border-radius: 10px;
              padding: 0.75rem 0.85rem;
              margin-bottom: 1.25rem;
            }

            .flux-menu-heading {
              font-size: 0.72rem;
              text-transform: uppercase;
              font-weight: 800;
              color: var(--text-light);
              margin-bottom: 0.55rem;
              letter-spacing: 0.06em;
            }

            .nav-link {
              display: flex;
              align-items: center;
              gap: 0.5rem;
              padding: 0.55rem 0.8rem;
              border-radius: 8px;
              color: var(--text-muted);
              text-decoration: none;
              font-size: 0.88rem;
              font-weight: 500;
              transition: all 0.15s ease;
            }
            .nav-link:hover {
              background: var(--bg-subtle);
              color: var(--text-main);
            }
            .nav-link.active {
              background: var(--primary-light);
              color: var(--primary);
              font-weight: 700;
              border-left: 3px solid var(--primary);
            }

            .flux-layout-center {
              flex: 1;
              padding: 1.75rem;
              overflow-x: hidden;
              max-width: 1440px;
              margin: 0 auto;
              width: 100%;
            }

            .flux-center-toolbar {
              display: flex;
              justify-content: space-between;
              align-items: center;
              flex-wrap: wrap;
              gap: 1rem;
              margin-bottom: 1.5rem;
              padding-bottom: 1rem;
              border-bottom: 1px solid var(--border-subtle);
            }

            .flux-pill-badge {
              background: linear-gradient(135deg, #00d4ff, #2563eb);
              color: #ffffff;
              padding: 0.22rem 0.65rem;
              border-radius: 6px;
              font-size: 0.72rem;
              font-weight: 800;
              letter-spacing: 0.04em;
            }

            .flux-content-surface {
              background: var(--bg-card);
              padding: 1.75rem;
              border-radius: 14px;
              border: 1px solid var(--border-subtle);
              box-shadow: var(--shadow-sm);
            }

            .flux-tabs {
              display: flex;
              gap: 0.45rem;
              flex-wrap: wrap;
            }
            .tab-pill {
              padding: 0.4rem 0.8rem;
              border-radius: 9999px;
              font-size: 0.8rem;
              font-weight: 600;
              text-decoration: none;
              color: var(--text-muted);
              background: var(--bg-card);
              border: 1px solid var(--border-subtle);
              transition: all 0.15s ease;
            }
            .tab-pill:hover {
              color: var(--text-main);
              border-color: var(--primary);
            }
            .tab-pill.active {
              background: var(--primary);
              color: #050b14;
              font-weight: 700;
              border-color: var(--primary);
            }
            .flux-nav-disabled,
            .flux-tab-disabled {
              opacity: 0.42;
              pointer-events: none;
              cursor: not-allowed;
              filter: grayscale(0.45);
            }

            .flux-layout-footer {
              background: var(--bg-footer);
              border-top: 1px solid var(--border-subtle);
              color: var(--text-muted);
              padding: 0.75rem 1.5rem;
              font-size: 0.8rem;
              display: flex;
              justify-content: space-between;
              align-items: center;
              flex-wrap: wrap;
              gap: 0.5rem;
            }

            .kpi-grid {
              display: grid;
              grid-template-columns: repeat(auto-fit, minmax(220px, 1fr));
              gap: 1.15rem;
              margin-bottom: 1.5rem;
            }
            .ui-card {
              background: var(--bg-card);
              border: 1px solid var(--border-subtle);
              border-radius: 12px;
              padding: 1.25rem;
            }
            .kpi-title { font-size: 0.78rem; text-transform: uppercase; color: var(--text-muted); font-weight: 700; }
            .kpi-value { font-size: 1.55rem; font-weight: 800; margin: 0.35rem 0; color: var(--text-main); }
            .kpi-sub { font-size: 0.8rem; color: var(--text-muted); }

            .app-input {
              width: 100%;
              padding: 0.55rem 0.75rem;
              border-radius: 6px;
              border: 1px solid var(--border-subtle);
              background: var(--bg-body);
              color: var(--text-main);
              font-size: 0.875rem;
              outline: none;
            }
            .app-input:focus {
              border-color: var(--primary);
            }
            select,
            select.app-input {
              background-color: var(--bg-body) !important;
              color: var(--text-main) !important;
              color-scheme: dark;
            }
            select option,
            select.app-input option {
              background-color: #0c1626 !important;
              color: #f8fafc !important;
            }
            [data-theme="dark"] select,
            [data-theme="dark"] select.app-input {
              background-color: #0c1626 !important;
              color: #f8fafc !important;
              color-scheme: dark !important;
            }
            [data-theme="dark"] select option,
            [data-theme="dark"] select.app-input option {
              background-color: #0c1626 !important;
              color: #f8fafc !important;
            }
            [data-theme="white"] select,
            [data-theme="white"] select.app-input {
              background-color: #ffffff !important;
              color: #0f172a !important;
              color-scheme: light !important;
            }
            [data-theme="white"] select option,
            [data-theme="white"] select.app-input option {
              background-color: #ffffff !important;
              color: #0f172a !important;
            }
            .jettra-select-wrap {
              position: relative;
              width: 100%;
              display: block;
            }
            .jettra-select-trigger {
              width: 100%;
              padding: 0.55rem 0.75rem;
              border-radius: 6px;
              border: 1px solid var(--border-subtle);
              background: var(--bg-body);
              color: var(--text-main);
              font-size: 0.875rem;
              display: flex;
              align-items: center;
              justify-content: space-between;
              gap: 0.5rem;
              cursor: pointer;
              text-align: left;
              outline: none;
            }
            .jettra-select-trigger:focus,
            .jettra-select-wrap.is-open .jettra-select-trigger {
              border-color: var(--primary);
            }
            .jettra-select-menu {
              display: none;
              position: absolute;
              top: calc(100% + 4px);
              left: 0;
              right: 0;
              min-width: 100%;
              max-height: 260px;
              overflow-y: auto;
              background: var(--bg-card);
              color: var(--text-main);
              border: 1px solid var(--border-subtle);
              border-radius: 8px;
              box-shadow: var(--shadow-sm);
              z-index: 2000;
              padding: 0.25rem;
            }
            .jettra-select-wrap.is-open .jettra-select-menu {
              display: block;
            }
            .jettra-select-option {
              padding: 0.45rem 0.65rem;
              border-radius: 6px;
              font-size: 0.85rem;
              color: var(--text-main);
              cursor: pointer;
              white-space: nowrap;
              overflow: hidden;
              text-overflow: ellipsis;
            }
            .jettra-select-option:hover {
              background: var(--primary-light);
              color: var(--primary);
            }
            .jettra-select-option.is-selected {
              background: var(--primary-light);
              color: var(--primary);
              font-weight: 700;
            }
            .espresso-modal-overlay {
              position: fixed !important;
              inset: 0 !important;
              width: 100vw !important;
              height: 100vh !important;
              z-index: 3000 !important;
              background: rgba(2, 6, 23, 0.75) !important;
              backdrop-filter: blur(4px);
              align-items: center !important;
              justify-content: center !important;
              padding: 1.5rem !important;
              overflow-y: auto !important;
            }
            .espresso-modal-content {
              background: var(--bg-card) !important;
              color: var(--text-main) !important;
              border: 1px solid var(--border-subtle) !important;
              border-radius: 12px !important;
              padding: 1.5rem !important;
              max-width: 1060px !important;
              width: 95% !important;
              max-height: 90vh !important;
              overflow-y: auto !important;
              box-shadow: 0 20px 50px rgba(0, 0, 0, 0.65) !important;
            }
            .app-btn-primary {
              background: var(--primary);
              color: #050b14;
              border: none;
              padding: 0.55rem 1rem;
              border-radius: 6px;
              font-weight: 700;
              cursor: pointer;
              font-size: 0.875rem;
              display: inline-flex;
              align-items: center;
              gap: 0.4rem;
              text-decoration: none;
              transition: opacity 0.2s ease;
            }
            .app-btn-primary:hover { opacity: 0.9; }
            .app-btn-secondary {
              background: var(--bg-subtle);
              color: var(--text-main);
              border: 1px solid var(--border-subtle);
              padding: 0.5rem 0.95rem;
              border-radius: 6px;
              font-weight: 600;
              cursor: pointer;
              font-size: 0.85rem;
              text-decoration: none;
              display: inline-flex;
              align-items: center;
              gap: 0.4rem;
            }
            .app-btn-danger {
              background: var(--danger);
              color: #ffffff;
              border: none;
              padding: 0.45rem 0.85rem;
              border-radius: 6px;
              font-weight: 600;
              cursor: pointer;
              font-size: 0.82rem;
              text-decoration: none;
              display: inline-flex;
              align-items: center;
              gap: 0.3rem;
            }
            .app-btn-warning {
              background: var(--warning);
              color: #050b14;
              border: none;
              padding: 0.45rem 0.85rem;
              border-radius: 6px;
              font-weight: 700;
              cursor: pointer;
              font-size: 0.82rem;
              text-decoration: none;
              display: inline-flex;
              align-items: center;
              gap: 0.3rem;
            }

            .jettra-table-responsive {
              width: 100%;
              max-width: 100%;
              overflow-x: auto;
              -webkit-overflow-scrolling: touch;
            }
            .ui-card,
            .flux-layout-center,
            .flux-content-surface {
              min-width: 0;
              max-width: 100%;
            }
            .app-table {
              width: 100%;
              border-collapse: collapse;
              text-align: left;
              font-size: 0.875rem;
            }
            .app-table th {
              background: var(--bg-subtle);
              color: var(--text-muted);
              font-size: 0.75rem;
              text-transform: uppercase;
              padding: 0.75rem 1rem;
              border-bottom: 1px solid var(--border-subtle);
            }
            .app-table td {
              padding: 0.8rem 1rem;
              border-bottom: 1px solid var(--border-subtle);
            }
            .app-table tr:hover td {
              background: rgba(0, 212, 255, 0.04);
            }

            @media (min-width: 901px) {
              body.sidebar-collapsed .flux-layout-left {
                margin-left: calc(-1 * var(--sidebar-width));
                opacity: 0;
                pointer-events: none;
              }
            }
            @media (max-width: 900px) {
              .hide-mobile { display: none !important; }
              .flux-layout-left {
                position: fixed;
                top: 62px;
                left: 0;
                bottom: 0;
                z-index: 1001;
                transform: translateX(-100%);
                box-shadow: 4px 0 15px rgba(0,0,0,0.5);
              }
              body.mobile-sidebar-open .flux-layout-left {
                transform: translateX(0);
              }
              .sidebar-backdrop {
                display: none;
                position: fixed;
                inset: 62px 0 0 0;
                background: rgba(0,0,0,0.55);
                z-index: 1000;
              }
              body.mobile-sidebar-open .sidebar-backdrop {
                display: block;
              }
            }
            @media (max-width: 640px) {
              .flux-layout-center {
                padding: 0.65rem !important;
              }
              .flux-content-surface,
              .ui-card {
                padding: 0.75rem !important;
              }
              .kpi-grid {
                grid-template-columns: 1fr !important;
              }
              .espresso-datatable,
              .app-table {
                display: block !important;
                width: 100% !important;
              }
              .espresso-datatable thead,
              .app-table thead {
                display: none !important;
              }
              .espresso-datatable tbody,
              .app-table tbody {
                display: block !important;
                width: 100% !important;
              }
              .espresso-datatable tr,
              .app-table tr {
                display: block !important;
                background: var(--bg-subtle);
                border: 1px solid var(--border-subtle);
                border-radius: 8px;
                padding: 0.5rem 0.75rem;
                margin-bottom: 0.75rem;
              }
              .espresso-datatable td,
              .app-table td {
                display: flex !important;
                justify-content: space-between;
                align-items: center;
                gap: 0.65rem;
                flex-wrap: wrap;
                padding: 0.45rem 0 !important;
                border-bottom: 1px solid rgba(148, 163, 184, 0.14) !important;
                text-align: right !important;
                word-break: break-word;
              }
              .espresso-datatable td:last-child,
              .app-table td:last-child {
                border-bottom: none !important;
                justify-content: flex-end;
              }
              .espresso-datatable td[data-label]::before,
              .app-table td[data-label]::before {
                content: attr(data-label);
                font-size: 0.7rem;
                font-weight: 700;
                text-transform: uppercase;
                color: var(--text-muted);
                text-align: left;
                margin-right: auto;
              }
            }

            .jettra-progress-overlay {
              display: none;
              position: fixed;
              inset: 0;
              z-index: 5000;
              background: rgba(2, 6, 23, 0.72);
              backdrop-filter: blur(4px);
              align-items: center;
              justify-content: center;
              padding: 1.5rem;
            }
            .jettra-progress-overlay.is-visible {
              display: flex !important;
            }
            .jettra-progress-card {
              width: 100%;
              max-width: 460px;
              background: var(--bg-card);
              border: 1px solid rgba(56, 189, 248, 0.55);
              border-radius: 14px;
              padding: 1.4rem 1.6rem;
              box-shadow: 0 20px 45px rgba(0, 0, 0, 0.45);
            }
            .jettra-progress-track {
              width: 100%;
              height: 10px;
              border-radius: 9999px;
              background: rgba(148, 163, 184, 0.2);
              overflow: hidden;
              position: relative;
            }
            .jettra-progress-bar {
              position: absolute;
              top: 0;
              bottom: 0;
              width: 42%;
              border-radius: 9999px;
              background: linear-gradient(90deg, #00d4ff, #2563eb, #10b981);
              animation: jettraIndeterminateSlide 1.15s infinite ease-in-out;
            }
            @keyframes jettraIndeterminateSlide {
              0% { left: -45%; }
              50% { left: 32%; width: 52%; }
              100% { left: 102%; }
            }
            [data-cluster-config-action="true"].is-loading,
            .js-cluster-config-btn.is-loading {
              opacity: 0.55 !important;
              pointer-events: none !important;
              cursor: wait !important;
            }
        """;
    }

    private static String getTemplateScript() {
        return """
            (function() {
              const savedTheme = localStorage.getItem('jettra-theme') || 'dark';
              document.documentElement.setAttribute('data-theme', savedTheme);
              if (document.body) {
                document.body.classList.add('flux-template-body', 'app-body');
              }
            })();

            function updateThemeButtonUI(theme) {
              const icon = document.getElementById('themeIcon');
              const label = document.getElementById('themeLabel');
              if (icon) icon.textContent = theme === 'white' ? '☀️' : '🌙';
              if (label) label.textContent = theme === 'white' ? 'Claro' : 'Oscuro';
            }

            function toggleTheme() {
              const current = document.documentElement.getAttribute('data-theme') || 'dark';
              const next = current === 'dark' ? 'white' : 'dark';
              document.documentElement.setAttribute('data-theme', next);
              localStorage.setItem('jettra-theme', next);
              document.cookie = "jettra_theme=" + next + "; path=/; max-age=31536000";
              updateThemeButtonUI(next);
            }

            function toggleSidebar() {
              const isMobile = window.innerWidth <= 900;
              if (isMobile) {
                document.body.classList.toggle('mobile-sidebar-open');
              } else {
                document.body.classList.toggle('sidebar-collapsed');
              }
            }

            window.addEventListener('resize', function() {
              if (window.innerWidth > 900) {
                document.body.classList.remove('mobile-sidebar-open');
              }
            });

            window.showJettraProgressBar = function(title, detail) {
              const overlay = document.getElementById('jettra-operation-progress-overlay');
              const titleEl = document.getElementById('jettra-operation-progress-title');
              const detailEl = document.getElementById('jettra-operation-progress-detail');
              if (titleEl && title) titleEl.textContent = title;
              if (detailEl && detail) detailEl.textContent = detail;
              if (overlay) {
                overlay.setAttribute('data-progress-active', 'true');
                overlay.classList.add('is-visible');
              }
            };

            window.hideJettraProgressBar = function() {
              const overlay = document.getElementById('jettra-operation-progress-overlay');
              if (overlay) {
                overlay.setAttribute('data-progress-active', 'false');
                overlay.classList.remove('is-visible');
              }
            };

            window.__jettraClusterConfigInFlight = false;
            window.setClusterConfigActionBusy = function(busy) {
              document.querySelectorAll('[data-cluster-config-action="true"]').forEach(function(btn) {
                if (busy) {
                  btn.classList.add('is-loading');
                  btn.setAttribute('disabled', 'disabled');
                  btn.setAttribute('aria-disabled', 'true');
                  btn.setAttribute('aria-busy', 'true');
                } else {
                  btn.classList.remove('is-loading');
                  btn.removeAttribute('disabled');
                  btn.removeAttribute('aria-disabled');
                  btn.removeAttribute('aria-busy');
                }
              });
            };
            window.showClusterConfigAlert = function(msg, isError) {
              const alertBox = document.getElementById('jettra-cluster-config-alert');
              if (!alertBox) return;
              if (!msg) {
                alertBox.style.display = 'none';
                alertBox.textContent = '';
                return;
              }
              alertBox.style.display = 'block';
              alertBox.style.background = isError ? 'rgba(239, 68, 68, 0.16)' : 'rgba(16, 185, 129, 0.16)';
              alertBox.style.border = isError ? '1px solid #ef4444' : '1px solid #10b981';
              alertBox.style.color = isError ? '#fca5a5' : '#6ee7b7';
              alertBox.textContent = (isError ? '⚠️ ' : '✅ ') + msg;
            };
            window.runClusterConfigAsyncRequest = async function(targetUrl, fetchInit, title, detail, successMsg) {
              if (window.__jettraClusterConfigInFlight) {
                return false;
              }
              window.__jettraClusterConfigInFlight = true;
              window.setClusterConfigActionBusy(true);
              if (typeof window.showJettraProgressBar === 'function') {
                window.showJettraProgressBar(
                  title || '⏳ Procesando cluster-state.config...',
                  detail || 'Consultando y sincronizando cluster-state.config con el clúster activo. Por favor espere...'
                );
              }
              const timeoutMs = Number(window.JETTRA_CLUSTER_CONFIG_TIMEOUT_MS || 15000);
              const controller = typeof AbortController !== 'undefined' ? new AbortController() : null;
              const timerId = controller ? setTimeout(function() { controller.abort(); }, timeoutMs) : null;
              try {
                const reqOpts = Object.assign({ cache: 'no-store', credentials: 'same-origin' }, fetchInit || {});
                if (controller) reqOpts.signal = controller.signal;
                const res = await fetch(targetUrl, reqOpts);
                const htmlText = await res.text();
                if (!res.ok) {
                  throw new Error('Error HTTP ' + res.status + ' al procesar cluster-state.config.');
                }
                const parsed = new DOMParser().parseFromString(htmlText, 'text/html');
                const nextSurface = parsed.getElementById('fluxContentSurface');
                const curSurface = document.getElementById('fluxContentSurface');
                if (nextSurface && curSurface) {
                  curSurface.innerHTML = nextSurface.innerHTML;
                }
                if (window.history && typeof window.history.pushState === 'function' && reqOpts.method !== 'POST') {
                  window.history.pushState(null, '', targetUrl);
                }
                document.querySelectorAll('.tab-pill, .nav-link').forEach(function(el) {
                  if (el.getAttribute('data-cluster-config-action') === 'true'
                      && (el.id === 'topbar-cluster-config-btn' || el.id === 'sidebar-cluster-config-btn')) {
                    el.classList.add('active');
                  } else if (el.classList.contains('active') && !el.closest('#fluxContentSurface')) {
                    el.classList.remove('active');
                  }
                });
                if (typeof window.bindClusterConfigForm === 'function') {
                  window.bindClusterConfigForm();
                }
                window.showClusterConfigAlert(successMsg || 'cluster-state.config cargado y sincronizado correctamente.', false);
                return true;
              } catch (err) {
                const isTimeout = err && err.name === 'AbortError';
                const reason = isTimeout
                  ? 'Tiempo de espera agotado (' + timeoutMs + ' ms) al consultar cluster-state.config en el clúster.'
                  : (err && err.message ? err.message : 'Error de comunicación con el clúster al procesar cluster-state.config.');
                window.showClusterConfigAlert(reason, true);
                return false;
              } finally {
                if (timerId) clearTimeout(timerId);
                if (typeof window.hideJettraProgressBar === 'function') {
                  window.hideJettraProgressBar();
                }
                window.setClusterConfigActionBusy(false);
                window.__jettraClusterConfigInFlight = false;
              }
            };
            window.handleClusterConfigAction = function(event, triggerEl) {
              if (event) event.preventDefault();
              if (!triggerEl || window.__jettraClusterConfigInFlight || triggerEl.getAttribute('aria-busy') === 'true') {
                return false;
              }
              const targetUrl = triggerEl.getAttribute('data-href') || triggerEl.getAttribute('href') || '/cluster-config';
              const title = triggerEl.getAttribute('data-progress-title') || '⏳ Procesando cluster-state.config...';
              const detail = triggerEl.getAttribute('data-progress-detail') || 'Consultando cluster-state.config desde el nodo PRIMARY...';
              window.runClusterConfigAsyncRequest(targetUrl, { method: 'GET' }, title, detail,
                'cluster-state.config actualizado correctamente.');
              return false;
            };
            window.bindClusterConfigForm = function() {
              const cfgForm = document.getElementById('clusterConfigForm');
              if (!cfgForm || cfgForm.dataset.asyncBound === '1') return;
              cfgForm.dataset.asyncBound = '1';
              cfgForm.addEventListener('submit', function(ev) {
                ev.preventDefault();
                if (window.__jettraClusterConfigInFlight) return false;
                const submitter = ev.submitter || document.getElementById('btnSaveClusterConfig');
                const actionVal = submitter && submitter.value ? submitter.value : 'save_config';
                const editor = document.getElementById('clusterConfigEditor');
                const body = new URLSearchParams();
                body.set('action', actionVal);
                body.set('clusterConfigContent', editor ? editor.value : '');
                const isSync = actionVal === 'sync_cluster_config';
                window.runClusterConfigAsyncRequest('/cluster-config', {
                  method: 'POST',
                  headers: { 'Content-Type': 'application/x-www-form-urlencoded; charset=UTF-8' },
                  body: body.toString()
                },
                isSync ? '⏳ Sincronizando cluster-state.config...' : '⏳ Guardando cluster-state.config...',
                isSync ? 'Replicando cluster-state.config hacia todos los nodos del clúster...' : 'Validando integridad y replicando cluster-state.config al nodo PRIMARY...',
                isSync ? 'Sincronización de cluster-state.config completada.' : 'Archivo cluster-state.config guardado y replicado.');
                return false;
              });
            };

            window.addEventListener('pageshow', function() {
              if (typeof window.hideJettraProgressBar === 'function') {
                window.hideJettraProgressBar();
              }
            });

            document.addEventListener('DOMContentLoaded', function() {
              const saved = localStorage.getItem('jettra-theme') || 'dark';
              updateThemeButtonUI(saved);

              let lastClusterSig = null;
              function isHealthyPrimaryNodeEntry(n) {
                if (!n) return false;
                const role = String(n.role || '').toUpperCase();
                const raft = String(n.raftState || 'LEADER').toUpperCase();
                return (role === 'PRIMARY' || role === 'LEADER')
                  && Boolean(n.online || n.active)
                  && raft !== 'DISCONNECTED'
                  && raft !== 'ELECTION'
                  && raft !== 'TRANSITIONING'
                  && raft !== 'STANDBY'
                  && raft !== 'CANDIDATE';
              }
              function hasHealthyPrimaryCluster(data) {
                if (!data) return false;
                const role = String(data.primaryRole || '').toUpperCase();
                const topFlag = Boolean(data.primaryOnline && data.primaryActive && (role === 'PRIMARY' || role === 'LEADER'));
                const hasLivePrimaryInNodes = Array.isArray(data.nodes) && data.nodes.some(isHealthyPrimaryNodeEntry);
                return topFlag && hasLivePrimaryInNodes;
              }
              let lastObservedSwitchEpoch = 0;
              let pollAbortController = null;
              let switchAbortController = null;
              let switchSequence = 0;

              function applyTopbarClusterData(data) {
                if (!data) return;
                if (typeof data.connectionSwitchEpoch === 'number') {
                  if (data.connectionSwitchEpoch < lastObservedSwitchEpoch) {
                    return;
                  }
                  lastObservedSwitchEpoch = data.connectionSwitchEpoch;
                }
                const primaryHealthy = hasHealthyPrimaryCluster(data);
                const unavailableReason = data.primaryStatusReason || 'Consola SQL deshabilitada: no hay ningún nodo PRIMARY activo y saludable en el clúster.';
                const badge = document.getElementById('topbar-primary-status');
                if (badge) {
                  const curr = String(primaryHealthy);
                  badge.setAttribute('data-online', curr);
                  if (data.primaryNodeId) {
                    badge.setAttribute('data-primary-id', data.primaryNodeId);
                  }
                  badge.setAttribute('title', primaryHealthy
                    ? ('Nodo maestro PRIMARY (' + (data.primaryNodeId || 'PRIMARY') + ') ONLINE')
                    : unavailableReason);
                  if (primaryHealthy) {
                    badge.textContent = '● PRIMARY: ONLINE';
                    badge.style.background = 'rgba(16,185,129,0.18)';
                    badge.style.borderColor = '#10b981';
                    badge.style.color = '#34d399';
                  } else {
                    badge.textContent = '○ PRIMARY: OFFLINE';
                    badge.style.background = 'rgba(239,68,68,0.25)';
                    badge.style.borderColor = '#ef4444';
                    badge.style.color = '#ef4444';
                  }
                }
                const nodeChip = document.getElementById('topbar-primary-node');
                if (nodeChip) {
                  nodeChip.textContent = primaryHealthy && data.primaryNodeId ? ('[' + data.primaryNodeId + ']') : '[Sin PRIMARY]';
                }
                const connBadgeEl = document.getElementById('topbar-connection-name');
                if (connBadgeEl && data.activeConnectionName !== undefined) {
                  connBadgeEl.textContent = '🔌 ' + (data.activeConnectionName || 'Sin conexión activa');
                }
                const bannerNameEl = document.getElementById('active-connection-banner-name');
                if (bannerNameEl && data.activeConnectionName !== undefined) {
                  bannerNameEl.textContent = data.activeConnectionName || 'Sin conexión activa';
                }
                const bannerUrlEl = document.getElementById('active-connection-banner-url');
                if (bannerUrlEl && data.activeConnectionUrl !== undefined) {
                  bannerUrlEl.textContent = '(' + (data.activeConnectionUrl || 'Desconectado') + ')';
                }
                const switcherEl = document.getElementById('global-connection-switcher');
                if (switcherEl && data.activeConnectionId && switcherEl.value !== data.activeConnectionId) {
                  const hasOpt = Array.from(switcherEl.options).some(function(o) { return o.value === data.activeConnectionId; });
                  if (hasOpt) {
                    switcherEl.value = data.activeConnectionId;
                  }
                }
                document.querySelectorAll('[data-requires-primary-online="true"]').forEach(function(el) {
                  const origHref = el.getAttribute('data-href') || '/query';
                  const baseLabel = el.getAttribute('data-base-label') || '💻 Consola SQL';
                  if (primaryHealthy) {
                    el.classList.remove('flux-nav-disabled', 'flux-tab-disabled');
                    el.removeAttribute('disabled');
                    el.removeAttribute('aria-disabled');
                    el.removeAttribute('tabindex');
                    el.removeAttribute('onclick');
                    el.setAttribute('href', origHref);
                    el.textContent = baseLabel;
                    el.setAttribute('title', 'Consola SQL habilitada: conexión activa con nodo PRIMARY (' + (data.primaryNodeId || 'PRIMARY') + ')');
                  } else {
                    if (el.classList.contains('nav-link')) el.classList.add('flux-nav-disabled');
                    if (el.classList.contains('tab-pill')) el.classList.add('flux-tab-disabled');
                    el.setAttribute('disabled', 'disabled');
                    el.setAttribute('aria-disabled', 'true');
                    el.setAttribute('tabindex', '-1');
                    el.setAttribute('onclick', 'return false;');
                    el.setAttribute('href', '#');
                    el.textContent = baseLabel + ' (Sin PRIMARY)';
                    el.setAttribute('title', unavailableReason);
                  }
                });
                const anyOnline = Array.isArray(data.nodes) && data.nodes.some(n => Boolean(n.online || n.active));
                const clusterConnected = (data.clusterConnected !== undefined ? Boolean(data.clusterConnected) : true) && anyOnline;
                const canManageUsers = (data.canManageUsers !== undefined
                  ? (Boolean(data.canManageUsers) && clusterConnected && primaryHealthy)
                  : (clusterConnected && primaryHealthy));
                const usersReason = data.usersUnavailableReason
                  || (!clusterConnected
                      ? 'Gestión de usuarios deshabilitada: se requiere una conexión activa con el clúster y un nodo PRIMARY activo.'
                      : unavailableReason);
                document.querySelectorAll('[data-requires-users-access="true"]').forEach(function(el) {
                  const origHref = el.getAttribute('data-href') || '/users';
                  const pTitle = el.getAttribute('data-progress-title') || '⏳ Cargando Usuarios...';
                  const pDetail = el.getAttribute('data-progress-detail') || 'Cargando cuentas de usuario...';
                  if (canManageUsers) {
                    el.classList.remove('flux-nav-disabled', 'flux-tab-disabled');
                    el.classList.add('js-nav-progress');
                    el.removeAttribute('disabled');
                    el.removeAttribute('aria-disabled');
                    el.removeAttribute('tabindex');
                    el.setAttribute('href', origHref);
                    el.setAttribute('onclick', "if(window.showJettraProgressBar){window.showJettraProgressBar('"
                      + pTitle.replace(/'/g, "\\'") + "','" + pDetail.replace(/'/g, "\\'") + "');}");
                    el.setAttribute('title', 'Gestión de usuarios habilitada: conexión activa con clúster y nodo PRIMARY disponible');
                  } else {
                    if (el.classList.contains('nav-link')) el.classList.add('flux-nav-disabled');
                    if (el.classList.contains('tab-pill')) el.classList.add('flux-tab-disabled');
                    el.setAttribute('disabled', 'disabled');
                    el.setAttribute('aria-disabled', 'true');
                    el.setAttribute('tabindex', '-1');
                    el.setAttribute('onclick', 'return false;');
                    el.setAttribute('href', '#');
                    el.setAttribute('title', usersReason);
                  }
                });
                const usersRoot = document.getElementById('users-management-root');
                if (usersRoot) {
                  const liveBanner = document.getElementById('users-live-unavailable-banner');
                  if (liveBanner) {
                    liveBanner.style.display = canManageUsers ? 'none' : 'block';
                    const liveMsgEl = document.getElementById('users-live-unavailable-msg');
                    if (liveMsgEl) {
                      liveMsgEl.textContent = usersReason;
                    }
                  }
                  usersRoot.querySelectorAll('[data-users-mutation="true"], form[action="/users"] button[type="submit"], form[action="/users"] input, form[action="/users"] select').forEach(function(ctrl) {
                    if (canManageUsers) {
                      ctrl.removeAttribute('disabled');
                      ctrl.removeAttribute('aria-disabled');
                    } else {
                      ctrl.setAttribute('disabled', 'disabled');
                      ctrl.setAttribute('aria-disabled', 'true');
                    }
                  });
                }
                document.querySelectorAll('[data-requires-cluster-online="true"]').forEach(function(el) {
                  const origHref = el.getAttribute('data-href') || '#';
                  if (anyOnline) {
                    el.classList.remove('flux-nav-disabled', 'flux-tab-disabled');
                    el.removeAttribute('disabled');
                    el.removeAttribute('aria-disabled');
                    el.removeAttribute('tabindex');
                    el.removeAttribute('onclick');
                    el.setAttribute('href', origHref);
                    el.removeAttribute('title');
                  } else {
                    if (el.classList.contains('nav-link')) el.classList.add('flux-nav-disabled');
                    if (el.classList.contains('tab-pill')) el.classList.add('flux-tab-disabled');
                    el.setAttribute('disabled', 'disabled');
                    el.setAttribute('aria-disabled', 'true');
                    el.setAttribute('tabindex', '-1');
                    el.setAttribute('onclick', 'return false;');
                    el.setAttribute('href', '#');
                    el.setAttribute('title', 'Todos los nodos del clúster están detenidos. Inicie al menos un nodo del clúster para habilitar Nodos, Mapa, Grafo 3D, Estatus, Bases de Datos, Ejemplos y Backups.');
                  }
                });
                const sig = primaryHealthy + ':' + clusterConnected + ':' + canManageUsers + ':' + (data.primaryNodeId || '') + ':' + (data.catalogSignature || '') + ':' + (data.nodes || []).map(n => n.id + ':' + n.role + ':' + n.raftState + ':' + n.online + ':' + (n.syncState || '')).join('|');
                if (lastClusterSig !== sig) {
                  lastClusterSig = sig;
                  if (typeof window.applyClusterLiveData === 'function') {
                    window.applyClusterLiveData(data);
                  }
                }
                const path = window.location.pathname || '';
                if (data.catalogSignature && (path.startsWith('/databases') || path.startsWith('/explorer') || path.startsWith('/users'))) {
                  if (!window._jettraInitialCatalogSig) {
                    window._jettraInitialCatalogSig = data.catalogSignature;
                  } else if (window._jettraInitialCatalogSig !== data.catalogSignature) {
                    const activeEl = document.activeElement;
                    const editing = activeEl && (activeEl.tagName === 'INPUT' || activeEl.tagName === 'TEXTAREA' || activeEl.tagName === 'SELECT');
                    const modalOpen = Array.from(document.querySelectorAll('.ui-dialog,[role="dialog"]')).some(m => m.style && m.style.display === 'flex');
                    if (!editing && !modalOpen && !window._jettraCatalogReloadPending) {
                      window._jettraCatalogReloadPending = true;
                      window._jettraInitialCatalogSig = data.catalogSignature;
                      setTimeout(function() { window.location.reload(); }, 450);
                    }
                  }
                }
              }

              async function pollClusterHealth() {
                if (pollAbortController) {
                  try { pollAbortController.abort(); } catch (e) {}
                }
                pollAbortController = typeof AbortController === 'function' ? new AbortController() : null;
                const reqEpochBefore = lastObservedSwitchEpoch;
                try {
                  const res = await fetch('/api/cluster/status', {
                    cache: 'no-store',
                    credentials: 'same-origin',
                    signal: pollAbortController ? pollAbortController.signal : undefined
                  });
                  if (res.status === 401) {
                    if (!window.location.pathname.startsWith('/login')) {
                      window.location.href = '/login?error=session_expired';
                    }
                    return;
                  }
                  if (!res.ok) return;
                  const data = await res.json();
                  if (typeof data.connectionSwitchEpoch === 'number' && data.connectionSwitchEpoch < reqEpochBefore) {
                    return;
                  }
                  applyTopbarClusterData(data);
                } catch (e) {
                  if (e && e.name === 'AbortError') return;
                  applyTopbarClusterData({
                    primaryOnline: false,
                    primaryActive: false,
                    primaryRole: 'NONE',
                    primaryNodeId: '',
                    primaryStatusReason: 'Pérdida de conectividad con JettraStoreExplorer / nodo PRIMARY del clúster.',
                    nodes: []
                  });
                }
              }
              window.refreshTopbarClusterStatus = pollClusterHealth;

              function initThemedSelects() {
                const selects = document.querySelectorAll('select.app-input');
                selects.forEach(function(sel) {
                  if (sel.dataset.jettraSelectInit === '1') return;
                  sel.dataset.jettraSelectInit = '1';

                  const wrap = document.createElement('div');
                  wrap.className = 'jettra-select-wrap';
                  if (sel.style.width === 'auto') {
                    wrap.style.width = 'auto';
                  }

                  const trigger = document.createElement('button');
                  trigger.type = 'button';
                  trigger.className = 'jettra-select-trigger';
                  if (sel.style.height) trigger.style.height = sel.style.height;
                  if (sel.style.padding) trigger.style.padding = sel.style.padding;
                  if (sel.style.fontSize) trigger.style.fontSize = sel.style.fontSize;

                  const labelSpan = document.createElement('span');
                  labelSpan.style.overflow = 'hidden';
                  labelSpan.style.textOverflow = 'ellipsis';
                  labelSpan.style.whiteSpace = 'nowrap';

                  const arrowSpan = document.createElement('span');
                  arrowSpan.textContent = '▾';
                  arrowSpan.style.fontSize = '0.75rem';
                  arrowSpan.style.opacity = '0.8';

                  trigger.appendChild(labelSpan);
                  trigger.appendChild(arrowSpan);

                  const menu = document.createElement('div');
                  menu.className = 'jettra-select-menu';

                  function syncOptions() {
                    menu.innerHTML = '';
                    const selectedOpt = sel.options[sel.selectedIndex];
                    labelSpan.textContent = selectedOpt ? selectedOpt.text : '';
                    Array.from(sel.options).forEach(function(opt, idx) {
                      const item = document.createElement('div');
                      item.className = 'jettra-select-option' + (idx === sel.selectedIndex ? ' is-selected' : '');
                      item.textContent = opt.text;
                      item.setAttribute('data-value', opt.value);
                      item.addEventListener('click', function(ev) {
                        ev.stopPropagation();
                        sel.selectedIndex = idx;
                        sel.value = opt.value;
                        labelSpan.textContent = opt.text;
                        wrap.classList.remove('is-open');
                        syncOptions();
                        sel.dispatchEvent(new Event('change', { bubbles: true }));
                      });
                      menu.appendChild(item);
                    });
                  }

                  syncOptions();

                  trigger.addEventListener('click', function(ev) {
                    ev.stopPropagation();
                    const wasOpen = wrap.classList.contains('is-open');
                    document.querySelectorAll('.jettra-select-wrap.is-open').forEach(function(w) {
                      w.classList.remove('is-open');
                    });
                    if (!wasOpen) {
                      wrap.classList.add('is-open');
                    }
                  });

                  sel.style.position = 'absolute';
                  sel.style.opacity = '0';
                  sel.style.pointerEvents = 'none';
                  sel.style.width = '1px';
                  sel.style.height = '1px';
                  sel.tabIndex = -1;

                  sel.parentNode.insertBefore(wrap, sel);
                  wrap.appendChild(sel);
                  wrap.appendChild(trigger);
                  wrap.appendChild(menu);
                });

                document.addEventListener('click', function() {
                  document.querySelectorAll('.jettra-select-wrap.is-open').forEach(function(w) {
                    w.classList.remove('is-open');
                  });
                });
              }

              function initResponsiveDatatables() {
                const tables = document.querySelectorAll('table.espresso-datatable, table.app-table');
                tables.forEach(function(tbl) {
                  if (!tbl.parentElement || !tbl.parentElement.classList.contains('jettra-table-responsive')) {
                    const wrap = document.createElement('div');
                    wrap.className = 'jettra-table-responsive';
                    tbl.parentNode.insertBefore(wrap, tbl);
                    wrap.appendChild(tbl);
                  }
                  const headers = Array.from(tbl.querySelectorAll('thead th')).map(function(th) {
                    return (th.textContent || '').trim();
                  });
                  if (headers.length > 0) {
                    tbl.querySelectorAll('tbody tr').forEach(function(tr) {
                      Array.from(tr.children).forEach(function(td, idx) {
                        if (td.tagName === 'TD' && headers[idx] && !td.getAttribute('data-label')) {
                          td.setAttribute('data-label', headers[idx]);
                        }
                      });
                    });
                  }
                });
              }

              if (document.readyState === 'loading') {
                document.addEventListener('DOMContentLoaded', function() {
                  initThemedSelects();
                  initResponsiveDatatables();
                  if (typeof window.bindClusterConfigForm === 'function') window.bindClusterConfigForm();
                });
              } else {
                initThemedSelects();
                initResponsiveDatatables();
                if (typeof window.bindClusterConfigForm === 'function') window.bindClusterConfigForm();
              }

              const globalConnSwitcher = document.getElementById('global-connection-switcher');
              if (globalConnSwitcher && globalConnSwitcher.dataset.switchBound !== '1') {
                globalConnSwitcher.dataset.switchBound = '1';
                globalConnSwitcher.addEventListener('change', async function() {
                  const selOpt = globalConnSwitcher.options[globalConnSwitcher.selectedIndex];
                  const connId = globalConnSwitcher.value;
                  const connLabel = selOpt ? selOpt.text : connId;
                  const mySeq = ++switchSequence;
                  if (switchAbortController) {
                    try { switchAbortController.abort(); } catch (e) {}
                  }
                  if (pollAbortController) {
                    try { pollAbortController.abort(); } catch (e) {}
                  }
                  switchAbortController = typeof AbortController === 'function' ? new AbortController() : null;

                  if (typeof window.showJettraProgressBar === 'function') {
                    window.showJettraProgressBar(
                      '⏳ Cambiando conexión de clúster...',
                      'Conectando a "' + connLabel + '" y sincronizando cluster-state.config. Por favor espere...'
                    );
                  }
                  try {
                    const res = await fetch('/api/connections/switch', {
                      method: 'POST',
                      headers: { 'Content-Type': 'application/json', 'Accept': 'application/json' },
                      credentials: 'same-origin',
                      signal: switchAbortController ? switchAbortController.signal : undefined,
                      body: JSON.stringify({ connectionId: connId })
                    });
                    if (mySeq !== switchSequence) return;
                    const data = await res.json().catch(function() { return null; });
                    if (mySeq !== switchSequence) return;
                    if (res.ok && data && data.success) {
                      if (data.clusterStatus) {
                        applyTopbarClusterData(data.clusterStatus);
                      } else {
                        await pollClusterHealth();
                      }
                      const currPath = window.location ? (window.location.pathname || '') : '';
                      if (currPath.startsWith('/databases') || currPath.startsWith('/explorer') || currPath.startsWith('/users') || currPath.startsWith('/connections')) {
                        window.location.href = currPath;
                      }
                      return;
                    }
                  } catch (err) {
                    if (err && err.name === 'AbortError') return;
                  } finally {
                    if (mySeq === switchSequence && typeof window.hideJettraProgressBar === 'function') {
                      window.hideJettraProgressBar();
                    }
                  }
                  if (mySeq === switchSequence) {
                    const form = document.getElementById('connection-switch-form');
                    if (form) {
                      const redir = form.querySelector('input[name="redirectTo"]');
                      if (redir && window.location && window.location.pathname && window.location.pathname !== '/login') {
                        redir.value = window.location.pathname;
                      }
                      form.submit();
                    }
                  }
                });
              }

              document.querySelectorAll('form.js-connection-connect-form, form.js-progress-form').forEach(function(connForm) {
                if (connForm.dataset.progressBound === '1') return;
                connForm.dataset.progressBound = '1';
                connForm.addEventListener('submit', function() {
                  const customTitle = connForm.getAttribute('data-progress-title');
                  const customDetail = connForm.getAttribute('data-progress-detail');
                  const connName = connForm.getAttribute('data-connection-name') || 'clúster seleccionado';
                  if (typeof window.showJettraProgressBar === 'function') {
                    window.showJettraProgressBar(
                      customTitle || ('⏳ Conectando a "' + connName + '"...'),
                      customDetail || 'Estableciendo conexión con el nodo PRIMARY y descargando cluster-state.config. Por favor espere...'
                    );
                  }
                });
              });

              document.querySelectorAll('a.js-nav-progress').forEach(function(navLink) {
                if (navLink.dataset.progressBound === '1') return;
                navLink.dataset.progressBound = '1';
                navLink.addEventListener('click', function() {
                  if (typeof window.showJettraProgressBar === 'function') {
                    window.showJettraProgressBar(
                      navLink.getAttribute('data-progress-title') || '⏳ Cargando...',
                      navLink.getAttribute('data-progress-detail') || 'Procesando operación. Por favor espere...'
                    );
                  }
                });
              });

              if (typeof EventSource !== 'undefined') {
                try {
                  const sse = new EventSource('/api/cluster/events');
                  sse.addEventListener('cluster_status', function(evt) {
                    try {
                      applyTopbarClusterData(JSON.parse(evt.data));
                    } catch (ignored) {}
                  });
                } catch (ignored) {}
              }
              pollClusterHealth();
              setInterval(pollClusterHealth, 1500);
            });
        """;
    }
}

