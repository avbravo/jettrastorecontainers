package io.jettra.store.explorer.pages.connections;

import io.jettra.flux.core.FluxView;
import io.jettra.flux.core.Modifier;
import io.jettra.flux.core.Widget;
import io.jettra.flux.widgets.Badge;
import io.jettra.flux.widgets.Button;
import io.jettra.flux.widgets.Div;
import io.jettra.flux.widgets.Form;
import io.jettra.flux.widgets.Header;
import io.jettra.flux.widgets.Link;
import io.jettra.flux.widgets.Paragraph;
import io.jettra.flux.widgets.RawScript;
import io.jettra.flux.widgets.Span;
import io.jettra.flux.widgets.Text;
import io.jettra.store.explorer.model.ConnectionProfile;
import io.jettra.store.explorer.pages.template.FluxUi;
import io.jettra.store.explorer.plugin.JettraStorePlugin;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/**
 * Gestor de Perfiles de Conexión a Clústeres JettraStore en JettraFlux.
 */
public class ConnectionManagerFluxView extends FluxView {

    private final String message;
    private final ConnectionProfile editingProfile;
    private final ConnectionProfile confirmDeleteProfile;

    public ConnectionManagerFluxView(String message) {
        this(message, null, null);
    }

    public ConnectionManagerFluxView(String message, ConnectionProfile editingProfile) {
        this(message, editingProfile, null);
    }

    public ConnectionManagerFluxView(String message, ConnectionProfile editingProfile, ConnectionProfile confirmDeleteProfile) {
        this.message = message;
        this.editingProfile = editingProfile;
        this.confirmDeleteProfile = confirmDeleteProfile;
    }

    @Override
    public Widget build() {
        JettraStorePlugin plugin = JettraStorePlugin.getInstance();
        ConnectionProfile active = plugin.getActiveConnection();
        List<ConnectionProfile> profiles = plugin.getConnectionProfiles();

        List<Widget> rootChildren = new ArrayList<>();

        // 1. Mensaje Flash y contenedor reactivo para notificaciones (RF-85)
        if (message != null && !message.isBlank()) {
            String lower = message.toLowerCase();
            boolean isErr = lower.contains("error") || lower.contains("inválid")
                    || lower.contains("no se puede") || lower.contains("no encontrado");
            String border = isErr ? "#ef4444" : "#00d4ff";
            String bg = isErr ? "rgba(239, 68, 68, 0.15)" : "rgba(0, 212, 255, 0.15)";
            String fg = isErr ? "#f87171" : "#00d4ff";
            Div flash = Div.of(Text.of((isErr ? "⚠️ " : "ℹ️ ") + message));
            flash.modifier(new Modifier()
                    .attribute("id", "connections-ssr-flash")
                    .style("background: " + bg + "; border: 1px solid " + border + "; color: " + fg + "; padding: 0.75rem 1rem; border-radius: 8px; margin-bottom: 1.25rem; font-weight: 600; font-size: 0.9rem;"));
            rootChildren.add(flash);
        }

        Div reactiveFlash = Div.of(Text.of(""));
        reactiveFlash.modifier(new Modifier()
                .attribute("id", "connections-reactive-flash")
                .attribute("role", "status")
                .attribute("aria-live", "polite")
                .style("display: none; padding: 0.75rem 1rem; border-radius: 8px; margin-bottom: 1.25rem; font-weight: 600; font-size: 0.9rem;"));
        rootChildren.add(reactiveFlash);

        // 1.5 Panel Principal RF-32: Conexión Activa del Clúster (conecction.config / cluster.ip.nodes) + Estado en Vivo desde PRIMARY
        rootChildren.add(buildPrimaryConnectionCard(plugin));

        // 2. Formulario para Crear / Editar Perfil de Conexión
        Widget profileFormCard = buildProfileFormCard(this.editingProfile);
        rootChildren.add(profileFormCard);

        // 3. Grid de Perfiles de Conexión
        Header gridHeader = Header.of(3, "🔌 Perfiles de Conexión Configurados");
        gridHeader.modifier(new Modifier().style("font-size: 1.15rem; color: var(--text-main); margin: 0 0 1rem 0;"));
        rootChildren.add(gridHeader);

        List<Widget> cardList = new ArrayList<>();
        boolean canDelete = profiles.size() > 1;

        for (ConnectionProfile cp : profiles) {
            boolean isActive = active != null && active.getId().equalsIgnoreCase(cp.getId());
            boolean isEditing = editingProfile != null && editingProfile.getId() != null
                    && editingProfile.getId().equalsIgnoreCase(cp.getId());
            String borderColor = isEditing ? "#f59e0b" : (isActive ? "#00d4ff" : "var(--border-subtle)");

            Header title = Header.of(4, "🔌 " + cp.getName());
            title.modifier(new Modifier().style("margin: 0; font-size: 1.05rem; color: #ffd700;"));

            List<Widget> badgeList = new ArrayList<>();
            if (cp.isDefault()) {
                Badge bDef = Badge.of("★ PREDETERMINADO");
                bDef.modifier(new Modifier().style("background: rgba(245, 158, 11, 0.2); border: 1px solid #f59e0b; color: #fbbf24; font-size: 0.7rem; padding: 0.1rem 0.4rem; border-radius: 9999px; font-weight: 700;"));
                badgeList.add(bDef);
            }
            if (isActive) {
                Badge bAct = Badge.of("● CONECTADO");
                bAct.modifier(new Modifier().style("background: rgba(16, 185, 129, 0.2); border: 1px solid #10b981; color: #10b981; font-size: 0.7rem; padding: 0.1rem 0.4rem; border-radius: 9999px; font-weight: 700;"));
                badgeList.add(bAct);
            }

            Div badges = Div.of(badgeList.toArray(new Widget[0]));
            badges.modifier(new Modifier().style("display: flex; gap: 0.35rem; align-items: center;"));

            Div headerRow = Div.of(title, badges);
            headerRow.modifier(new Modifier().style("display: flex; justify-content: space-between; align-items: center; margin-bottom: 0.75rem;"));

            Widget idRow = Div.of(Text.of("ID: "), FluxUi.coloredSpan(cp.getId(), "color: var(--text-main); font-family: monospace;"))
                    .modifier(new Modifier().style("font-size: 0.82rem; color: var(--text-muted); margin-bottom: 0.35rem;"));
            Widget urlRow = Div.of(Text.of("URL TCP / Cluster: "), FluxUi.coloredSpan(cp.getUrl(), "color: #00d4ff; font-family: monospace;"))
                    .modifier(new Modifier().style("font-size: 0.82rem; color: var(--text-muted); margin-bottom: 0.35rem;"));
            Widget userRow = Div.of(Text.of("Usuario: "), FluxUi.coloredSpan(cp.getUsername(), "color: var(--text-main); font-family: monospace;"))
                    .modifier(new Modifier().style("font-size: 0.82rem; color: var(--text-muted); margin-bottom: 0.35rem;"));
            String stateRelPath = "conecction/" + JettraStorePlugin.sanitizeConnectionDirName(cp.getId()) + "/cluster-state.config";
            Widget stateDirRow = Div.of(Text.of("Estado local: "), FluxUi.coloredSpan(stateRelPath, "color: #a78bfa; font-family: monospace;"))
                    .modifier(new Modifier().style("font-size: 0.78rem; color: var(--text-muted); margin-bottom: 1rem;"));

            List<Widget> btnForms = new ArrayList<>();
            Form connectForm = Form.of(
                    FluxUi.hidden("action", "connect"),
                    FluxUi.hidden("id", cp.getId()),
                    FluxUi.submitButton("⚡ Conectar", "app-btn-primary", "padding: 0.35rem 0.75rem; font-size: 0.8rem;")
            ).action("/connections").method("POST");
            connectForm.modifier(new Modifier()
                    .cssClass("js-connection-connect-form")
                    .attribute("data-connection-name", cp.getName())
                    .attribute("onsubmit",
                            "if(window.showJettraProgressBar){window.showJettraProgressBar('⏳ Conectando a "
                                    + escapeJs(cp.getName())
                                    + "...','Estableciendo conexión con el nodo PRIMARY y sincronizando cluster-state.config. Por favor espere...');}return true;")
                    .style("display:inline;"));
            btnForms.add(connectForm);

            String editHref = "/connections?edit=" + URLEncoder.encode(cp.getId(), StandardCharsets.UTF_8);
            Link editLink = FluxUi.linkButton(editHref, "✏️ Editar", "app-btn-secondary",
                    "padding: 0.35rem 0.75rem; font-size: 0.8rem; text-decoration: none; display: inline-flex; align-items: center;");
            btnForms.add(editLink);

            if (!cp.isDefault()) {
                Form defForm = Form.of(
                        FluxUi.hidden("action", "set_default"),
                        FluxUi.hidden("id", cp.getId()),
                        FluxUi.submitButton("★ Fijar Default", "app-btn-secondary", "padding:0.35rem 0.75rem; font-size:0.8rem;")
                ).action("/connections").method("POST");
                defForm.modifier(new Modifier().style("display:inline;"));
                btnForms.add(defForm);
            }

            if (canDelete) {
                Button delBtn = Button.of("🗑️ Eliminar");
                delBtn.modifier(new Modifier()
                        .cssClass("app-btn-danger js-delete-connection-btn")
                        .attribute("type", "button")
                        .attribute("data-conn-id", cp.getId())
                        .attribute("data-conn-name", cp.getName() != null ? cp.getName() : cp.getId())
                        .attribute("data-conn-url", cp.getUrl() != null ? cp.getUrl() : "")
                        .attribute("data-conn-active", String.valueOf(isActive))
                        .attribute("aria-haspopup", "dialog")
                        .attribute("aria-controls", "deleteConnectionModal")
                        .style("padding:0.35rem 0.75rem; font-size:0.8rem; cursor:pointer;"));

                Form delForm = Form.of(
                        FluxUi.hidden("action", "delete"),
                        FluxUi.hidden("id", cp.getId()),
                        delBtn
                ).action("/connections").method("POST");
                delForm.modifier(new Modifier()
                        .cssClass("js-connection-delete-form")
                        .attribute("data-conn-id", cp.getId())
                        .attribute("data-conn-name", cp.getName() != null ? cp.getName() : cp.getId())
                        .attribute("data-conn-url", cp.getUrl() != null ? cp.getUrl() : "")
                        .attribute("data-conn-active", String.valueOf(isActive))
                        .style("display:inline;"));
                btnForms.add(delForm);
            }

            Widget actionsRow = Div.of(btnForms.toArray(new Widget[0]))
                    .modifier(new Modifier().style("display: flex; gap: 0.5rem; flex-wrap: wrap; align-items: center;"));

            Div card = Div.of(headerRow, idRow, urlRow, userRow, stateDirRow, actionsRow);
            card.modifier(new Modifier()
                    .cssClass("ui-card js-connection-card")
                    .attribute("data-connection-id", cp.getId())
                    .style("border: 2px solid " + borderColor + ";"));
            cardList.add(card);
        }

        Div grid = Div.of(cardList.toArray(new Widget[0]));
        grid.modifier(new Modifier()
                .attribute("id", "connections-profiles-grid")
                .style("display: grid; grid-template-columns: repeat(auto-fit, minmax(320px, 1fr)); gap: 1.25rem;"));
        rootChildren.add(grid);
        rootChildren.add(buildDeleteConfirmationModal(active));

        String liveScript = """
                (function() {
                  async function syncConnClusterState() {
                    try {
                      const res = await fetch('/api/cluster/status', { cache: 'no-store', credentials: 'same-origin' });
                      if (!res.ok) return;
                      const data = await res.json();
                      const epEl = document.getElementById('rf32-live-primary');
                      const verEl = document.getElementById('rf32-live-version');
                      const cntEl = document.getElementById('rf32-live-counts');
                      const nodesEl = document.getElementById('rf32-live-nodes');
                      if (epEl) epEl.textContent = (data.primaryNodeId || 'Sin PRIMARY') + (data.resolvedPrimaryEndpoint ? ' @ ' + data.resolvedPrimaryEndpoint : '');
                      if (verEl) verEl.textContent = 'v' + (data.clusterStatusVersion || 0);
                      if (cntEl) cntEl.textContent = (data.activeCount || 0) + ' / ' + (data.totalCount || 0) + ' ONLINE';
                      if (nodesEl && Array.isArray(data.nodes)) {
                        nodesEl.textContent = data.nodes.map(n => n.id + ' [' + n.role + ' | ' + n.host + ':' + n.port + ' | ' + n.state + ']').join('  •  ');
                      }
                    } catch (e) {}
                  }
                  if (window.EventSource) {
                    try {
                      const sse = new EventSource('/api/cluster/events');
                      sse.addEventListener('cluster_status', syncConnClusterState);
                    } catch (e) {}
                  }
                  setInterval(syncConnClusterState, 1500);

                  // RF-85: Diálogo modal JettraFlux / Flowbite CSS / Vanilla JS para confirmar eliminación
                  const modal = document.getElementById('deleteConnectionModal');
                  const modalCard = document.getElementById('deleteConnectionModalCard');
                  const nameEl = document.getElementById('deleteConnModalName');
                  const idEl = document.getElementById('deleteConnModalId');
                  const urlEl = document.getElementById('deleteConnModalUrl');
                  const activeWarnEl = document.getElementById('deleteConnActiveWarning');
                  const modalErrEl = document.getElementById('deleteConnModalError');
                  const confirmBtn = document.getElementById('confirmDeleteConnectionBtn');
                  const cancelBtn = document.getElementById('cancelDeleteConnectionBtn');
                  const closeBtn = document.getElementById('closeDeleteConnectionModalBtn');
                  const reactiveFlashEl = document.getElementById('connections-reactive-flash');
                  let pendingConnId = modal ? (modal.getAttribute('data-target-id') || '') : '';
                  let deleteInFlight = false;

                  function showConnectionsNotification(msg, isError) {
                    const ssrFlash = document.getElementById('connections-ssr-flash');
                    if (ssrFlash) ssrFlash.style.display = 'none';
                    if (!reactiveFlashEl) return;
                    if (!msg) {
                      reactiveFlashEl.style.display = 'none';
                      reactiveFlashEl.textContent = '';
                      return;
                    }
                    reactiveFlashEl.style.display = 'block';
                    reactiveFlashEl.style.background = isError ? 'rgba(239, 68, 68, 0.15)' : 'rgba(16, 185, 129, 0.16)';
                    reactiveFlashEl.style.border = isError ? '1px solid #ef4444' : '1px solid #10b981';
                    reactiveFlashEl.style.color = isError ? '#fca5a5' : '#6ee7b7';
                    reactiveFlashEl.textContent = (isError ? '⚠️ ' : '✅ ') + msg;
                  }

                  function showModalError(msg) {
                    if (!modalErrEl) return;
                    if (!msg) {
                      modalErrEl.style.display = 'none';
                      modalErrEl.textContent = '';
                      return;
                    }
                    modalErrEl.style.display = 'block';
                    modalErrEl.textContent = '⚠️ ' + msg;
                  }

                  function setConfirmBusy(busy) {
                    deleteInFlight = Boolean(busy);
                    if (!confirmBtn) return;
                    if (busy) {
                      confirmBtn.setAttribute('disabled', 'disabled');
                      confirmBtn.setAttribute('aria-busy', 'true');
                      confirmBtn.textContent = '⏳ Eliminando...';
                    } else {
                      confirmBtn.removeAttribute('disabled');
                      confirmBtn.removeAttribute('aria-busy');
                      confirmBtn.textContent = '🗑️ Confirmar y Eliminar';
                    }
                  }

                  window.openDeleteConnectionModal = function(details) {
                    if (!modal || !details || !details.id) return;
                    pendingConnId = details.id;
                    modal.setAttribute('data-target-id', details.id);
                    if (nameEl) nameEl.textContent = details.name || details.id;
                    if (idEl) idEl.textContent = details.id;
                    if (urlEl) urlEl.textContent = details.url || 'N/D';
                    if (activeWarnEl) {
                      const isAct = details.active === true || String(details.active) === 'true';
                      activeWarnEl.style.display = isAct ? 'block' : 'none';
                    }
                    showModalError('');
                    setConfirmBusy(false);
                    modal.style.display = 'flex';
                    modal.setAttribute('aria-hidden', 'false');
                    modal.classList.remove('hidden');
                    if (cancelBtn) cancelBtn.focus();
                  };

                  window.closeDeleteConnectionModal = function() {
                    if (!modal) return;
                    modal.style.display = 'none';
                    modal.setAttribute('aria-hidden', 'true');
                    modal.classList.add('hidden');
                    modal.setAttribute('data-target-id', '');
                    pendingConnId = '';
                    showModalError('');
                    setConfirmBusy(false);
                  };

                  async function refreshConnectionsGridReactively(deletedId) {
                    try {
                      const pageRes = await fetch('/connections', { cache: 'no-store', credentials: 'same-origin' });
                      if (pageRes.ok) {
                        const html = await pageRes.text();
                        const doc = new DOMParser().parseFromString(html, 'text/html');
                        const nextGrid = doc.getElementById('connections-profiles-grid');
                        const currGrid = document.getElementById('connections-profiles-grid');
                        if (nextGrid && currGrid) {
                          currGrid.replaceWith(nextGrid);
                          bindDeleteButtons();
                        }
                        const nextSwitcher = doc.getElementById('global-connection-switcher');
                        const currSwitcher = document.getElementById('global-connection-switcher');
                        if (nextSwitcher && currSwitcher) {
                          currSwitcher.innerHTML = nextSwitcher.innerHTML;
                          currSwitcher.value = nextSwitcher.value;
                        }
                        return;
                      }
                    } catch (e) {}
                    if (deletedId) {
                      const card = document.querySelector('.js-connection-card[data-connection-id="' + deletedId + '"]');
                      if (card) card.remove();
                    }
                  }

                  async function executeConfirmedDeletion() {
                    if (!pendingConnId || deleteInFlight) return;
                    const targetId = pendingConnId;
                    setConfirmBusy(true);
                    showModalError('');
                    if (window.showJettraProgressBar) {
                      window.showJettraProgressBar('⏳ Eliminando conexión...', 'Eliminando perfil de conexión y actualizando el estado del clúster...');
                    }
                    try {
                      const res = await fetch('/api/connections/delete', {
                        method: 'POST',
                        headers: { 'Content-Type': 'application/json', 'Accept': 'application/json' },
                        credentials: 'same-origin',
                        body: JSON.stringify({ id: targetId })
                      });
                      const data = await res.json().catch(function() { return {}; });
                      if (!res.ok || !data.success) {
                        const errMsg = data.error || 'Error al eliminar la conexión seleccionada.';
                        showModalError(errMsg);
                        setConfirmBusy(false);
                        return;
                      }
                      window.closeDeleteConnectionModal();
                      await refreshConnectionsGridReactively(targetId);
                      await syncConnClusterState();
                      if (typeof window.refreshTopbarClusterStatus === 'function') {
                        await window.refreshTopbarClusterStatus();
                      }
                      showConnectionsNotification(data.message || ('Conexión \"' + targetId + '\" eliminada.'), false);
                    } catch (err) {
                      showModalError('Error de red al eliminar la conexión. Verifique conectividad e intente nuevamente.');
                      setConfirmBusy(false);
                    } finally {
                      if (typeof window.hideJettraProgressBar === 'function') {
                        window.hideJettraProgressBar();
                      }
                    }
                  }

                  function bindDeleteButtons() {
                    document.querySelectorAll('.js-delete-connection-btn').forEach(function(btn) {
                      if (btn.dataset.rf85Bound === '1') return;
                      btn.dataset.rf85Bound = '1';
                      btn.addEventListener('click', function(ev) {
                        ev.preventDefault();
                        ev.stopPropagation();
                        window.openDeleteConnectionModal({
                          id: btn.getAttribute('data-conn-id') || '',
                          name: btn.getAttribute('data-conn-name') || '',
                          url: btn.getAttribute('data-conn-url') || '',
                          active: btn.getAttribute('data-conn-active') === 'true'
                        });
                      });
                    });
                    document.querySelectorAll('.js-connection-delete-form').forEach(function(frm) {
                      if (frm.dataset.rf85Bound === '1') return;
                      frm.dataset.rf85Bound = '1';
                      frm.addEventListener('submit', function(ev) {
                        ev.preventDefault();
                        window.openDeleteConnectionModal({
                          id: frm.getAttribute('data-conn-id') || '',
                          name: frm.getAttribute('data-conn-name') || '',
                          url: frm.getAttribute('data-conn-url') || '',
                          active: frm.getAttribute('data-conn-active') === 'true'
                        });
                      });
                    });
                  }

                  if (cancelBtn) cancelBtn.addEventListener('click', window.closeDeleteConnectionModal);
                  if (closeBtn) closeBtn.addEventListener('click', window.closeDeleteConnectionModal);
                  if (confirmBtn) confirmBtn.addEventListener('click', executeConfirmedDeletion);
                  if (modal) {
                    modal.addEventListener('click', function(ev) {
                      if (ev.target === modal) {
                        window.closeDeleteConnectionModal();
                      }
                    });
                  }
                  document.addEventListener('keydown', function(ev) {
                    if (ev.key === 'Escape' && modal && modal.style.display === 'flex') {
                      window.closeDeleteConnectionModal();
                    }
                  });
                  bindDeleteButtons();
                })();
                """;
        rootChildren.add(RawScript.of(liveScript));

        return Div.of(rootChildren.toArray(new Widget[0]));
    }

    private Widget buildDeleteConfirmationModal(ConnectionProfile active) {
        ConnectionProfile target = this.confirmDeleteProfile;
        boolean initiallyOpen = target != null;
        String initId = initiallyOpen && target.getId() != null ? target.getId() : "";
        String initName = initiallyOpen && target.getName() != null ? target.getName() : initId;
        String initUrl = initiallyOpen && target.getUrl() != null ? target.getUrl() : "";
        boolean initActive = initiallyOpen && active != null && active.getId().equalsIgnoreCase(initId);

        Header modalTitle = Header.of(3, "⚠️ Confirmar Eliminación de Conexión");
        modalTitle.id("deleteConnModalTitle");
        modalTitle.modifier(new Modifier()
                .attribute("id", "deleteConnModalTitle")
                .style("margin: 0; font-size: 1.1rem; color: #f87171; font-weight: 800;"));

        Button closeXBtn = Button.of("✖");
        closeXBtn.id("closeDeleteConnectionModalBtn");
        closeXBtn.modifier(new Modifier()
                .attribute("id", "closeDeleteConnectionModalBtn")
                .attribute("type", "button")
                .attribute("aria-label", "Cerrar diálogo")
                .cssClass("app-btn-secondary")
                .style("padding: 0.25rem 0.55rem; font-size: 0.82rem; cursor: pointer;"));

        Div modalHeader = Div.of(modalTitle, closeXBtn);
        modalHeader.modifier(new Modifier().style("display: flex; justify-content: space-between; align-items: center; padding-bottom: 0.75rem; border-bottom: 1px solid var(--border-subtle); margin-bottom: 0.9rem;"));

        Paragraph warnText = Paragraph.of(Text.of("¿Está seguro de eliminar el perfil de conexión seleccionado? Esta acción no se puede deshacer y eliminará su archivo local cluster-state.config."));
        warnText.modifier(new Modifier().style("margin: 0 0 0.85rem 0; font-size: 0.9rem; color: var(--text-main); line-height: 1.45;"));

        Div detailsBox = Div.of(
                Div.of(Text.of("Nombre / Alias: "),
                        Span.of(initName).modifier(new Modifier().attribute("id", "deleteConnModalName").style("color: #ffd700; font-weight: 700;"))),
                Div.of(Text.of("Identificador: "),
                        Span.of(initId).modifier(new Modifier().attribute("id", "deleteConnModalId").style("color: var(--text-main); font-family: monospace;"))),
                Div.of(Text.of("Destino Host/Puerto: "),
                        Span.of(initUrl).modifier(new Modifier().attribute("id", "deleteConnModalUrl").style("color: #00d4ff; font-family: monospace;")))
        );
        detailsBox.modifier(new Modifier().style("display: flex; flex-direction: column; gap: 0.35rem; padding: 0.75rem 0.9rem; border-radius: 8px; background: rgba(15, 23, 42, 0.55); border: 1px solid var(--border-subtle); font-size: 0.84rem; color: var(--text-muted); margin-bottom: 0.85rem;"));

        Div activeWarn = Div.of(Text.of("⚠️ Atención: esta es la conexión activa actual. Al eliminarla se cerrará la sesión activa del clúster y se deshabilitarán las acciones dependientes hasta conectar otro perfil."));
        activeWarn.id("deleteConnActiveWarning");
        activeWarn.modifier(new Modifier()
                .attribute("id", "deleteConnActiveWarning")
                .style("display: " + (initActive ? "block" : "none") + "; padding: 0.65rem 0.85rem; border-radius: 8px; background: rgba(245, 158, 11, 0.16); border: 1px solid #f59e0b; color: #fbbf24; font-size: 0.82rem; font-weight: 600; margin-bottom: 0.85rem;"));

        Div errorBox = Div.of(Text.of(""));
        errorBox.id("deleteConnModalError");
        errorBox.modifier(new Modifier()
                .attribute("id", "deleteConnModalError")
                .attribute("role", "alert")
                .style("display: none; padding: 0.65rem 0.85rem; border-radius: 8px; background: rgba(239, 68, 68, 0.16); border: 1px solid #ef4444; color: #fca5a5; font-size: 0.84rem; font-weight: 600; margin-bottom: 0.85rem;"));

        Button cancelBtn = Button.of("Cancelar");
        cancelBtn.id("cancelDeleteConnectionBtn");
        cancelBtn.modifier(new Modifier()
                .attribute("id", "cancelDeleteConnectionBtn")
                .attribute("type", "button")
                .cssClass("app-btn-secondary")
                .style("padding: 0.45rem 0.95rem; font-size: 0.86rem; cursor: pointer;"));

        Button confirmBtn = Button.of("🗑️ Confirmar y Eliminar");
        confirmBtn.id("confirmDeleteConnectionBtn");
        confirmBtn.modifier(new Modifier()
                .attribute("id", "confirmDeleteConnectionBtn")
                .attribute("type", "button")
                .cssClass("app-btn-danger")
                .style("padding: 0.45rem 0.95rem; font-size: 0.86rem; font-weight: 700; cursor: pointer;"));

        Div modalFooter = Div.of(cancelBtn, confirmBtn);
        modalFooter.modifier(new Modifier().style("display: flex; justify-content: flex-end; gap: 0.6rem; padding-top: 0.75rem; border-top: 1px solid var(--border-subtle);"));

        Div modalCard = Div.of(modalHeader, warnText, detailsBox, activeWarn, errorBox, modalFooter);
        modalCard.id("deleteConnectionModalCard");
        modalCard.modifier(new Modifier()
                .attribute("id", "deleteConnectionModalCard")
                .cssClass("ui-card ui-dialog-content")
                .style("width: 100%; max-width: 500px; background: var(--bg-panel, #0f172a); border: 1px solid rgba(239, 68, 68, 0.55); box-shadow: 0 24px 55px rgba(0, 0, 0, 0.55); padding: 1.25rem; border-radius: 12px;"));

        Div backdrop = Div.of(modalCard);
        backdrop.id("deleteConnectionModal");
        backdrop.modifier(new Modifier()
                .attribute("id", "deleteConnectionModal")
                .attribute("role", "dialog")
                .attribute("aria-modal", "true")
                .attribute("aria-labelledby", "deleteConnModalTitle")
                .attribute("aria-hidden", initiallyOpen ? "false" : "true")
                .attribute("tabindex", "-1")
                .attribute("data-target-id", initId)
                .cssClass(initiallyOpen ? "ui-dialog fixed inset-0 z-50" : "ui-dialog fixed inset-0 z-50 hidden")
                .style("display: " + (initiallyOpen ? "flex" : "none") + "; position: fixed; inset: 0; z-index: 1250; background: rgba(2, 6, 23, 0.75); backdrop-filter: blur(3px); align-items: center; justify-content: center; padding: 1rem;"));
        return backdrop;
    }

    private Widget buildPrimaryConnectionCard(JettraStorePlugin plugin) {
        var connState = plugin.getClusterConnectionState();
        var snap = plugin.getLatestPrimaryClusterStatus();
        var primary = plugin.getPrimaryNode();
        String currentSeeds = connState != null ? connState.clusterIpNodes() : "127.0.0.1:50001";
        String currentUser = connState != null ? connState.username() : "admin";
        String sourceLabel = (connState != null && connState.loadedFromConnectionFile())
                ? "conecction.config (" + connState.connectionFile() + ")"
                : "microprofile-config.properties (cluster.ip.nodes)";
        String primaryText = snap != null
                ? snap.primaryNodeId() + " @ " + snap.primaryHost() + ":" + snap.primaryGrpcPort()
                : (primary != null ? primary.getId() + " @ " + primary.getHost() + ":" + primary.getPort() : "Sin PRIMARY detectado");
        long version = snap != null ? snap.stateVersion() : 0L;
        var allNodes = plugin.getServerNodes();
        long onlineCount = allNodes.stream().filter(io.jettra.store.explorer.model.ServerNodeInfo::isActive).count();

        StringBuilder nodesSummary = new StringBuilder();
        for (int i = 0; i < allNodes.size(); i++) {
            var n = allNodes.get(i);
            if (i > 0) nodesSummary.append("  •  ");
            nodesSummary.append(n.getId()).append(" [").append(n.getRole())
                    .append(" | ").append(n.getHost()).append(":").append(n.getPort())
                    .append(" | ").append(n.isActive() ? "ONLINE" : "OFFLINE").append("]");
        }

        Header header = Header.of(3, "🌐 Conexión Principal al Clúster (cluster.ip.nodes / conecction.config)");
        header.modifier(new Modifier().style("font-size: 1.15rem; color: #00d4ff; margin: 0 0 0.65rem 0;"));

        Div metaRow = Div.of(
                Div.of(Text.of("Origen cargado: "), FluxUi.coloredSpan(sourceLabel, "color: #fbbf24; font-family: monospace;")),
                Div.of(Text.of("PRIMARY activo (cluster-state.config): "),
                        FluxUi.coloredSpan(primaryText, "color: #10b981; font-family: monospace; font-weight: 700;").modifier(new Modifier().attribute("id", "rf32-live-primary"))),
                Div.of(Text.of("Versión estado: "),
                        FluxUi.coloredSpan("v" + version, "color: #a78bfa; font-family: monospace;").modifier(new Modifier().attribute("id", "rf32-live-version")),
                        Text.of("  |  Nodos: "),
                        FluxUi.coloredSpan(onlineCount + " / " + allNodes.size() + " ONLINE", "color: var(--text-main); font-weight: 600;").modifier(new Modifier().attribute("id", "rf32-live-counts")))
        );
        metaRow.modifier(new Modifier().style("display: flex; flex-direction: column; gap: 0.3rem; font-size: 0.85rem; margin-bottom: 0.9rem;"));

        Div liveNodesBox = Div.of(
                FluxUi.coloredSpan(nodesSummary.toString(), "font-family: monospace; font-size: 0.82rem; color: var(--text-main);")
                        .modifier(new Modifier().attribute("id", "rf32-live-nodes"))
        );
        liveNodesBox.modifier(new Modifier().style("padding: 0.6rem 0.8rem; background: rgba(15, 23, 42, 0.55); border: 1px solid var(--border-subtle); border-radius: 6px; margin-bottom: 1rem;"));

        Form connForm = Form.of(
                FluxUi.fieldColumn("Nodos semilla (host:port separados por coma)",
                        FluxUi.textInput("cluster_ip_nodes", currentSeeds, "127.0.0.1:50001", true),
                        "flex: 2.2; min-width: 260px;"),
                FluxUi.fieldColumn("Usuario Clúster",
                        FluxUi.textInput("username", currentUser, "admin", false),
                        "flex: 1; min-width: 140px;"),
                Div.of(
                        FluxUi.submitButton("⚡ Probar / Aplicar en Vivo", "app-btn-secondary", "height: 38px; margin-right: 0.5rem;")
                                .modifier(new Modifier().attribute("name", "action").attribute("value", "test_cluster_connection")),
                        FluxUi.submitButton("💾 Guardar en conecction.config y Aplicar", "app-btn-primary", "height: 38px;")
                                .modifier(new Modifier().attribute("name", "action").attribute("value", "save_cluster_connection"))
                ).modifier(new Modifier().style("display: flex; flex-wrap: wrap; gap: 0.5rem;"))
        ).action("/connections").method("POST");
        connForm.modifier(new Modifier()
                .cssClass("js-connection-connect-form")
                .attribute("data-connection-name", "Conexión Principal del Clúster")
                .attribute("onsubmit",
                        "if(window.showJettraProgressBar){window.showJettraProgressBar('⏳ Conectando al clúster...','Verificando nodos semilla y sincronizando cluster-state.config. Por favor espere...');}return true;")
                .style("display: flex; flex-wrap: wrap; gap: 0.85rem; align-items: flex-end;"));

        Div card = Div.of(header, metaRow, liveNodesBox, connForm);
        card.modifier(new Modifier().cssClass("ui-card").style("margin-bottom: 1.5rem; border: 1px solid rgba(0, 212, 255, 0.45); background: var(--bg-subtle);"));
        return card;
    }

    private Widget buildProfileFormCard(ConnectionProfile editing) {
        boolean isEdit = editing != null;
        Header header = Header.of(3, isEdit
                ? "✏️ Editar Perfil de Conexión (" + editing.getName() + ")"
                : "➕ Registrar Perfil de Conexión a Clúster");
        header.modifier(new Modifier().style("font-size: 1.15rem; color: " + (isEdit ? "#fbbf24" : "var(--text-main)") + "; margin: 0 0 0.85rem 0;"));

        List<Widget> formChildren = new ArrayList<>();
        formChildren.add(FluxUi.hidden("action", "save"));
        if (isEdit) {
            formChildren.add(FluxUi.hidden("originalId", editing.getId()));
        }
        formChildren.add(FluxUi.fieldColumn("ID del Perfil",
                FluxUi.textInput("id", isEdit ? editing.getId() : "", "conn_prod_cluster", true),
                "flex: 1.2; min-width: 140px;"));
        formChildren.add(FluxUi.fieldColumn("Nombre Descriptivo",
                FluxUi.textInput("name", isEdit ? editing.getName() : "", "Producción Clúster Central", true),
                "flex: 1.5; min-width: 180px;"));
        formChildren.add(FluxUi.fieldColumn("URL JettraStore TCP / Raft",
                FluxUi.textInput("url", isEdit ? editing.getUrl() : "", "tcp://127.0.0.1:50001", true),
                "flex: 2; min-width: 200px;"));
        formChildren.add(FluxUi.fieldColumn("Usuario",
                FluxUi.textInput("username", isEdit ? editing.getUsername() : "admin", "", true),
                "flex: 1; min-width: 120px;"));
        formChildren.add(FluxUi.fieldColumn("Contraseña",
                isEdit
                        ? FluxUi.passwordInput("password", "Dejar vacío para conservar", false)
                        : FluxUi.passwordInput("password", "", true).value("admin123"),
                "flex: 1; min-width: 120px;"));
        formChildren.add(FluxUi.fieldColumn("Predeterminado",
                FluxUi.dropdown("isDefault", List.of("NO", "SÍ"), (isEdit && editing.isDefault()) ? "SÍ" : "NO"),
                "flex: 0.7; min-width: 100px;"));

        List<Widget> actionButtons = new ArrayList<>();
        actionButtons.add(FluxUi.submitButton(
                isEdit ? "💾 Actualizar Conexión" : "➕ Guardar Perfil",
                "app-btn-primary",
                "height: 38px;"));
        if (isEdit) {
            actionButtons.add(FluxUi.linkButton("/connections", "Cancelar", "app-btn-secondary",
                    "height: 38px; display: inline-flex; align-items: center; text-decoration: none;"));
        }
        formChildren.add(Div.of(actionButtons.toArray(new Widget[0]))
                .modifier(new Modifier().style("display: flex; gap: 0.5rem; align-items: center;")));

        String progressTitle = isEdit ? "⏳ Actualizando perfil de conexión..." : "⏳ Guardando perfil de conexión...";
        String progressDetail = isEdit
                ? "Actualizando el perfil, migrando conecction/<id>/cluster-state.config y sincronizando el clúster..."
                : "Validando endpoints, creando carpeta conecction/<id>/cluster-state.config y guardando el perfil...";

        Form form = Form.of(formChildren.toArray(new Widget[0])).action("/connections").method("POST");
        form.modifier(new Modifier()
                .cssClass("js-connection-profile-save-form js-progress-form")
                .attribute("data-progress-title", progressTitle)
                .attribute("data-progress-detail", progressDetail)
                .attribute("onsubmit",
                        "if(window.showJettraProgressBar){window.showJettraProgressBar('"
                                + escapeJs(progressTitle) + "','" + escapeJs(progressDetail) + "');}return true;")
                .style("display: flex; flex-wrap: wrap; gap: 0.85rem; align-items: flex-end;"));

        String cardBorder = isEdit ? "border: 1px solid rgba(245, 158, 11, 0.6);" : "";
        Div card = Div.of(header, form);
        card.modifier(new Modifier().cssClass("ui-card").style("margin-bottom: 2rem; background: var(--bg-subtle); " + cardBorder));
        return card;
    }

    private static String escapeJs(String s) {
        if (s == null) return "";
        return s.replace("\\", "\\\\").replace("'", "\\'").replace("\"", "\\\"");
    }
}
