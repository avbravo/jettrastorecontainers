package io.jettra.store.explorer.pages.real;

import io.jettra.flux.core.FluxView;
import io.jettra.flux.core.Modifier;
import io.jettra.flux.core.Widget;
import io.jettra.flux.widgets.Div;
import io.jettra.flux.widgets.Header;
import io.jettra.flux.widgets.JettraButton;
import io.jettra.flux.widgets.Paragraph;
import io.jettra.flux.widgets.RawScript;
import io.jettra.flux.widgets.Row;
import io.jettra.flux.widgets.Text;
import io.jettra.store.explorer.model.ServerNodeInfo;
import io.jettra.store.explorer.pages.template.FluxUi;
import io.jettra.store.explorer.plugin.JettraStorePlugin;

import java.util.List;

/**
 * RF-60: Vista /real de Observabilidad 3D en Tiempo Real del Clúster JettraStore.
 * Encapsula un WebComponent personalizado {@code <jettra-cluster-graph-3d>} dentro de JettraFlux
 * con rotación, zoom, selección de nodos, animación direccional de paquetes de replicación,
 * inventario por nodo (bases de datos, buckets y registros) y panel de procesos activos en vivo.
 * La vista existente /map permanece intacta.
 */
public class RealTimeGraph3DFluxView extends FluxView {

    @Override
    public Widget build() {
        JettraStorePlugin plugin = JettraStorePlugin.getInstance();
        plugin.refreshAllNodeStatusesIfStale(250L);
        List<ServerNodeInfo> nodes = plugin.getServerNodes();
        long activeCount = nodes.stream().filter(ServerNodeInfo::isActive).count();

        // 1. Encabezado y controles rápidos
        Header title = Header.of(2, "🧊 Grafo 3D del Clúster en Tiempo Real (/real)");
        title.modifier(new Modifier().style("margin: 0; font-size: 1.45rem; color: var(--text-main);"));

        Paragraph subtitle = Paragraph.of(
                "Visualización 3D interactiva de nodos PRIMARY / SECONDARY, flujo direccional de sincronización (.jettra), procesos activos e inventario en vivo por nodo.");
        subtitle.modifier(new Modifier().style("margin: 0.25rem 0 0 0; font-size: 0.85rem; color: var(--text-muted);"));

        Div titleGroup = Div.of(title, subtitle);

        JettraButton resetCamBtn = JettraButton.of("🎯 Centrar Cámara").severity(JettraButton.Severity.SECONDARY);
        resetCamBtn.modifier(new Modifier()
                .attribute("id", "real-reset-camera-btn")
                .cssClass("app-btn-secondary")
                .attribute("onclick", "window.jettraReal3D && window.jettraReal3D.resetCamera()"));

        JettraButton toggleSpinBtn = JettraButton.of("🔄 Auto-Rotación").severity(JettraButton.Severity.PRIMARY);
        toggleSpinBtn.modifier(new Modifier()
                .attribute("id", "real-toggle-spin-btn")
                .cssClass("app-btn-primary")
                .attribute("onclick", "window.jettraReal3D && window.jettraReal3D.toggleAutoRotate()"));

        JettraButton refreshBtn = JettraButton.of("⚡ Refrescar Telemetría").severity(JettraButton.Severity.SUCCESS);
        refreshBtn.modifier(new Modifier()
                .attribute("id", "real-refresh-btn")
                .cssClass("app-btn-secondary")
                .attribute("onclick", "window.jettraReal3D && window.jettraReal3D.fetchNow()"));

        Row controlsRow = Row.of(resetCamBtn, toggleSpinBtn, refreshBtn);
        controlsRow.modifier(new Modifier().style("display: flex; gap: 0.5rem; flex-wrap: wrap; align-items: center;"));

        Div headerBar = Div.of(titleGroup, controlsRow);
        headerBar.modifier(new Modifier().style(
                "display: flex; justify-content: space-between; align-items: center; flex-wrap: wrap; gap: 1rem; margin-bottom: 1.15rem;"));

        // 2. KPIs en tiempo real
        Div kpiRow = Div.of(
                buildKpi("Nodos ONLINE", activeCount + " / " + nodes.size(), "#10b981", "real-kpi-nodes"),
                buildKpi("Bases de Datos", "0", "#00d4ff", "real-kpi-dbs"),
                buildKpi("Buckets Totales", "0", "#a855f7", "real-kpi-buckets"),
                buildKpi("Registros (.jettra)", "0", "#f59e0b", "real-kpi-records"),
                buildKpi("Stream Tiempo Real", "● CONECTANDO...", "#38bdf8", "real-kpi-stream")
        );
        kpiRow.modifier(new Modifier().style(
                "display: grid; grid-template-columns: repeat(auto-fit, minmax(175px, 1fr)); gap: 0.85rem; margin-bottom: 1.15rem;"));

        // 3. Zona principal: Grafo 3D WebComponent (izquierda) + Inspector de Nodo (derecha)
        Div graphHost = Div.of(Text.of(""));
        graphHost.modifier(new Modifier()
                .attribute("id", "jettra-real-3d-host")
                .style("width: 100%; height: 500px; border-radius: 10px; overflow: hidden; background: radial-gradient(circle at 50% 45%, #0f172a 0%, #050a14 100%); border: 1px solid #1e293b; position: relative;"));

        Div legendBar = Div.of(
                FluxUi.coloredSpan("🟡 PRIMARY", "font-size:0.76rem; font-weight:700; color:#ffd700;"),
                FluxUi.coloredSpan("🔵 SECONDARY", "font-size:0.76rem; font-weight:700; color:#38bdf8;"),
                FluxUi.coloredSpan("🟠 SYNCING", "font-size:0.76rem; font-weight:700; color:#f59e0b;"),
                FluxUi.coloredSpan("🔴 OFFLINE/DEGRADED", "font-size:0.76rem; font-weight:700; color:#ef4444;"),
                FluxUi.coloredSpan("🖱️ Arrastrar: Rotar | Rueda: Zoom | Clic: Inspeccionar Nodo", "font-size:0.75rem; color:#94a3b8; margin-left:auto;")
        );
        legendBar.modifier(new Modifier().style(
                "display: flex; gap: 0.9rem; flex-wrap: wrap; align-items: center; margin-top: 0.65rem;"));

        Div graphCard = Div.of(graphHost, legendBar);
        graphCard.modifier(new Modifier().cssClass("ui-card").style("padding: 1rem;"));

        Header inspectorHeader = Header.of(3, "🔍 Inspector de Nodo en Tiempo Real");
        inspectorHeader.modifier(new Modifier().style("margin: 0 0 0.75rem 0; font-size: 1.05rem; color: var(--text-main);"));

        Div inspectorBody = Div.of(Paragraph.of("Seleccione un nodo en el grafo 3D para inspeccionar sus bases de datos, buckets y registros locales."));
        inspectorBody.modifier(new Modifier()
                .attribute("id", "real-node-inspector")
                .style("font-size: 0.84rem; color: var(--text-muted); line-height: 1.5; max-height: 495px; overflow-y: auto;"));

        Div inspectorCard = Div.of(inspectorHeader, inspectorBody);
        inspectorCard.modifier(new Modifier().cssClass("ui-card").style("padding: 1rem;"));

        Div mainSplit = Div.of(graphCard, inspectorCard);
        mainSplit.modifier(new Modifier().style(
                "display: grid; grid-template-columns: minmax(0, 2.2fr) minmax(300px, 1fr); gap: 1rem; margin-bottom: 1.15rem;"));

        // 4. Panel de procesos de sincronización y transferencias en tiempo real
        Header procHeader = Header.of(3, "⚡ Procesos Activos de Sincronización y Transferencia (.jettra)");
        procHeader.modifier(new Modifier().style("margin: 0 0 0.75rem 0; font-size: 1.05rem; color: var(--text-main);"));

        Div procFeed = Div.of(Paragraph.of("Esperando eventos de replicación en tiempo real..."));
        procFeed.modifier(new Modifier()
                .attribute("id", "real-process-feed")
                .style("display: flex; flex-direction: column; gap: 0.5rem; max-height: 260px; overflow-y: auto; font-size: 0.82rem;"));

        Div procCard = Div.of(procHeader, procFeed);
        procCard.modifier(new Modifier().cssClass("ui-card").style("padding: 1rem;"));

        return Div.of(headerBar, kpiRow, mainSplit, procCard, buildWebComponentScript());
    }

    private Div buildKpi(String label, String value, String color, String id) {
        Div l = Div.of(Text.of(label));
        l.modifier(new Modifier().style("font-size: 0.72rem; text-transform: uppercase; letter-spacing: 0.04em; color: var(--text-muted);"));
        Div v = Div.of(Text.of(value));
        v.modifier(new Modifier().attribute("id", id).style("font-size: 1.25rem; font-weight: 800; color: " + color + "; margin-top: 0.25rem;"));
        Div card = Div.of(l, v);
        card.modifier(new Modifier().cssClass("ui-card").style("padding: 0.85rem 1rem; border-left: 3px solid " + color + ";"));
        return card;
    }

    private Widget buildWebComponentScript() {
        return RawScript.of("""
            (function() {
                if (!customElements.get('jettra-cluster-graph-3d')) {
                    class JettraClusterGraph3D extends HTMLElement {
                        constructor() {
                            super();
                            this.nodes = [];
                            this.links = [];
                            this.packets = [];
                            this.selectedNodeId = null;
                            this.rotY = 0.45;
                            this.rotX = 0.28;
                            this.zoom = 1.0;
                            this.autoRotate = true;
                            this.dragging = false;
                            this.lastX = 0;
                            this.lastY = 0;
                            this.projected = [];
                        }
                        connectedCallback() {
                            this.style.display = 'block';
                            this.style.width = '100%';
                            this.style.height = '100%';
                            this.canvas = document.createElement('canvas');
                            this.canvas.style.width = '100%';
                            this.canvas.style.height = '100%';
                            this.canvas.style.cursor = 'grab';
                            this.appendChild(this.canvas);
                            this.ctx = this.canvas.getContext('2d');
                            this.bindEvents();
                            this.resize();
                            window.addEventListener('resize', () => this.resize());
                            this.loop();
                        }
                        resize() {
                            if (!this.canvas) return;
                            const rect = this.getBoundingClientRect();
                            const dpr = window.devicePixelRatio || 1;
                            this.canvas.width = Math.max(300, Math.floor(rect.width * dpr));
                            this.canvas.height = Math.max(300, Math.floor(rect.height * dpr));
                            this.ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
                            this.w = rect.width || 600;
                            this.h = rect.height || 500;
                        }
                        bindEvents() {
                            this.canvas.addEventListener('mousedown', (e) => {
                                this.dragging = true;
                                this.dragMoved = false;
                                this.lastX = e.clientX;
                                this.lastY = e.clientY;
                                this.canvas.style.cursor = 'grabbing';
                            });
                            window.addEventListener('mousemove', (e) => {
                                if (!this.dragging) return;
                                const dx = e.clientX - this.lastX;
                                const dy = e.clientY - this.lastY;
                                if (Math.abs(dx) + Math.abs(dy) > 3) this.dragMoved = true;
                                this.rotY += dx * 0.008;
                                this.rotX = Math.max(-1.1, Math.min(1.1, this.rotX + dy * 0.008));
                                this.lastX = e.clientX;
                                this.lastY = e.clientY;
                            });
                            window.addEventListener('mouseup', () => {
                                this.dragging = false;
                                if (this.canvas) this.canvas.style.cursor = 'grab';
                            });
                            this.canvas.addEventListener('wheel', (e) => {
                                e.preventDefault();
                                const delta = e.deltaY > 0 ? 0.92 : 1.08;
                                this.zoom = Math.max(0.55, Math.min(2.2, this.zoom * delta));
                            }, { passive: false });
                            this.canvas.addEventListener('click', (e) => {
                                if (this.dragMoved) return;
                                const rect = this.canvas.getBoundingClientRect();
                                const mx = e.clientX - rect.left;
                                const my = e.clientY - rect.top;
                                for (let i = this.projected.length - 1; i >= 0; i--) {
                                    const p = this.projected[i];
                                    const dist = Math.hypot(mx - p.sx, my - p.sy);
                                    if (dist <= p.radius + 8) {
                                        this.selectedNodeId = p.node.id;
                                        if (typeof this.onSelectNode === 'function') {
                                            this.onSelectNode(p.node);
                                        }
                                        break;
                                    }
                                }
                            });
                        }
                        setData(nodes, links, transfers) {
                            this.nodes = Array.isArray(nodes) ? nodes : [];
                            this.links = Array.isArray(links) ? links : [];
                            if (!this.selectedNodeId && this.nodes.length > 0) {
                                this.selectedNodeId = this.nodes[0].id;
                            }
                            if (Array.isArray(transfers) && transfers.length > 0) {
                                const latest = transfers.slice(0, 6);
                                latest.forEach((ev) => {
                                    const key = (ev.timestamp || '') + '|' + (ev.sourceNode || '') + '|' + (ev.targetNode || '');
                                    if (!this._seenPackets) this._seenPackets = new Set();
                                    if (!this._seenPackets.has(key)) {
                                        this._seenPackets.add(key);
                                        this.spawnPacket(ev.sourceNode, ev.targetNode, ev.type || 'TRANSFER');
                                    }
                                });
                            }
                        }
                        spawnPacket(sourceId, targetId, label) {
                            const src = this.nodes.find(n => n.id === sourceId) || this.nodes.find(n => n.role === 'PRIMARY') || this.nodes[0];
                            const dst = this.nodes.find(n => n.id === targetId && (!src || n.id !== src.id)) || this.nodes.find(n => src && n.id !== src.id);
                            if (!src || !dst) return;
                            this.packets.push({ fromId: src.id, toId: dst.id, t: 0, speed: 0.018, label: label || 'SYNC' });
                            if (this.packets.length > 24) this.packets.shift();
                        }
                        project3D(x, y, z) {
                            const cosY = Math.cos(this.rotY), sinY = Math.sin(this.rotY);
                            const x1 = x * cosY - z * sinY;
                            const z1 = x * sinY + z * cosY;
                            const cosX = Math.cos(this.rotX), sinX = Math.sin(this.rotX);
                            const y2 = y * cosX - z1 * sinX;
                            const z2 = y * sinX + z1 * cosX;
                            const fov = 520 * this.zoom;
                            const depth = fov / Math.max(120, 480 + z2);
                            return { sx: (this.w / 2) + x1 * depth, sy: (this.h / 2) + y2 * depth, scale: depth, z: z2 };
                        }
                        computePositions() {
                            const map = new Map();
                            const primary = this.nodes.find(n => n.role === 'PRIMARY' || n.role === 'LEADER') || this.nodes[0];
                            const others = this.nodes.filter(n => n !== primary);
                            if (primary) {
                                map.set(primary.id, { x: 0, y: -10, z: 0 });
                            }
                            const radius = Math.min(200, Math.max(135, 110 + others.length * 16));
                            others.forEach((n, idx) => {
                                const angle = (idx / Math.max(1, others.length)) * Math.PI * 2;
                                const yOffset = ((idx % 2 === 0) ? 1 : -1) * 42;
                                map.set(n.id, { x: Math.cos(angle) * radius, y: yOffset, z: Math.sin(angle) * radius });
                            });
                            return map;
                        }
                        loop() {
                            if (this.autoRotate && !this.dragging) {
                                this.rotY += 0.0035;
                            }
                            this.draw();
                            requestAnimationFrame(() => this.loop());
                        }
                        draw() {
                            const ctx = this.ctx;
                            if (!ctx || !this.w) return;
                            ctx.clearRect(0, 0, this.w, this.h);

                            // Subtle 3D grid floor
                            ctx.strokeStyle = 'rgba(56, 189, 248, 0.08)';
                            ctx.lineWidth = 1;
                            for (let g = -240; g <= 240; g += 60) {
                                const a = this.project3D(g, 110, -240);
                                const b = this.project3D(g, 110, 240);
                                ctx.beginPath(); ctx.moveTo(a.sx, a.sy); ctx.lineTo(b.sx, b.sy); ctx.stroke();
                                const c = this.project3D(-240, 110, g);
                                const d = this.project3D(240, 110, g);
                                ctx.beginPath(); ctx.moveTo(c.sx, c.sy); ctx.lineTo(d.sx, d.sy); ctx.stroke();
                            }

                            const posMap = this.computePositions();
                            const projMap = new Map();
                            this.nodes.forEach((n) => {
                                const p3 = posMap.get(n.id) || { x: 0, y: 0, z: 0 };
                                projMap.set(n.id, this.project3D(p3.x, p3.y, p3.z));
                            });

                            // Draw 3D links
                            this.links.forEach((lk) => {
                                const a = projMap.get(lk.source);
                                const b = projMap.get(lk.target);
                                if (!a || !b) return;
                                const active = lk.status === 'ACTIVE';
                                ctx.strokeStyle = active ? 'rgba(0, 212, 255, 0.55)' : 'rgba(239, 68, 68, 0.35)';
                                ctx.lineWidth = active ? 2.2 : 1.2;
                                ctx.setLineDash(active ? [] : [5, 5]);
                                ctx.beginPath();
                                ctx.moveTo(a.sx, a.sy);
                                ctx.lineTo(b.sx, b.sy);
                                ctx.stroke();
                                ctx.setLineDash([]);
                            });

                            // Ambient heartbeat pulses on active links
                            if (this.packets.length < 3 && Math.random() < 0.04) {
                                const activeLinks = this.links.filter(l => l.status === 'ACTIVE');
                                if (activeLinks.length > 0) {
                                    const pick = activeLinks[Math.floor(Math.random() * activeLinks.length)];
                                    this.packets.push({ fromId: pick.source, toId: pick.target, t: 0, speed: 0.012, label: 'SYNC' });
                                }
                            }

                            // Draw animated directional packets
                            const nextPackets = [];
                            this.packets.forEach((pk) => {
                                pk.t += pk.speed;
                                if (pk.t <= 1.0) {
                                    const a = projMap.get(pk.fromId);
                                    const b = projMap.get(pk.toId);
                                    if (a && b) {
                                        const px = a.sx + (b.sx - a.sx) * pk.t;
                                        const py = a.sy + (b.sy - a.sy) * pk.t;
                                        ctx.beginPath();
                                        ctx.fillStyle = '#00f5d4';
                                        ctx.shadowColor = '#00f5d4';
                                        ctx.shadowBlur = 12;
                                        ctx.arc(px, py, 5, 0, Math.PI * 2);
                                        ctx.fill();
                                        ctx.shadowBlur = 0;
                                    }
                                    nextPackets.push(pk);
                                }
                            });
                            this.packets = nextPackets;

                            // Painter's algorithm sort (back to front)
                            this.projected = this.nodes.map((n) => {
                                const pr = projMap.get(n.id);
                                const isPrimary = (n.role === 'PRIMARY' || n.role === 'LEADER');
                                const baseR = isPrimary ? 30 : 23;
                                return { node: n, sx: pr.sx, sy: pr.sy, z: pr.z, radius: Math.max(14, baseR * pr.scale), isPrimary: isPrimary };
                            }).sort((u, v) => v.z - u.z);

                            this.projected.forEach((item) => {
                                const n = item.node;
                                const isSelected = n.id === this.selectedNodeId;
                                const syncState = (n.syncState || (n.active ? 'ONLINE' : 'OFFLINE')).toUpperCase();
                                let color = '#38bdf8';
                                if (!n.active || syncState === 'OFFLINE' || syncState === 'DEGRADED') color = '#ef4444';
                                else if (syncState === 'SYNCING') color = '#f59e0b';
                                else if (item.isPrimary) color = '#ffd700';

                                if (isSelected) {
                                    ctx.beginPath();
                                    ctx.strokeStyle = '#ffffff';
                                    ctx.lineWidth = 2.5;
                                    ctx.arc(item.sx, item.sy, item.radius + 7, 0, Math.PI * 2);
                                    ctx.stroke();
                                }

                                const grad = ctx.createRadialGradient(
                                    item.sx - item.radius * 0.3, item.sy - item.radius * 0.3, 3,
                                    item.sx, item.sy, item.radius);
                                grad.addColorStop(0, '#ffffff');
                                grad.addColorStop(0.35, color);
                                grad.addColorStop(1, '#0b1220');

                                ctx.beginPath();
                                ctx.fillStyle = grad;
                                ctx.shadowColor = color;
                                ctx.shadowBlur = isSelected ? 22 : 14;
                                ctx.arc(item.sx, item.sy, item.radius, 0, Math.PI * 2);
                                ctx.fill();
                                ctx.shadowBlur = 0;

                                ctx.fillStyle = '#f8fafc';
                                ctx.font = '700 12px system-ui, sans-serif';
                                ctx.textAlign = 'center';
                                ctx.fillText(n.id + ' [' + (item.isPrimary ? 'PRIMARY' : n.role) + ']', item.sx, item.sy - item.radius - 10);

                                ctx.fillStyle = '#94a3b8';
                                ctx.font = '600 11px system-ui, sans-serif';
                                const statsLine = 'DB:' + (n.databaseCount || 0) + ' | B:' + (n.totalBuckets || 0) + ' | R:' + (n.totalRecords || 0);
                                ctx.fillText(statsLine, item.sx, item.sy + item.radius + 16);
                            });
                        }
                    }
                    customElements.define('jettra-cluster-graph-3d', JettraClusterGraph3D);
                }

                const host = document.getElementById('jettra-real-3d-host');
                const graphEl = document.createElement('jettra-cluster-graph-3d');
                if (host) {
                    host.innerHTML = '';
                    host.appendChild(graphEl);
                }

                let lastPayload = null;

                function renderInspector(node) {
                    const box = document.getElementById('real-node-inspector');
                    if (!box) return;
                    if (!node) {
                        box.textContent = 'Seleccione un nodo en el grafo 3D para inspeccionar su inventario local.';
                        return;
                    }
                    const stateColor = node.active ? (node.syncState === 'SYNCING' ? '#f59e0b' : '#10b981') : '#ef4444';
                    let html = '<div style="border-bottom:1px solid #1e293b; padding-bottom:0.65rem; margin-bottom:0.75rem;">'
                        + '<div style="font-size:1.05rem; font-weight:800; color:#f8fafc;">🖥️ ' + node.id + '</div>'
                        + '<div style="margin-top:0.25rem; display:flex; gap:0.5rem; flex-wrap:wrap;">'
                        + '<span style="color:#ffd700; font-weight:700;">' + (node.role || 'SECONDARY') + '</span>'
                        + '<span style="color:' + stateColor + '; font-weight:700;">● ' + (node.syncState || (node.active ? 'ONLINE' : 'OFFLINE')) + '</span>'
                        + '<span>🌐 ' + node.host + ':' + node.port + '</span>'
                        + '</div>'
                        + '<div style="margin-top:0.35rem; color:#94a3b8;">Latencia: <strong>' + Number(node.latencyMs || 0).toFixed(2) + ' ms</strong> | Term Raft: <strong>#' + (node.raftTerm || 0) + '</strong></div>'
                        + '</div>';
                    html += '<div style="display:grid; grid-template-columns:repeat(3,1fr); gap:0.45rem; margin-bottom:0.85rem; text-align:center;">'
                        + '<div style="background:#0f172a; padding:0.45rem; border-radius:6px; border:1px solid #1e293b;"><div style="font-size:0.7rem;">DBs</div><strong style="color:#00d4ff; font-size:1rem;">' + (node.databaseCount || 0) + '</strong></div>'
                        + '<div style="background:#0f172a; padding:0.45rem; border-radius:6px; border:1px solid #1e293b;"><div style="font-size:0.7rem;">Buckets</div><strong style="color:#a855f7; font-size:1rem;">' + (node.totalBuckets || 0) + '</strong></div>'
                        + '<div style="background:#0f172a; padding:0.45rem; border-radius:6px; border:1px solid #1e293b;"><div style="font-size:0.7rem;">Registros</div><strong style="color:#f59e0b; font-size:1rem;">' + (node.totalRecords || 0) + '</strong></div>'
                        + '</div>';
                    html += '<div style="font-weight:700; color:#e2e8f0; margin-bottom:0.4rem;">Inventario Local de Bases de Datos</div>';
                    const dbs = Array.isArray(node.databases) ? node.databases : [];
                    if (dbs.length === 0) {
                        html += '<div style="color:#64748b;">Sin bases de datos locales reportadas en este nodo.</div>';
                    } else {
                        dbs.forEach(function(db) {
                            html += '<div style="background:#0f172a; border:1px solid #1e293b; border-radius:6px; padding:0.5rem 0.65rem; margin-bottom:0.45rem;">'
                                + '<div style="display:flex; justify-content:space-between; color:#f8fafc; font-weight:700;"><span>🗄️ ' + db.name + '</span><span style="font-size:0.72rem; color:#38bdf8;">' + (db.storageMode || 'OFF_HEAP') + '</span></div>'
                                + '<div style="font-size:0.76rem; color:#94a3b8; margin-top:0.2rem;">Buckets: <strong>' + (db.bucketCount || 0) + '</strong> | Registros: <strong>' + (db.recordCount || 0) + '</strong> | Tamaño: <strong>' + Number(db.bytes || 0).toLocaleString() + ' B</strong></div>'
                                + '</div>';
                        });
                    }
                    box.innerHTML = html;
                }

                function renderProcesses(processes, transfers) {
                    const feed = document.getElementById('real-process-feed');
                    if (!feed) return;
                    const items = [];
                    if (Array.isArray(processes)) {
                        processes.forEach(function(p) {
                            items.push({ stage: p.stage, node: p.nodeId || '', target: p.target || '', details: p.details || '', progress: p.progress || 100, ts: p.timestamp || 0 });
                        });
                    }
                    if (Array.isArray(transfers)) {
                        transfers.forEach(function(ev) {
                            items.push({ stage: ev.type || 'TRANSFER', node: (ev.sourceNode || '') + ' -> ' + (ev.targetNode || ''), target: ev.details || '', details: ev.message || '', progress: 100, ts: ev.timestamp || 0 });
                        });
                    }
                    items.sort(function(a, b) { return (b.ts || 0) - (a.ts || 0); });
                    if (items.length === 0) {
                        feed.innerHTML = '<div style="color:#64748b;">Clúster sincronizado en reposo. Ejecute operaciones en el PRIMARY para ver transferencias en tiempo real.</div>';
                        return;
                    }
                    feed.innerHTML = items.slice(0, 18).map(function(it) {
                        return '<div style="display:flex; justify-content:space-between; align-items:center; gap:0.75rem; background:#0f172a; border:1px solid #1e293b; border-radius:6px; padding:0.45rem 0.7rem;">'
                            + '<div><strong style="color:#00d4ff;">' + it.stage + '</strong> <span style="color:#cbd5e1;">[' + it.node + ']</span> <span style="color:#94a3b8;">' + it.target + ' — ' + it.details + '</span></div>'
                            + '<span style="color:#10b981; font-weight:700; white-space:nowrap;">' + it.progress + '%</span>'
                            + '</div>';
                    }).join('');
                }

                function applyTelemetry(data) {
                    if (!data) return;
                    lastPayload = data;
                    const nodes = Array.isArray(data.nodes) ? data.nodes : [];
                    const activeNodes = nodes.filter(n => n.active);
                    const primary = nodes.find(n => n.role === 'PRIMARY' || n.role === 'LEADER') || nodes[0];
                    const elNodes = document.getElementById('real-kpi-nodes');
                    const elDbs = document.getElementById('real-kpi-dbs');
                    const elBuckets = document.getElementById('real-kpi-buckets');
                    const elRecs = document.getElementById('real-kpi-records');
                    if (elNodes) elNodes.textContent = activeNodes.length + ' / ' + nodes.length;
                    if (elDbs && primary) elDbs.textContent = String(primary.databaseCount || 0);
                    if (elBuckets && primary) elBuckets.textContent = String(primary.totalBuckets || 0);
                    if (elRecs && primary) elRecs.textContent = Number(primary.totalRecords || 0).toLocaleString();

                    graphEl.setData(nodes, data.links || [], data.transfers || []);
                    const selected = nodes.find(n => n.id === graphEl.selectedNodeId) || primary;
                    renderInspector(selected);
                    renderProcesses(data.processes || [], data.transfers || []);
                }

                graphEl.onSelectNode = function(node) {
                    renderInspector(node);
                };

                async function fetchTelemetry() {
                    try {
                        const resp = await fetch('/api/cluster/real/telemetry', { cache: 'no-store', credentials: 'same-origin' });
                        if (!resp.ok) return;
                        const data = await resp.json();
                        applyTelemetry(data);
                    } catch (e) {}
                }

                if (window.EventSource) {
                    try {
                        const sse = new EventSource('/api/cluster/events');
                        sse.onopen = function() {
                            const s = document.getElementById('real-kpi-stream');
                            if (s) { s.textContent = '● EN VIVO (SSE)'; s.style.color = '#10b981'; }
                        };
                        sse.addEventListener('cluster_status', function() { fetchTelemetry(); });
                        sse.onerror = function() {
                            const s = document.getElementById('real-kpi-stream');
                            if (s) { s.textContent = '● POLLING ACTIVO'; s.style.color = '#f59e0b'; }
                        };
                    } catch (e) {}
                }

                window.jettraReal3D = {
                    resetCamera: function() { graphEl.rotY = 0.45; graphEl.rotX = 0.28; graphEl.zoom = 1.0; },
                    toggleAutoRotate: function() { graphEl.autoRotate = !graphEl.autoRotate; },
                    fetchNow: fetchTelemetry
                };

                fetchTelemetry();
                setInterval(fetchTelemetry, 1500);
            })();
            """);
    }
}
