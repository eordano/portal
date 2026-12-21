// Thin-glass N5 room pane for Portal rooms.
// Supports both Garden `/n5?embed=1&host=...&group=...` iframe projection and
// direct `?intent=n5&room=<room>&token=<grant>` WebSocket lane proxying.
(() => {
  const qs = new URLSearchParams(window.location.search);
  const toggleBtn = document.getElementById('n5-toggle');
  const pane = document.getElementById('n5-pane');
  if (!toggleBtn || !pane) return;

  const titleEl = document.getElementById('n5-title');
  const statusEl = document.getElementById('n5-status');
  const bodyEl = document.getElementById('n5-body');
  const closeBtn = document.getElementById('n5-close');
  const refreshBtn = document.getElementById('n5-refresh');
  const configToggle = document.getElementById('n5-config-toggle');
  const configBox = document.getElementById('n5-config');
  const attachForm = document.getElementById('n5-attach-form');
  const detachBtn = document.getElementById('n5-detach-btn');
  const grantOut = document.getElementById('n5-grant-out');
  const grantInput = document.getElementById('n5-client-grant');
  const connectBtn = document.getElementById('n5-client-connect');

  let activeWs = null;
  let meta = null;
  let graphState = { nodes: [], wires: [], rows: {} };

  function currentRoom() {
    const chip = document.getElementById('room-chip');
    const fromChip = chip && chip.textContent ? chip.textContent.trim() : '';
    return qs.get('room') || fromChip || 'default';
  }

  function wsOrigin() {
    return (window.location.protocol === 'https:' ? 'wss://' : 'ws://') + window.location.host;
  }

  function setStatus(text, tone) {
    if (!statusEl) return;
    statusEl.textContent = text;
    statusEl.dataset.tone = tone || 'muted';
  }

  function closeWs() {
    if (activeWs) {
      try { activeWs.close(); } catch (_) {}
      activeWs = null;
    }
  }

  function renderEmbed(url, label) {
    closeWs();
    bodyEl.innerHTML = '';
    const frame = document.createElement('iframe');
    frame.src = url;
    frame.title = label || 'N5 Canvas';
    frame.className = 'n5-iframe';
    frame.setAttribute('allow', 'clipboard-read; clipboard-write');
    bodyEl.appendChild(frame);
    setStatus('embedded', 'ok');
  }

  function renderGraphCards(readonly) {
    bodyEl.innerHTML = '';
    if (!graphState.nodes.length) {
      const p = document.createElement('p');
      p.className = 'n5-empty';
      p.textContent = 'Connected to N5 WS lane. Waiting for graph snapshot…';
      bodyEl.appendChild(p);
      return;
    }
    const list = document.createElement('div');
    list.className = 'n5-nodes';
    for (const node of graphState.nodes) {
      const card = document.createElement('div');
      card.className = 'n5-card';
      const head = document.createElement('div');
      head.className = 'n5-card-head';
      const kind = document.createElement('span');
      kind.className = 'n5-badge';
      kind.textContent = node.kind || 'Node';
      const title = document.createElement('strong');
      title.textContent = node.title || `#${node.id}`;
      head.append(kind, title);
      if (node.host) {
        const hostTag = document.createElement('span');
        hostTag.className = 'n5-host';
        hostTag.textContent = node.host;
        head.appendChild(hostTag);
      }
      card.appendChild(head);

      const rows = (graphState.rows && graphState.rows[String(node.id)]) || [];
      for (const row of rows) {
        const rEl = document.createElement('div');
        rEl.className = 'n5-row';
        const parts = Array.isArray(row.parts) ? row.parts : [];
        if (!parts.length && row.text) {
          rEl.textContent = row.text;
        }
        for (let i = 0; i < parts.length; i++) {
          const part = parts[i];
          if (part.kind === 'button') {
            const btn = document.createElement('button');
            btn.type = 'button';
            btn.className = 'chip';
            btn.disabled = Boolean(readonly || part.disabled);
            btn.textContent = part.label || part.text || 'Action';
            btn.onclick = () => {
              if (!activeWs || activeWs.readyState !== WebSocket.OPEN) return;
              activeWs.send(JSON.stringify({
                type: 'press',
                node_id: node.id,
                row: row.row,
                part: part.part != null ? part.part : i,
              }));
            };
            rEl.appendChild(btn);
          } else {
            const span = document.createElement('span');
            span.textContent = part.label || part.text || '';
            rEl.appendChild(span);
          }
        }
        card.appendChild(rEl);
      }
      list.appendChild(card);
    }
    bodyEl.appendChild(list);
  }

  function connectWsLane(room, token, readonly) {
    closeWs();
    setStatus('connecting…', 'warn');
    const params = new URLSearchParams({ intent: 'n5', room });
    if (token) params.set('token', token);
    const ws = new WebSocket(`${wsOrigin()}/?${params.toString()}`);
    activeWs = ws;
    ws.onopen = () => {
      setStatus(readonly ? 'live (ro)' : 'live', 'ok');
      ws.send(JSON.stringify({ type: 'refresh' }));
    };
    ws.onmessage = (ev) => {
      if (typeof ev.data !== 'string') return;
      let frame;
      try { frame = JSON.parse(ev.data); } catch (_) { return; }
      if (frame.type === 'snapshot') {
        graphState = {
          nodes: (frame.graph && frame.graph.nodes) || [],
          wires: (frame.graph && frame.graph.wires) || [],
          rows: frame.rows || {},
        };
        renderGraphCards(readonly);
      } else if (frame.type === 'delta') {
        if (frame.graph) {
          graphState.nodes = frame.graph.nodes || graphState.nodes;
          graphState.wires = frame.graph.wires || graphState.wires;
        }
        if (frame.rows) graphState.rows = frame.rows;
        if (frame.updated_rows) graphState.rows = { ...graphState.rows, ...frame.updated_rows };
        renderGraphCards(readonly);
      } else if (frame.type === 'n5_meta' && frame.embed_url) {
        renderEmbed(frame.embed_url, frame.host || 'N5');
      } else if (frame.type === 'error') {
        setStatus(frame.message || frame.code || 'error', 'danger');
      }
    };
    ws.onclose = (ev) => {
      if (activeWs === ws) activeWs = null;
      if (ev.code === 4401) setStatus('grant required', 'danger');
      else if (ev.code === 4404) setStatus('not attached', 'muted');
      else setStatus('disconnected', 'muted');
    };
  }

  async function loadRoomN5() {
    const directEmbed = qs.get('n5_embed');
    if (directEmbed) {
      if (titleEl) titleEl.textContent = `N5 · ${qs.get('n5_host') || 'embed'}`;
      renderEmbed(directEmbed, qs.get('n5_host') || 'N5');
      return;
    }
    const room = currentRoom();
    setStatus('checking…', 'muted');
    try {
      const res = await fetch(`/n5/room/${encodeURIComponent(room)}`, { cache: 'no-store' });
      meta = await res.json();
    } catch (_) {
      setStatus('offline', 'danger');
      return;
    }
    if (!meta || !meta.attached) {
      if (titleEl) titleEl.textContent = `N5 · ${room}`;
      setStatus('not attached', 'muted');
      bodyEl.innerHTML = '<p class="n5-empty">No N5 desk or Fractal Group is attached to this room yet. Use <b>Attach</b> to link one.</p>';
      return;
    }
    const label = [meta.host, meta.group ? `group:${meta.group}` : ''].filter(Boolean).join(' · ') || room;
    if (titleEl) titleEl.textContent = `N5 · ${label}`;
    toggleBtn.classList.add('n5-attached');
    if (meta.embed_url) {
      renderEmbed(meta.embed_url, label);
    } else if (meta.ws_lane) {
      const tok = (grantInput && grantInput.value.trim()) || qs.get('n5_token') || '';
      if (meta.requires_grant && !tok) {
        setStatus('grant required', 'warn');
        bodyEl.innerHTML = '<p class="n5-empty">This room\'s N5 lane requires a room grant token. Enter it above and click Connect.</p>';
      } else {
        connectWsLane(room, tok, meta.readonly);
      }
    }
  }

  function openPane() {
    pane.hidden = false;
    toggleBtn.setAttribute('aria-pressed', 'true');
    void loadRoomN5();
  }

  function closePane() {
    pane.hidden = true;
    toggleBtn.setAttribute('aria-pressed', 'false');
    closeWs();
  }

  toggleBtn.addEventListener('click', () => {
    if (pane.hidden) openPane();
    else closePane();
  });
  if (closeBtn) closeBtn.addEventListener('click', closePane);
  if (refreshBtn) refreshBtn.addEventListener('click', () => void loadRoomN5());
  if (configToggle && configBox) {
    configToggle.addEventListener('click', () => {
      configBox.hidden = !configBox.hidden;
    });
  }
  if (connectBtn && grantInput) {
    connectBtn.addEventListener('click', () => {
      if (meta && meta.ws_lane) {
        connectWsLane(currentRoom(), grantInput.value.trim(), meta.readonly);
      } else {
        void loadRoomN5();
      }
    });
  }

  function sendHostCommand(payload) {
    const room = currentRoom();
    const hostTok = (document.getElementById('n5-host-token') || {}).value || '';
    const params = new URLSearchParams({ intent: 'n5', room, role: 'host' });
    if (hostTok.trim()) params.set('token', hostTok.trim());
    const ws = new WebSocket(`${wsOrigin()}/?${params.toString()}`);
    ws.onopen = () => ws.send(JSON.stringify(payload));
    ws.onmessage = (ev) => {
      if (typeof ev.data !== 'string') return;
      let frame;
      try { frame = JSON.parse(ev.data); } catch (_) { return; }
      if (frame.type === 'n5_attached') {
        if (grantOut) {
          grantOut.hidden = false;
          grantOut.textContent = frame.grant_token ? `Grant token: ${frame.grant_token}` : 'Attached (no grant token)';
        }
        if (grantInput && frame.grant_token) grantInput.value = frame.grant_token;
        ws.close();
        void loadRoomN5();
      } else if (frame.type === 'n5_detached') {
        if (grantOut) { grantOut.hidden = true; grantOut.textContent = ''; }
        ws.close();
        void loadRoomN5();
      } else if (frame.type === 'error') {
        setStatus(frame.message || 'host command failed', 'danger');
        ws.close();
      }
    };
  }

  if (attachForm) {
    attachForm.addEventListener('submit', (e) => {
      e.preventDefault();
      sendHostCommand({
        type: 'n5_attach',
        host: ((document.getElementById('n5-host-input') || {}).value || '').trim(),
        group: ((document.getElementById('n5-group-input') || {}).value || '').trim(),
        embed_url: ((document.getElementById('n5-embed-input') || {}).value || '').trim(),
        ws_url: ((document.getElementById('n5-ws-input') || {}).value || '').trim(),
        readonly: Boolean((document.getElementById('n5-ro-input') || {}).checked),
      });
    });
  }
  if (detachBtn) {
    detachBtn.addEventListener('click', () => sendHostCommand({ type: 'n5_detach' }));
  }

  // Auto-open when deep-linked with ?n5=1 or ?n5_embed=...
  if (qs.get('n5') === '1' || qs.get('n5_embed')) {
    openPane();
  }
})();
