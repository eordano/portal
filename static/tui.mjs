// TUI for the portal console bridge. Dependency-free: readline keypress
// events plus ANSI clear+home full redraws, nothing fancier, so it degrades
// gracefully on narrow terminals. Activates only when connect.mjs runs on a
// TTY; without one the bridge keeps its plain log lines.
//
// Engine boundary consumed here (defined at the top of connect.mjs -- keep
// the two files in sync): caps, on(fn), pending(), decide(id, verdict),
// policy(), modeFor(tool [, key]), setMode(tool, mode), dropPattern(list, i),
// toolNames(), activity(), audit(limit). modeFor is called without a key
// here: the permissions view wants the tool's base mode, patterns ignored.
//
// Keys: a allow once, A always-allow the tool, p promote the exact command
// to allow_patterns, d deny, D always-deny the tool (all act on the oldest
// pending ask); h history, P permissions, q back to activity, ctrl-c quits
// the bridge.
import process from 'node:process';
import readline from 'node:readline';

const VERDICTS = {
  a: 'allow', A: 'always-allow', p: 'allow-pattern', d: 'deny', D: 'always-deny',
};

function auditLine(rec, w) {
  const ts = String(rec.ts || '').slice(11, 19) || '--:--:--';
  const dur = rec.ms >= 1000 ? `${(rec.ms / 1000).toFixed(1)}s` : `${rec.ms | 0}ms`;
  const line = `${ts}  ${pad(rec.tool, 12)} ${pad(rec.decision, 12)} `
    + `${pad(dur, 7)} ${rec.ok ? 'ok ' : 'ERR'}  ${rec.label || ''}`;
  return cut(line, w);
}

function pad(s, w) {
  s = String(s == null ? '' : s);
  return s.length >= w ? s.slice(0, w) : s + ' '.repeat(w - s.length);
}

function cut(s, w) {
  s = String(s == null ? '' : s).replace(/[\r\n]+/g, ' ');
  return s.length > w ? s.slice(0, Math.max(0, w - 2)) + '..' : s;
}

export function createTui(engine, info, out = process.stdout, inp = process.stdin) {
  let view = 'activity';
  let status = 'starting...';
  let histRows = [], histOff = 0, filter = '', typing = false, typed = '';
  let permSel = 0;
  let closed = false;

  const width = () => out.columns || 80;
  const height = () => out.rows || 24;

  function permItems() {
    const pol = engine.policy();
    const items = engine.toolNames()
      .map((name) => ({ kind: 'tool', name, mode: engine.modeFor(name) }));
    for (const list of ['allow_patterns', 'deny_patterns']) {
      pol[list].forEach((pat, i) => items.push({ kind: list, name: pat, i }));
    }
    return items;
  }

  function histFiltered() {
    if (!filter) return histRows;
    const f = filter.toLowerCase();
    return histRows.filter((r) => auditLine(r, 999).toLowerCase().includes(f));
  }

  function render() {
    if (closed) return;
    const w = width(), h = height();
    const lines = [];
    lines.push(cut(`portal bridge -- room #${info.room} -- ${info.root}`, w));
    lines.push(cut(`caps: ${engine.caps.join(' ')}  |  ${status}`, w));
    const asks = engine.pending();
    if (asks.length) {
      lines.push(cut('-'.repeat(4) + ` APPROVAL NEEDED (${asks.length} waiting) ` + '-'.repeat(4), w));
      const ask = asks[0];
      const left = Math.max(0, Math.ceil((ask.deadline - Date.now()) / 1000));
      lines.push(cut(`> ${ask.tool}  ${ask.label}`, w));
      lines.push(cut(`  auto-deny in ${left}s -- a allow once  A always ${ask.tool}`
        + (ask.target ? '  p allow this exact command' : '')
        + `  d deny  D always deny ${ask.tool}`, w));
    }
    if (view === 'activity') {
      lines.push(cut(`-- activity (newest first) -- h history  P permissions  ctrl-c quit --`, w));
      const room = h - lines.length - 1;
      for (const rec of engine.activity().slice(0, Math.max(0, room))) {
        lines.push(auditLine(rec, w));
      }
      if (engine.activity().length === 0) lines.push('(no tool calls yet)');
    } else if (view === 'history') {
      lines.push(cut(`-- history (newest first) -- j/k scroll  / filter  q back --`, w));
      if (typing) lines.push(cut(`filter> ${typed}_`, w));
      else lines.push(cut(`filter: ${filter || '(none)'}`, w));
      const rows = histFiltered();
      const room = Math.max(1, h - lines.length - 1);
      histOff = Math.max(0, Math.min(histOff, Math.max(0, rows.length - room)));
      const slice = rows.slice(histOff, histOff + room);
      for (const rec of slice) lines.push(auditLine(rec, w));
      if (!rows.length) lines.push('(no audit entries match)');
    } else if (view === 'perms') {
      lines.push(cut(`-- permissions -- j/k move  enter cycle ask/allow/deny  x drop pattern  q back --`, w));
      const items = permItems();
      permSel = Math.max(0, Math.min(permSel, items.length - 1));
      const room = Math.max(1, h - lines.length - 1);
      const start = Math.max(0, Math.min(permSel - (room >> 1), items.length - room));
      items.slice(start, start + room).forEach((it, j) => {
        const sel = start + j === permSel ? '>' : ' ';
        if (it.kind === 'tool') {
          lines.push(cut(`${sel} tool     ${pad(it.name, 12)} ${it.mode}`, w));
        } else {
          const tag = it.kind === 'allow_patterns' ? 'allow    ' : 'deny     ';
          lines.push(cut(`${sel} ${tag}${it.name}`, w));
        }
      });
      if (!items.length) lines.push('(no tools attached)');
    }
    out.write('\x1b[2J\x1b[H\x1b[?25l' + lines.slice(0, h).join('\n'));
  }

  function onKey(str, key) {
    const k = key || {};
    if (k.ctrl && k.name === 'c') {
      close();
      process.exit(0);
    }
    if (typing) {
      if (k.name === 'return') { filter = typed; typing = false; histOff = 0; }
      else if (k.name === 'escape') typing = false;
      else if (k.name === 'backspace') typed = typed.slice(0, -1);
      else if (str && str >= ' ' && !k.ctrl) typed += str;
      return render();
    }
    const asks = engine.pending();
    if (asks.length && str && VERDICTS[str]) {
      engine.decide(asks[0].id, VERDICTS[str]);
      return render();
    }
    if (view === 'activity') {
      if (str === 'h') {
        view = 'history';
        histRows = engine.audit(1000);
        histOff = 0;
      } else if (str === 'P') {
        view = 'perms';
        permSel = 0;
      }
    } else if (view === 'history') {
      if (str === 'j' || k.name === 'down') histOff++;
      else if (str === 'k' || k.name === 'up') histOff = Math.max(0, histOff - 1);
      else if (str === '/') { typing = true; typed = filter; }
      else if (str === 'q' || k.name === 'escape') view = 'activity';
    } else if (view === 'perms') {
      const items = permItems();
      if (str === 'j' || k.name === 'down') permSel = Math.min(permSel + 1, items.length - 1);
      else if (str === 'k' || k.name === 'up') permSel = Math.max(0, permSel - 1);
      else if ((k.name === 'return' || str === ' ') && items[permSel]
               && items[permSel].kind === 'tool') {
        const order = ['ask', 'allow', 'deny'];
        const it = items[permSel];
        engine.setMode(it.name, order[(order.indexOf(it.mode) + 1) % order.length]);
      } else if (str === 'x' && items[permSel] && items[permSel].kind !== 'tool') {
        engine.dropPattern(items[permSel].kind, items[permSel].i);
      } else if (str === 'q' || k.name === 'escape') view = 'activity';
    }
    render();
  }

  readline.emitKeypressEvents(inp);
  if (inp.isTTY) inp.setRawMode(true);
  inp.resume();
  inp.on('keypress', onKey);

  engine.on((ev) => {
    if (ev.t === 'status') status = ev.line;
    if (ev.t === 'activity' && view === 'history' && !typing) {
      histRows = engine.audit(1000);
    }
    render();
  });
  const timer = setInterval(render, 1000);

  function close() {
    if (closed) return;
    closed = true;
    clearInterval(timer);
    inp.removeListener('keypress', onKey);
    if (inp.isTTY) inp.setRawMode(false);
    inp.pause();
    out.write('\x1b[?25h\n');
  }

  render();
  return {
    status(line) { status = line; render(); },
    close,
  };
}
