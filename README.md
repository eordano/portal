# portal

Self-hosted live voice-to-text plus agent chat, served from a single port.

A browser streams raw mic PCM (int16, 16 kHz) over a WebSocket; the server
transcribes it with Whisper and cleans it up with an LLM, both on an
OpenAI-compatible endpoint you point it at. The point is *progressive
refinement*: an instant rough preview upgrades to a high-quality Whisper pass,
which upgrades again to an LLM rewrite of the locked-in ranges -- all while you
keep talking.

One Python process serves the static frontend, proxies to the upstream, and
terminates the WebSocket. Put a TLS reverse proxy in front of it; the server
speaks plain HTTP.

## Layout

| Path | What |
|------|------|
| `server.py` | The whole server: static files, upstream proxy, dictation and chat WebSockets |
| `static/index.html` | The app: one composer row for typing, voice, camera, screen and a folder |
| `static/dictate.html` | Dictation UI (progressive-refinement transcript) |
| `static/talk.html` | Agent chat UI (`?intent=realtime`), with the dictation widget for voice input |
| `static/voice-agent.html` | Voice-agent UI |
| `static/portal-dictation.js` | Reusable dictation widget, driven by a realtime STT WebSocket |
| `static/connect.mjs` | Console bridge: gives the chat agent confined tools on *your* machine |
| `static/bridge-tools.mjs` | Bridge tool descriptors, limits and the pure result formatters |
| `static/bridge-engine.mjs` | Bridge exec tools (shell, tmux, other Claude Code sessions, named agents), the permission engine and the audit log |
| `static/tui.mjs` | The bridge's terminal UI: pending asks, activity feed, policy editor |
| `portal_mcp.py` | MCP shim: the same bridge tools exposed to Claude Code (or any MCP client) |
| `trajectory.py` | Per-room SQLite: trajectory events, remembered notes, reminders |
| `tui.py` | Operator TUI for a running server: rooms, connections, live tool calls |
| `default.nix` | Package: `bin/portal-server` + `share/portal` |
| `module.nix` | NixOS module (`services.portal`) |
| `tests/` | Unit tests over the real socket, with the LLM and speaches faked |
| `tests-node/` | Bridge permission-engine and tool-helper tests; run by the package's `checkPhase` |
| `nixos-test.nix` | VM test: unit comes up, static files and defaults are served |
| `.github/workflows/ci.yml` | `nix flake check` on push and PR |

## Running it

```sh
nix develop            # python3 + websockets, node for the bridge
python3 server.py      # http://127.0.0.1:8080
```

Or from the flake:

```sh
nix run .              # portal-server, static files out of the store
```

The tests need the same shell -- they import `server` directly and open real
loopback sockets, so run them through the devShell rather than whatever
`python3` a Mac happens to put on PATH (still 3.9 there):

```sh
nix develop --command python3 -m unittest discover -s tests -t tests
node --test tests-node/bridge.test.mjs
```

Both suites also run under `nix flake check`: the python tests as `checks.tests`
in their own sandbox, the bridge tests in the package's `checkPhase`.

Configuration is entirely environment variables:

| Variable | Default | Meaning |
|----------|---------|---------|
| `PORTAL_HOST` / `PORTAL_PORT` | `0.0.0.0` / `8080` | Listen address |
| `PORTAL_STATIC_DIR` | `./static` | Frontend to serve |
| `PORTAL_UPSTREAM` | unset | Comma-separated STT/LLM hosts, tried in order on 502/503/504. Required for dictation |
| `PORTAL_AGENT_API` | `anthropic` | `openai` (`/v1/chat/completions`) or `anthropic` (`/v1/messages`) |
| `PORTAL_AGENT_HOST` / `PORTAL_AGENT_MODEL` | per-API default | Agent-chat endpoint |
| `PORTAL_AGENT_ALLOWED_HOSTS` | unset | Additional comma-separated hosts browser sessions may select |
| `PORTAL_AGENT_KEY` | unset | Key for the agent endpoint; unauthenticated in-network endpoints need none |
| `PORTAL_AGENT_SYSTEM` | built-in | Base system prompt. The folder brief is appended to it per turn |
| `PORTAL_AGENT_TOOL_STEPS` | `8` | Tool rounds per turn, when no audio lane is live, before the model must answer from what it read |
| `PORTAL_AGENT_THINKING` | `off` | `on` asks the model to think before it answers, and shows the reasoning. Per-room override from the settings sheet |
| `PORTAL_AGENT_THINK_BUDGET` | `0` | Non-zero picks Anthropic's pre-4.6 `budget_tokens` spelling of thinking, clamped to leave the answer room inside `max_tokens`; `0` asks for adaptive thinking |
| `PORTAL_META` | `1` | With a live audio lane the model drives its own turn through `say`/`end_turn` tools (`end_turn` takes an optional `text`, spoken first, so a short answer and its end are one call; a line already said this turn is never voiced twice, and calls stacked after `end_turn` in one message do not run); `0` switches the mechanism off |
| `PORTAL_META_STEPS` | `50` | Tool rounds per voice-lane turn; the model is expected to call `end_turn` well before the cap |
| `PORTAL_SUBAGENTS_MAX` / `PORTAL_SUBAGENT_STEPS` | `4` / `8` | Sub-agents one `spawn_agents` call may run at once, and the tool rounds each gets |
| `PORTAL_SUBAGENT_TIMEOUT` | `600` | Seconds before a sub-agent is abandoned and its report replaced by the failure |
| `PORTAL_ROUTER_URL` / `PORTAL_ROUTER_MODEL` / `PORTAL_ROUTER_TIMEOUT` | unset / provider default / `5` | System One endpoint, model name and timeout for one tool decision per turn. Unset means no router call |
| `PORTAL_ROUTER_PROVIDER` | `kev` | `kev` or `clm`; CLM requests prefix each tool description with its name because CLM embeds description text rather than option keys. The default model is `kev-latest` or `clm-latest` respectively |
| `PORTAL_ROUTER_MODE` | `shadow` | `shadow` records the router's pick beside the first tool the agent chose without changing the turn. `active` waits for the router before the first agent call: `none` gives the agent no tools for the turn; a tool name offers and requires only that tool on the first call, then restores the normal tool list. If the router is unavailable or returns an unknown tool, the existing agent behavior applies. Router events record the mode and whether the pick was applied |
| `PORTAL_ROUTER_SHADOW_URL` / `PORTAL_ROUTER_SHADOW_MODEL` / `PORTAL_ROUTER_SHADOW_PROVIDER` | unset / provider default / `kev` | A second System One router asked on the same turns and only recorded (its own `router` event, `mode: shadow`, never applied). Set the shadow provider to `clm` to compare a CLM checkpoint beside the serving Kev model |
| `PORTAL_PROJECT_INSTRUCTIONS_MAX_CHARS` | `20000` | Cap on the `AGENTS.md` (else `CLAUDE.md`, following a one-line `@file` include) a bridge reads from its folder on connect and portal puts in the system prompt while that bridge is connected |
| `PORTAL_TOOL_DELTA_EVERY` | `0.15` | Seconds between `tool_delta` frames while a tool call's arguments stream in; first fragment and completed document always go |
| `PORTAL_AGENT_RETRIES` / `PORTAL_AGENT_RETRY_DELAY` | `2` / `0.8` | Retries, and their growing pause, for a call that fails transiently |
| `PORTAL_AGENT_WARMUP_WAIT` / `PORTAL_AGENT_WARMUP_POLL` | `180` / `5` | How long a turn waits out an upstream that is still loading its models, and how often it re-asks while it does |
| `PORTAL_VOICES_TTL` | `300` | Seconds the audio upstream's reply-voice listing is cached; a failed listing is cached for at most 30 |
| `PORTAL_SPEACHES_URL` / `PORTAL_STT_MODEL` | unset / `deepdml/faster-whisper-large-v3-turbo-ct2` | Client defaults handed to the browser via `/portal-defaults.js` |
| `PORTAL_TLS_INSECURE` | unset | `1` skips certificate verification on both upstreams |
| `PORTAL_ALLOWED_ORIGINS` | unset | Extra browser origins that may open a WebSocket. An `Origin` matching the request's own `Host` is always allowed, and a handshake with no `Origin` (any non-browser client) is never checked |
| `PORTAL_ADMIN_TOKEN` | unset | Required on `?intent=admin` once set. Set it whenever a reverse proxy fronts the port: the lane's other gate is a loopback peer check, and a same-host proxy makes every remote peer loopback |
| `PORTAL_DATA_DIR` | unset | Directory for the per-room trajectory store. Unset means no store: the memory tools are not offered and nothing is written to disk |
| `PORTAL_ROOM_TTL` / `PORTAL_ROOM_SWEEP_EVERY` | `3600` / `300` | Seconds a room with no clients, bridge, audio lane or running turn is kept, and how often the sweep runs |
| `PORTAL_CODE_TOKEN` | unset | Switches on the `?intent=code` lane and the model's patch tools, with `PORTAL_DATA_DIR` set. The settings sheet's Code tab needs it to read or change the portal's own files. The patch tools reach the model only in a room whose composer wrench is pressed: four tool schemas on every call is a cost a room opts into |
| `PORTAL_PATCH_MAX_BYTES` | `2097152` | Ceiling on one patch's stored JSON |

`PORTAL_UPSTREAM` has no default on purpose: point it at your own Whisper, or
dictation answers 503. The server says so once at startup.

## NixOS

```nix
{
  imports = [ inputs.portal.nixosModules.default ];

  services.portal = {
    enable = true;
    port = 1799;
    upstreamHosts = [ "llm.example.org" ];
    speachesUrl = "wss://llm.example.org/v1/realtime?intent=transcription";
    stateDir = "portal";                 # /var/lib/portal, for the trajectory store
    adminTokenFile = "/run/secrets/portal-admin";
  };
}
```

The unit runs under `DynamicUser` with the strict-sandbox hardening set: it
needs nothing but outbound HTTPS and a listening socket. `agentKeyFile` and
`adminTokenFile` are `EnvironmentFile`s, so secrets stay out of the store.

`stateDir` is the only way to give the server somewhere to write: under
`ProtectSystem = "strict"` a `PORTAL_DATA_DIR` pointed anywhere else is
read-only, and the store's failure is a logged line rather than a crash --
so a trajectory misconfigured that way looks like a server that simply never
remembers anything.

A reverse proxy in front must pass the original `Host` through
(`proxy_set_header Host $host`), or every browser session looks cross-origin
to the check below. A proxy that cannot be made to do so needs the name it
does send listed in `PORTAL_ALLOWED_ORIGINS`.

## Dictation widget

`static/portal-dictation.js` is a single file with no build step and no deps.
It attaches a mic button to any `<input>`, `<textarea>` or `[contenteditable]`
and streams transcription from an OpenAI-Realtime-compatible endpoint. Text is
inserted at the caret.

```js
import { attachDictation } from './portal-dictation.js';
attachDictation(document.querySelector('textarea'), {
  url: 'wss://speaches.example.org/v1/realtime?intent=transcription',
});
```

`createDictation(options)` is the headless form: audio, WebSocket and callbacks
with no button or toast.

| Option | Meaning |
|--------|---------|
| `url` *(required)*, `apiKey`, `model`, `language` | connection |
| `turnDetection` | `{ threshold, silence_duration_ms, prefix_padding_ms }` |
| `retries` (1), `retryDelay` (400) | retry on busy or transient mic errors |
| `recordAudio` (false) | retain int16 PCM @ 24k, ~2.9 MB/min |
| `wordTimestamps` (false) | rescore each utterance for `{word,start,end}`; needs `recordAudio` and doubles Whisper cost |
| `transcriptionUrl` | batch endpoint; derived from `url` when unset |
| `button` | `true` to render one, an `HTMLElement` to reuse yours, `false` for headless |
| `toast`, `injectStyles`, `messages` | built-in toast, bundled CSS, copy overrides |
| `anchor` | `top-right` (default), `top-left`, `bottom-*`, `inside-*`, `none` |
| `hotkey` | e.g. `Alt+D`, `Space`, `Ctrl+Shift+M` |
| `onState`, `onPartial`, `onFinal`, `onWords`, `onError`, `onPermissionChange` | events |

The controller exposes `start()`, `stop()`, `toggle()`, `detach()`, `state`,
`permission`, `audioContext`, the `get*Pcm/Wav/Words/Segments()` recorders and
`clearRecording()`; `attachDictation` adds `showToast()` / `hideToast()`.
`state` is one of `idle`, `connecting`, `listening`, `speaking`, `committing`,
`paused-no-audio`, `paused-muted`, `error`.

Styling is entirely CSS custom properties -- `--pd-size`, `--pd-bg`, `--pd-fg`,
`--pd-accent`, `--pd-recording-bg`, `--pd-pulse`, `--pd-offset`, `--pd-z`, the
`--pd-toast-*` set -- overridable on any ancestor of `.pd-mic`, or on `:root`
for the default body-level button. The button is targetable as
`.pd-mic[data-state=…][data-recording=true|false]`.

## Several sessions in one room

Open the same room from as many browsers as you like; they share the record
and see each other's turns. The rules that keep that simple:

- Every sent message is echoed to the other tabs as it is recorded, and a tab
  that joins mid-turn gets the record first, then the rest of the turn.
- One tab speaks at a time: the room has one audio lane. A new microphone
  takes it over and the old tab is told so; a tab that only wants replies
  read aloud is told another device is playing them, and shows text instead.
- One console bridge per room; a newer bridge replaces the older one, whose
  calls in flight fail with a reason instead of hanging.
- A tab that stops reading (backgrounded, offline) is dropped after
  `PORTAL_SEND_TIMEOUT` seconds (3) so it never holds the turn for the rest.
- Speaking over a running answer interrupts it the moment your first words
  are recognised (a partial transcript, so a cough does not count): the turn
  is cut at the upstream socket, its bubble closes with what had streamed
  (kept in the record, marked as cut off), queued speech is dropped, and the
  utterance runs next once it completes. Typed messages still queue.

## Console bridge

Run `portal --help` (or `node static/connect.mjs --help` from this directory)
for connection options, agent flags, permission settings, and examples.
`-h` also works. Help exits without connecting or loading the supplied root
or configuration. Invalid options and missing values report a usage error.

`static/connect.mjs` is a client-side tool, not part of the server: run it from
a project directory and the chat agent gains `list_dir` / `read_file` /
`read_bytes` / `grep` against that directory only. Tool calls travel from the
server to your console over the same WebSocket; the server never sees your
filesystem, only tool results.

```sh
node connect.mjs --server ws://127.0.0.1:8080 --room default --root .
```

Reading files is all it does until you say otherwise. Each flag below adds one
group of tools, and nothing outside `--root` is reachable without one:

| Flag | Adds | Reach |
|------|------|-------|
| *(none)* | `list_dir`, `read_file`, `read_bytes`, `grep` | inside `--root` |
| `--write` | `write_file`, `edit_file` | inside `--root` |
| `--tmux` | `tmux_list`, `tmux_read`, `tmux_run`, `tmux_wait`, `tmux_send` | any tmux pane on the host |
| `--codex` | `codex_list`, `codex_ask` | Codex sessions in tmux on the host |
| `--claude` | `claude_list`, `claude_ask` | other Claude Code sessions on the host |
| `--shell` | `sh_run` | the whole account |
| `--agents <file>` | `agent_run` | the agents that file names |
| `--mcp <spec>` | `mcp_<server>_<tool>` for every tool the server lists | whatever that MCP server reaches |

`--mcp` (repeatable) starts or dials a [Model Context Protocol](https://modelcontextprotocol.io)
server and forwards its tools under their own schemas: `--mcp "unity-explorer-mcp"`
runs a stdio server, `--mcp "https://host/mcp"` speaks streamable HTTP, and
`--mcp "unity=pnpm dlx some-mcp@1.2.3"` names the server explicitly (the name is also
the middle of every tool name). Tool results come back as text; image blocks
are described, not shown.

Everything past `--write` runs outside `--root`, so those calls are *ask-gated*:
the bridge holds the call and asks you, in the terminal it is running in, for up
to 60 seconds. An unanswered ask is denied and the model is told so. Verdicts can
be one-off or remembered -- per tool, or as a command prefix like
`sh_run:git status` -- in `~/.config/portal-bridge/policy.json`, and every call,
approved or not, is appended to `audit.jsonl` beside it.

A remembered prefix covers the same command with more arguments
(`git status --short`) and nothing else: for `sh_run` and `tmux_run` the string
goes to a shell, so a remainder carrying `; & | $ \` ( ) < >` or a newline is a
second command wearing an approved name, and it goes back to you. Deny prefixes
are not narrowed that way -- there, matching more is the point.

With `--tmux`, the pane tools shell out to the operator's `pane` wrapper when
one is on PATH (`pane ls`, `pane read`, `pane run`, `pane wait`), so the bridge
and the human drive panes through the same binary and see the same output;
`--pane <path>` or `PORTAL_PANE` names it explicitly, `--no-pane` keeps the
built-in tmux calls. `tmux_send` is always raw `tmux send-keys`: a bare key name
like `C-c` is the one thing `pane` cannot type.

On a TTY the bridge draws a terminal UI for that queue: pending asks, a live
activity feed, and an editor for the policy. `--daemon` (assumed when stdout is
not a TTY) is the unattended form -- nothing is ever asked, calls resolve from
the policy file alone, and anything not pre-allowed is refused. There the OS is
the real boundary: run the daemon as a restricted account and a room gets
exactly that account's reach.

```sh
# read the project, drive the panes, talk to the sessions -- each call asked for
node connect.mjs --server wss://portal.example --room r-Vv7q --root . \
  --tmux --claude
```

Every path is resolved against the deepest existing ancestor and rejected unless
it lands under `--root`, so neither `..` nor a symlinked directory escapes it.
A *broken* symlink is resolved by hand and checked the same way: `stat` cannot
see one, so it would otherwise slip past the walk and a write would follow it
out of the root anyway.

Alongside `read_file`, `read_bytes` returns a file's raw bytes as
`{"b64", "mime", "size"}` (4MB cap, refused rather than truncated), so images
survive the trip -- that is what the MCP shim turns into inline screenshots.

## Reaching Codex sessions

Add `--codex` to enable `codex_list` and `codex_ask`. It can be used on its
own or together with `--claude`. The connection sheet offers **Find Codex
sessions** and **Message a Codex session** when those tools are connected.

Discovery recognizes the Codex composer and model/context footer even behind
SSH or a sandbox. Messaging uses bracketed paste and waits for the reply;
busy panes, approval dialogs, and existing drafts are refused. Unknown screen
layouts are refused too. Replies contain visible terminal output only, so ask
for short answers. Both tools use the bridge's console permission policy.

## Reaching other Claude Code sessions

In the main page, open the folder button to **Connect a folder or agents**.
The sheet shows a command for the current room; run it from
`static/` on the machine hosting your tmux sessions:

```sh
node connect.mjs --server wss://portal.example.org --room YOUR_PRIVATE_ROOM --root . --tmux --claude --codex
```

Keep the bridge running and approve tool requests in its terminal. Once
connected, **Summarize pane activity**, **Find Claude sessions**, and
**Message a Claude session** prepare editable messages to review and send.
The summary reads visible output from any pane, including Codex or remote
agents; Claude messaging uses `claude_ask` and refuses busy sessions. Output
that has scrolled away is unavailable. Add `--agents /path/to/agents.json`
to connect a named command-line agent instead.

`--claude` adds two tools that treat the Claude Code sessions already running on
the bridge host as peers you can talk to:

| Tool | What |
|------|------|
| `claude_list` | Every pane running Claude Code: id, state (`idle`, `busy`, `prompt`), working directory |
| `claude_ask` | Send a prompt to an idle one and wait for its answer |

```
0:1.1           idle    /srv/app                    [ssh]
0:3.2           busy    /home/you/colmena           [claude-native]
portal-e2e:1.1  idle    /home/you/notes             [fish]
```

Panes are classified by what is on their screen, not by their process name --
a session reached over `ssh`, or running inside a sandbox, shows up as `ssh` or
`bwrap` and would be invisible to a process-name check. The signature is the
live input box, so a shell that merely *printed* the words "esc to interrupt"
is not mistaken for a session.

`claude_ask` refuses a pane that is not idle rather than typing into it: `busy`
means someone else's turn is running, and `prompt` means the session is blocked
on its own permission dialog (or the trust-this-folder gate), where the
keystrokes would answer that dialog instead. Use `tmux_send` deliberately for
those. The prompt is delivered as a bracketed paste, so a multi-line one arrives
as a single turn rather than submitting at the first newline.

The catch worth knowing before you rely on it: **Claude Code draws on the
terminal's alternate screen, so a pane running one has no tmux scrollback at
all.** The reply can only ever be what is still on screen when the turn ends. An
answer longer than the pane is tall has genuinely scrolled out of reach, and
`claude_ask` says so instead of returning a silent fragment -- ask for short
answers, or give the pane more rows.

## MCP shim: the bridge as Claude Code tools

`portal_mcp.py` joins a room's tools lane (`?intent=tools`) and re-exposes
whatever the console bridge advertises as MCP tools over stdio. The point is
reach without sync: the bridge dials *out* to portal from the machine holding
the files, so an agent anywhere portal is reachable reads them live -- no
inbound port on that machine, no rsync, no copies. A `read_bytes` result
carrying an image comes back as an MCP image content block: the screenshot
lands straight in the model's context.

```sh
# on the machine with the files (dials out; read-only by default)
node connect.mjs --server wss://portal.example --room r-Vv7q --root ~/Documents/walk-and-talk
# -- or, for recgo recordings, skip the bridge process entirely: recgo-tab
#    --portal speaks this protocol itself and serves the output root while
#    it records

# wherever Claude Code runs
claude mcp add portal -- portal-mcp --server wss://portal.example --room r-Vv7q
```

The lane grants nothing a chat client in the same room could not already
obtain by instructing the room's agent: only advertised tools are callable,
and exec tools (`sh_run`, `tmux_*`, `claude_*`, `agent_run`) still stop at the
bridge's own ask gate on the bridge machine. But a room name is still the only
credential -- use unguessable ones, and keep portal off the open internet
(see the security model below).

The lane protocol is three frames: a `{"t": "tools"}` snapshot on connect
(and on request), `{"t": "call", "id", "name", "input"}` in, and
`{"t": "result", "id", "content", "is_error"}` out, ids chosen by the
caller. The shim reconnects with backoff and reports a portal restart as
failed calls plus a `tools/list_changed` notification, never as a dead
server.

## Agent turns

The system prompt is assembled for every turn out of the room's state, because
a model told only that it *may* have file tools answers "what is in this
folder?" with an invented listing under an invented path. With a bridge
attached the prompt names the root and the tools it exposes, and rules out the
three failures that follow from not knowing them: describing a file that no
tool call returned, calling something absent without having searched, and
stopping at "that isn't in this repo" after reading one file. With no bridge it
says plainly that there is no file access, so the answer is "no folder is
attached" rather than a guess.

The folder prompt encourages multiple independent tool calls in one response,
such as searches for different terms or reads of known files. This saves model
round trips; tool execution remains sequential. Calls that depend on earlier
results, and state-changing actions, stay in separate rounds.

Each assistant bubble shows the upstream's input, output and cached token
counts for the model call that produced it, including after reconnecting.
Several bubbles from one call share those counts; they are not separate costs.
When the upstream supplies no usage, the bubble says so. The context chip
shows the current token count, and its details name the auto-compress threshold
separately from the model's context capacity.

Settings → Voice puts the voice and speed selectors first. If this server has
no audio upstream, the controls remain visible but disabled with an explanation.

A turn that spends its `PORTAL_AGENT_TOOL_STEPS` rounds does not end there: the
last call goes out without tools, so eight rounds of reading come back as an
answer that says what it did not get to, rather than `(stopped)`.

Reasoning reaches the page on its own frame, `think_delta`, keyed on the block
it belongs to so two thoughts in one turn stay two thoughts. The page folds
them behind one button above the answer -- pressed, it shows what the model
worked through between its tool calls and before it replied. It is never queued
for the speaker. Each turn's thought is kept on its own history entry as
portal-local state, so a client joining later sees the same folds, but only the
current turn's thinking blocks ever go back upstream: finished turns are sent
without them, where the next request would be billed for them and some servers
reject them outright.

Pictures follow the same rule. A capture rides the message it was attached to,
and a shared screen sends one frame with each message -- typed or spoken, and
only when the screen changed materially since the last frame sent, judged by a
coarse pixel probe in the browser. On the wire only the newest four picture
messages keep their images; older ones go out as their text alone, so a
conversation held over a shared screen does not grow by a screenshot per turn.
A spoken question is a turn the server starts from the audio lane, where the
browser's pending captures are invisible, so the page ships them ahead on the
chat lane as a `park` frame the moment speech starts, and the server folds them
into whichever turn comes next.

What that costs, and how it is asked for, differs by backend. An Anthropic host
is asked only when thinking is on, and then with `display: summarized` -- the
current models default to omitting the text, so a request without it streams
thinking blocks that are empty. Asking also drops the opening forced tool call
of a folder turn, since `tool_choice: any` is refused while thinking is on. An
OpenAI-shaped reasoning model sends `reasoning_content` unasked; portal points
at arbitrary servers, so nothing is requested of them -- what arrives is shown.

A model server that is *starting* is not one that failed, and the difference is
the whole experience of a turn sent during a boot. speaches-plus binds its
socket before it loads and answers `503 model_load_in_progress` until the
weights are in; the vhost in front of it turns a refused connection into `503
upstream_warming`. Portal reads either as "wait", not "retry": the turn sits on
its own `PORTAL_AGENT_WARMUP_WAIT` budget rather than spending the retries that
belong to a reply which died mid-sentence, and sends `chat_warming` each time
it re-asks, so the page says the model server is starting instead of showing an
empty turn that never moves.

Model servers fail mid-sentence -- a draft model that runs out of GPU memory, a
proxy that falls over, a socket that drops. Portal retries those calls and
sends `chat_retry`, which tells the page to discard the half sentence already
streamed and drop what is queued for the speaker, so a retry does not read as
the model saying everything twice. What survives all the attempts reaches the
reader as a sentence, with the upstream's own words in parentheses, instead of
a raw `litellm.MidStreamFallbackError` traceback.

### Sub-agents

In a voice-lane turn with something to delegate to -- a bridge with file
tools, the web tools, or the code lane -- the model also gets `spawn_agents`:
up to `PORTAL_SUBAGENTS_MAX` briefs run at once, each as its own agent loop
with a fresh history, `PORTAL_SUBAGENT_STEPS` tool rounds and only the room's
read-only tools (`list_dir`/`read_file`/`read_bytes`/`grep`, `fetch_url`/
`web_search`, `code_search`/`code_read`). A child cannot `say`, write, remember
or spawn; its calls show in the room's tool fold under its label, and its last
text comes back as one `## label` section of the parent's tool result. A brief
must be self-contained, since a child sees none of the conversation.

### Calls leaked as text still run

Some upstreams answer a tool round with the call written into the text as
`<tool_call>{...}` markup instead of a structured call, often unterminated
and repeated. Portal recovers such envelopes for its own tools (voice,
memory, code, web, sub-agents) and runs them under the usual validation;
bridge tools are never run from text, since they touch the user's machine.
A call whose *name* is itself an envelope, another upstream parser slip, is
taken apart the same way.

### Rejected calls cost one round, not the turn

Every tool call is checked against the offered schema before anything runs:
an undeclared argument (`read_file` with an invented `start_line`), a missing
required one, a wrong type or an unoffered tool comes back as an error result
naming the declared shape, and nothing reaches the bridge. The model sees that
error on its very next call only. Once it has answered, a round that was
nothing but rejected calls (or leaked `<tool_call>` markup, which plain chat
now retries twice like a voice turn) is marked `void` in the room's history:
the reader still sees it, `wire_history` never sends it upstream again, and
a mixed round keeps its good results while the rejections shrink to a stub.

## Patches: the portal changing itself

Ask the assistant for a feature in the app it is running in and it can file
one, as a *patch*: a named change kept under `PORTAL_DATA_DIR/patches`, carrying
whole replacement copies of any of the portal's own text files -- the four
Python modules, or anything under `static/` -- and/or a piece of client
JavaScript. The model locates relevant source with `code_search`, reads it
with `code_read`, files the change with `patch_propose`, and tells the user where to look; it can never switch a
patch on. That is done in Settings > Code, which opens the `?intent=code` lane
with `PORTAL_CODE_TOKEN`: every patch is listed with its diff against the store
copy, toggled, edited or deleted, and any served file can be opened, edited and
saved as a new patch by hand.

`code_search` accepts a literal string or several strings in `queries` (matching
any, case-insensitively), an optional exact `path`, and surrounding `context`
lines. It searches the served code, including enabled patches, and returns
line numbers with overlapping context merged. Results are bounded to 40
matching lines by default and 20000 characters; a truncated search asks for
a narrower query. The agent is instructed to search first and read the
relevant sections, batching independent calls in one round. `code_read`
lists line and character counts when no path is given; with a path, omitting
`lines` reads up to 60000 characters, with an explicit continuation line if
truncated. `end` is an inclusive last line and can be used instead of the
`lines` count. There is no 200-line read limit.

Use `code_search` with `definitions: true` to search function/class names
without callers or documentation. `queries: ""` lists names in a selected
file. Results give read ranges: exact for Python, approximate navigation
hints for JavaScript. Repeated unchanged reads are suppressed, and the read
tool pauses for one round so the agent can edit or search elsewhere.

The editing harness uses [hashline addresses](https://stencil.so/blog/the-harness-problem):
reads and searches return `LINE:HASH|source` lines and a file `revision`.
Portal retains the revision and hashes of the lines actually shown during
that turn. The model supplies a flat edit; for `2:edc|  return false;`:

```json
{"path": "static/app.js", "start": 2, "text": "  return true;"}
```

`start` and optional inclusive `end` are line numbers. Portal fills the saved
revision and anchors, plus a patch name/title shared by calls in that turn.
Unread or clipped lines cannot become numeric edit targets. New reads at a
changed revision invalidate earlier anchors. A concurrent change rejects the
proposal and asks the model to read again; full revisions protect range
interiors and short-hash collisions. Snapshots never cross turns or rooms.

`replace` is the default; empty `text` deletes. `insert_before` and
`insert_after` insert at `start` and do not take `end`. Empty files expose
line 0 for insertion. A second proposal for the same file replaces its earlier
proposal; combine that file's edits into one range. Existing clients can still
use explicit `revision`/`LINE:HASH` batches or exact-string `edits`. Agent
proposals must parse their Python and JavaScript before being saved, and stay
disabled. The packaged server includes Node.js for syntax checking; direct
Python runs can set `PORTAL_NODE` or put `node` on `PATH`.

For hosts listed in `PORTAL_SPEACHES_HOSTS` (speaches-plus gateways; the
module's `speachesHosts`), code work switches after the first code tool to a
focused JSON action loop that bypasses the gateway's native tool parser.
It retains the system instructions and translates actions into the same
validated dispatcher. A schema constrains action fields, and this gateway
profile explicitly enables reasoning before the JSON output. Other hosts keep native tools. Set
`PORTAL_CODE_PROTOCOL=json` or `tools` to override the default `auto` profile.
Only offered code tools and a finish action are available in this loop. Each
decision receives a readable context packet with the original instructions,
tool evidence, a source-derived browser function index, and the user request.
Source newlines and image parts are preserved. This flat transport uses `|`
between literal search alternatives and supports insertion actions. Native
`code_search` strings keep their literal semantics.

For OpenAI-compatible hosts that emit a complete code-tool call as text,
Portal accepts only a whole JSON `<tool_call>` envelope naming an offered
code tool. It does not repair JSON, extract calls from prose, or recover
bridge/voice tools this way. Recovered calls use the same validators. Empty
or malformed responses get two bounded recovery attempts.

Run the live acceptance suite explicitly (requires network access):

```sh
nix develop --command python3 tests/live_code.py --host llm.example.org --out /tmp/portal-live-run
```

It tests four isolated cases against `--host` (`llm-default`; add `--speaches`
for a speaches-plus gateway): composer
whitespace and attachments, activity summaries, rate clamping, and stale-edit
recovery. It uses the actual agent/WebSocket loop and real LLM responses;
only audio is simulated. Each baseline must fail, and proposals must parse
and pass behavior checks. Requests, SSE, diffs and results remain in the output
directory. No patches are activated. Add `--case` or `--model` to select a
single case or another model.

What switching on does depends on what the patch carries. A `static/` file is
served patched from the next request. Client JavaScript is a function body run
with a `portal` object (`$`, `state`, `cfg`, `render()`, `add()`, `send()`,
`on('frame', fn)`) and returns a function that undoes it; enabled patches ship
with the page through `/patches.js`, and a `patch` frame moves one live in
every open tab, applied or undone without a reload. A module needs a restart --
the Code tab offers one -- and the store copy of `server.py` then writes every
module to `PORTAL_DATA_DIR/live`, patched copies over store copies, and execs
itself from there under a boot mark naming the patches. The mark is removed once
the server is up; a launch that never got there leaves it, and the next launch
switches those patches off and boots the store copy, so a broken `server.py`
costs one restart, not a crash loop. Each copy also records the hash of the
store file it was written against: after a deploy that moved the file, the copy
shows as *stale* and is not applied until someone re-bases it.

A patch that boots but breaks the page has a way back: `/safe-mode` sets a
cookie under which that browser is served store copies of every static file and
an empty patch list, with a banner offering `/safe-mode/off`. The server and
every other browser keep the patches; the point is only that the Code tab is
always reachable to switch the culprit off. A module patch that boots but
misbehaves is switched off there too, followed by a restart; only one that
breaks the code lane itself needs the host -- remove its file under
`PORTAL_DATA_DIR/patches` and restart the service.

## Writing

One voice across the page, the prompts and this document: a good colleague's
notes. The rules, so that patches and future sessions keep to it:

- The answer first, then only what it needs. No greetings, praise, apologies
  or exclamation marks anywhere: not in the page, not in the model's replies.
- Second person, present tense, plain words over jargon. No contractions.
- Section labels in the settings sheet are lowercase (`skills`, `presets`);
  control labels are sentence case (`Reply voice`). Every control gets one
  explanatory paragraph under it, in full sentences, saying what it does and
  what changing it costs.
- An error names what did not happen and, when there is one, the way out:
  "Not connected -- your message was not sent", with a retry beside it.
- Asides use `--`; the docs are kept ASCII.
- Empty states are a short fact ("None yet."), never a prompt to act.
- The model is told the same register (`AGENT_SYSTEM`): answer first, say
  what was done, what was not and what is uncertain. In voice mode it says
  one line before anything that takes a while, works in silence, then says
  one line with the result (`META_BRIEF`).
- Commit subjects read `portal: what changed`, lowercase; the body says why,
  in prose.

## Security model

Portal has **no authentication**. Chat rooms are created on demand by name, so
anyone who can reach the port and uses the same `?room=` joins the same
conversation -- and if a console bridge is attached to that room, they can drive
whatever it advertises, directly so via the `?intent=tools` lane, no LLM in
between. Put it behind a reverse proxy that authenticates, bind it to a private
interface, or use unguessable room names; do not expose it to the open internet
as-is.

The code lane is the one place that trust is not enough on its own: a patched
`server.py` runs with the service's own environment, keys and bridge access.
The lane and the model's patch tools exist only with `PORTAL_CODE_TOKEN` set,
the token rides the `?intent=code` handshake and is compared in constant time,
and the model's proposals are stored switched off -- a person with the token
enables them.

"Anyone who can reach the port" includes a web page the reader merely visits:
the same-origin policy does not apply to WebSockets, so without a check any
site could open a socket to a portal on the reader's own machine or LAN and
drive it under the bridge's default room name. A handshake carrying an
`Origin` is therefore refused unless that origin matches the request's own
`Host` or appears in `PORTAL_ALLOWED_ORIGINS`. A handshake with no `Origin` is
not a browser -- `connect.mjs`, `portal_mcp.py` and `tui.py` send none -- and
is left alone, since a header only browsers are obliged to send cannot gate
anything else.

The `?intent=admin` observation lane mirrors every room's traffic, so it is
gated twice: the peer must be loopback, and it must present
`PORTAL_ADMIN_TOKEN` when one is configured. The peer check alone is not a
boundary behind a reverse proxy -- a proxy terminating TLS on the same machine
makes every remote connection loopback -- which is why a proxied deployment
must set the token. The server says so at startup when it is missing.

How much a guessed room name is worth depends on which bridge flags are set. A
read-only bridge leaks one directory. A `--shell` or `--claude` bridge hands out
the account itself -- the ask gate is the backstop for that, and `--daemon`
takes the gate away, so an unattended bridge should run as an account you would
be willing to lose.

The server speaks plain HTTP and expects TLS to be terminated in front of it.
It verifies certificates on both upstreams by default; `PORTAL_TLS_INSECURE=1`
turns that off for internally-issued or self-signed certificates.

An agent key set through the UI settings panel lives only in that page's memory
and is sent to the server for that WebSocket session. It is not written to
`localStorage`; startup removes keys left there by older versions. Each socket's
model configuration is isolated from the rest of the room, and custom hosts
must be named in `PORTAL_AGENT_ALLOWED_HOSTS`. `/portal-defaults.js` and the
`config_ok` message report only *whether* a key is configured, never its value.

## License

AGPL-3.0-only. See [LICENSE](LICENSE).
