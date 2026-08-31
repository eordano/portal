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
| `PORTAL_META` | `1` | With a live audio lane the model drives its own turn through `say`/`end_turn` tools; `0` switches the mechanism off |
| `PORTAL_META_STEPS` | `50` | Tool rounds per voice-lane turn; the model is expected to call `end_turn` well before the cap |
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

## Console bridge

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
| `--tmux` | `tmux_list`, `tmux_read`, `tmux_run`, `tmux_send` | any tmux pane on the host |
| `--claude` | `claude_list`, `claude_ask` | other Claude Code sessions on the host |
| `--shell` | `sh_run` | the whole account |
| `--agents <file>` | `agent_run` | the agents that file names |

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

## Reaching other Claude Code sessions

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

A turn that spends its `PORTAL_AGENT_TOOL_STEPS` rounds does not end there: the
last call goes out without tools, so eight rounds of reading come back as an
answer that says what it did not get to, rather than `(stopped)`.

Reasoning reaches the page on its own frame, `think_delta`, keyed on the block
it belongs to so two thoughts in one turn stay two thoughts. The page folds
them behind one button above the answer -- pressed, it shows what the model
worked through between its tool calls and before it replied. It is never queued
for the speaker, and an OpenAI-shaped model's reasoning never re-enters
history, where the next request would be billed for it and some servers reject
it outright.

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

## Security model

Portal has **no authentication**. Chat rooms are created on demand by name, so
anyone who can reach the port and uses the same `?room=` joins the same
conversation -- and if a console bridge is attached to that room, they can drive
whatever it advertises, directly so via the `?intent=tools` lane, no LLM in
between. Put it behind a reverse proxy that authenticates, bind it to a private
interface, or use unguessable room names; do not expose it to the open internet
as-is.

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
