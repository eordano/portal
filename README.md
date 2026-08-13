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
| `static/index.html` | Dictation UI (progressive-refinement transcript) |
| `static/talk.html` | Agent chat UI (`?intent=realtime`), with the dictation widget for voice input |
| `static/voice-agent.html` | Voice-agent UI |
| `static/portal-dictation.js` | Reusable dictation widget, driven by a realtime STT WebSocket |
| `static/connect.mjs` | Console bridge: gives the chat agent confined file tools on *your* machine |
| `default.nix` | Package: `bin/portal-server` + `share/portal` |
| `module.nix` | NixOS module (`services.portal`) |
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

Configuration is entirely environment variables:

| Variable | Default | Meaning |
|----------|---------|---------|
| `PORTAL_HOST` / `PORTAL_PORT` | `0.0.0.0` / `8080` | Listen address |
| `PORTAL_STATIC_DIR` | `./static` | Frontend to serve |
| `PORTAL_UPSTREAM` | unset | Comma-separated STT/LLM hosts, tried in order on 502/503/504. Required for dictation |
| `PORTAL_AGENT_API` | `anthropic` | `openai` (`/v1/chat/completions`) or `anthropic` (`/v1/messages`) |
| `PORTAL_AGENT_HOST` / `PORTAL_AGENT_MODEL` | per-API default | Agent-chat endpoint |
| `PORTAL_AGENT_KEY` | unset | Key for the agent endpoint; unauthenticated in-network endpoints need none |
| `PORTAL_SPEACHES_URL` / `PORTAL_STT_MODEL` | unset / `Systran/faster-whisper-small` | Client defaults handed to the browser via `/portal-defaults.js` |
| `PORTAL_TLS_INSECURE` | unset | `1` skips certificate verification on both upstreams |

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
  };
}
```

The unit runs under `DynamicUser` with the strict-sandbox hardening set: it
needs nothing but outbound HTTPS and a listening socket. `agentKeyFile` is an
`EnvironmentFile`, so keys stay out of the store.

## Console bridge

`static/connect.mjs` is a client-side tool, not part of the server: run it from
a project directory and the chat agent gains `list_dir` / `read_file` / `grep`
(and `write_file` with `--allow-write`) against that directory only. Tool calls
travel from the server to your console over the same WebSocket; the server never
sees your filesystem, only tool results.

```sh
npm i ws
node connect.mjs --server ws://127.0.0.1:8080 --room default --root .
```

Every path is resolved against the deepest existing ancestor and rejected unless
it lands under `--root`, so neither `..` nor a symlinked directory escapes it.

## Security model

Portal has **no authentication**. Chat rooms are created on demand by name, so
anyone who can reach the port and uses the same `?room=` joins the same
conversation -- and if a console bridge is attached to that room, they can drive
its file tools against your `--root`. Put it behind a reverse proxy that
authenticates, bind it to a private interface, or use unguessable room names;
do not expose it to the open internet as-is.

The server speaks plain HTTP and expects TLS to be terminated in front of it.
It verifies certificates on both upstreams by default; `PORTAL_TLS_INSECURE=1`
turns that off for internally-issued or self-signed certificates.

An agent key set through the UI settings panel lives in that browser's
`localStorage` and is sent to the server per session. `/portal-defaults.js` and
the `config_ok` message report only *whether* a key is configured, never its
value.

## License

AGPL-3.0-only. See [LICENSE](LICENSE).
