{
  config,
  lib,
  pkgs,
  ...
}:

let
  cfg = config.services.portal;

  optionalEnv = name: value: lib.optionalAttrs (value != null) { ${name} = value; };

  optionalNumEnv = name: value: lib.optionalAttrs (value != null) { ${name} = toString value; };
in
{
  options.services.portal = {
    enable = lib.mkEnableOption "Portal voice-to-text and agent-chat server";

    package = lib.mkOption {
      type = lib.types.package;
      default = pkgs.callPackage ./. { };
      defaultText = lib.literalExpression "pkgs.callPackage ./. { }";
      description = "Package providing bin/portal-server and share/portal.";
    };

    address = lib.mkOption {
      type = lib.types.str;
      default = "127.0.0.1";
      description = "Listen address. Loopback by default; the service is meant to sit behind a same-host TLS proxy.";
    };

    port = lib.mkOption {
      type = lib.types.port;
      default = 8080;
      description = "Listen port.";
    };

    upstreamHosts = lib.mkOption {
      type = lib.types.listOf lib.types.str;
      default = [ ];
      example = [ "llm.example.org" ];
      description = ''
        Hosts serving the OpenAI-compatible /v1/audio/transcriptions and
        /v1/chat/completions endpoints used for dictation. Tried in order,
        the next one taking over when a host answers 502/503/504. Empty
        keeps the server's own default.
      '';
    };

    speachesHosts = lib.mkOption {
      type = lib.types.listOf lib.types.str;
      default = [ ];
      example = [ "llm.example.org" ];
      description = ''
        Agent hosts that are speaches-plus gateways, handed over as
        PORTAL_SPEACHES_HOSTS. On these the code lane defaults to the JSON
        action loop, guided output asks for thinking explicitly, and
        reasoning is kept in history for the llm-default/vision-default
        aliases. Empty treats every host as a plain OpenAI-compatible API.
      '';
    };

    agentApi = lib.mkOption {
      type = lib.types.enum [
        "openai"
        "anthropic"
      ];
      default = "openai";
      description = ''
        Wire format for the agent chat (?intent=realtime). "openai" targets
        /v1/chat/completions, "anthropic" targets /v1/messages. The server's
        own default is "anthropic"; this module defaults to "openai" because
        the deployment it is written for points at an in-network endpoint
        that needs no key.
      '';
    };

    agentHost = lib.mkOption {
      type = lib.types.nullOr lib.types.str;
      default = null;
      description = "Host for the agent-chat LLM. Null falls back to the per-API default.";
    };

    agentAllowedHosts = lib.mkOption {
      type = lib.types.listOf lib.types.str;
      default = [ ];
      example = [ "llm-backup.example.org" ];
      description = ''
        Additional agent hosts that browser sessions may select at runtime.
        The configured agentHost is always allowed. Keeping this empty prevents
        the unauthenticated chat endpoint from being used as an arbitrary HTTPS
        request proxy.
      '';
    };

    agentModel = lib.mkOption {
      type = lib.types.nullOr lib.types.str;
      default = null;
      description = "Model id for the agent-chat LLM. Null falls back to the per-API default.";
    };

    agentKeyFile = lib.mkOption {
      type = lib.types.nullOr lib.types.path;
      default = null;
      description = ''
        EnvironmentFile providing PORTAL_AGENT_KEY=... Only keyed upstreams
        need it; an unauthenticated in-network endpoint does not.
      '';
    };

    stateDir = lib.mkOption {
      type = lib.types.nullOr lib.types.str;
      default = null;
      example = "portal";
      description = ''
        StateDirectory under /var/lib for the per-room trajectory store,
        handed to the server as PORTAL_DATA_DIR. Null leaves the store off,
        which is the server's own default: no directory, no tools, nothing
        written to disk. A path cannot simply be set through `environment`
        instead -- the unit runs with ProtectSystem = "strict" under a
        DynamicUser, so only a StateDirectory is writable.
      '';
    };

    adminTokenFile = lib.mkOption {
      type = lib.types.nullOr lib.types.path;
      default = null;
      description = ''
        EnvironmentFile providing PORTAL_ADMIN_TOKEN=... Required for the
        ?intent=admin observation lane whenever a reverse proxy fronts this
        service: the lane's other gate is a loopback peer check, and a
        same-host proxy makes every remote connection loopback. Without a
        token behind a proxy, the lane mirrors every room's conversation to
        anyone who can reach the vhost.
      '';
    };

    codeTokenFile = lib.mkOption {
      type = lib.types.nullOr lib.types.path;
      default = null;
      description = ''
        EnvironmentFile providing PORTAL_CODE_TOKEN=... Switches on the
        ?intent=code lane and the model's patch tools: with the token, the
        settings sheet reads and edits the portal's own sources as named
        patches kept under stateDir, and the model may propose patches for
        a person to switch on there. Needs stateDir. Unset leaves the
        portal unable to change itself, which is the default.
      '';
    };

    speachesUrl = lib.mkOption {
      type = lib.types.str;
      default = "";
      example = "wss://speaches.example.org/v1/realtime?intent=transcription";
      description = ''
        Realtime transcription WebSocket handed to the browser as a client
        default. Empty leaves voice input off until set in the UI panel.
      '';
    };

    sttModel = lib.mkOption {
      type = lib.types.str;
      default = "deepdml/faster-whisper-large-v3-turbo-ct2";
      description = "Default dictation model offered to the browser.";
    };

    tlsInsecure = lib.mkOption {
      type = lib.types.bool;
      default = false;
      description = ''
        Skip certificate verification on both upstreams. Only for hosts
        whose certificate this machine cannot chain -- an internal CA or a
        self-signed test stub.
      '';
    };

    meta = lib.mkOption {
      type = lib.types.nullOr lib.types.bool;
      default = null;
      description = ''
        Whether a live audio lane runs turns in meta mode, where the model
        drives its own turn through the say/end_turn tools. Null keeps the
        server's default (on).
      '';
    };

    metaSteps = lib.mkOption {
      type = lib.types.nullOr lib.types.ints.positive;
      default = null;
      description = "Tool-step budget of one meta-mode turn. Null keeps the server's default (50).";
    };

    voicesTtl = lib.mkOption {
      type = lib.types.nullOr lib.types.ints.unsigned;
      default = null;
      description = "Seconds a /voices listing stays cached. Null keeps the server's default (300).";
    };

    toolDeltaEvery = lib.mkOption {
      type = lib.types.nullOr lib.types.float;
      default = null;
      description = ''
        Seconds between tool_delta frames while one tool call's arguments
        stream. Null keeps the server's default (0.15).
      '';
    };

    toolHistoryBytes = lib.mkOption {
      type = lib.types.nullOr lib.types.ints.unsigned;
      default = null;
      description = ''
        Byte budget for tool results kept verbatim in a room's history;
        older results collapse once a turn exceeds it. Null keeps the
        server's default (200000).
      '';
    };

    tokencountPackage = lib.mkOption {
      type = lib.types.nullOr lib.types.package;
      default = null;
      description = ''
        The tokencount CLI the server counts context tokens with, handed
        over as PORTAL_TOKENCOUNT. Null leaves the four-characters-a-token
        estimate.
      '';
    };

    environment = lib.mkOption {
      type = lib.types.attrsOf lib.types.str;
      default = { };
      example = {
        PORTAL_AGENT_MAX_TOKENS = "8000";
      };
      description = "Extra environment variables for the server process.";
    };

    openFirewall = lib.mkOption {
      type = lib.types.bool;
      default = false;
      description = "Open the listen port in the firewall.";
    };
  };

  config = lib.mkIf cfg.enable {
    systemd.services.portal = {
      description = "Portal voice-to-text and agent-chat server";
      after = [ "network.target" ];
      wantedBy = [ "multi-user.target" ];

      environment = {
        PORTAL_HOST = cfg.address;
        PORTAL_PORT = toString cfg.port;
        PORTAL_AGENT_API = cfg.agentApi;
        PORTAL_SPEACHES_URL = cfg.speachesUrl;
        PORTAL_STT_MODEL = cfg.sttModel;
        PORTAL_EARLY_SAY = "1";
        PORTAL_SPECULATIVE = "1";
        PORTAL_COMPACT_TOKENS = "400000";
        PORTAL_TOKEN_MODEL = "qwen4";
      }
      // lib.optionalAttrs (cfg.upstreamHosts != [ ]) {
        PORTAL_UPSTREAM = lib.concatStringsSep "," cfg.upstreamHosts;
      }
      // lib.optionalAttrs (cfg.agentAllowedHosts != [ ]) {
        PORTAL_AGENT_ALLOWED_HOSTS = lib.concatStringsSep "," cfg.agentAllowedHosts;
      }
      // lib.optionalAttrs (cfg.speachesHosts != [ ]) {
        PORTAL_SPEACHES_HOSTS = lib.concatStringsSep "," cfg.speachesHosts;
      }
      // lib.optionalAttrs (cfg.stateDir != null) {
        PORTAL_DATA_DIR = "/var/lib/${cfg.stateDir}";
      }
      // lib.optionalAttrs cfg.tlsInsecure { PORTAL_TLS_INSECURE = "1"; }
      // optionalEnv "PORTAL_AGENT_HOST" cfg.agentHost
      // optionalEnv "PORTAL_AGENT_MODEL" cfg.agentModel
      // lib.optionalAttrs (cfg.meta != null) { PORTAL_META = if cfg.meta then "1" else "0"; }
      // optionalNumEnv "PORTAL_META_STEPS" cfg.metaSteps
      // optionalNumEnv "PORTAL_VOICES_TTL" cfg.voicesTtl
      // optionalNumEnv "PORTAL_TOOL_DELTA_EVERY" cfg.toolDeltaEvery
      // optionalNumEnv "PORTAL_TOOL_HISTORY_BYTES" cfg.toolHistoryBytes
      // lib.optionalAttrs (cfg.tokencountPackage != null) {
        PORTAL_TOKENCOUNT = lib.getExe' cfg.tokencountPackage "tokencount";
      }
      // cfg.environment;

      serviceConfig = {
        ExecStart = lib.getExe cfg.package;
        Restart = "on-failure";
        RestartSec = "5s";
        DynamicUser = true;
        EnvironmentFile =
          lib.mkIf (cfg.agentKeyFile != null || cfg.adminTokenFile != null || cfg.codeTokenFile != null)
            (
              lib.optional (cfg.agentKeyFile != null) cfg.agentKeyFile
              ++ lib.optional (cfg.adminTokenFile != null) cfg.adminTokenFile
              ++ lib.optional (cfg.codeTokenFile != null) cfg.codeTokenFile
            );

        NoNewPrivileges = true;
        PrivateTmp = true;
        ProtectSystem = "strict";
        ProtectHome = true;
        PrivateDevices = true;
        ProtectKernelTunables = true;
        ProtectKernelModules = true;
        ProtectControlGroups = true;
        RestrictAddressFamilies = [
          "AF_INET"
          "AF_INET6"
          "AF_UNIX"
        ];
        RestrictNamespaces = true;
        LockPersonality = true;
        RestrictRealtime = true;
      }
      // lib.optionalAttrs (cfg.stateDir != null) {
        StateDirectory = cfg.stateDir;
        StateDirectoryMode = "0700";
      };
    };

    networking.firewall.allowedTCPPorts = lib.mkIf cfg.openFirewall [ cfg.port ];
  };
}
