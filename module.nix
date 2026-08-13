{
  config,
  lib,
  pkgs,
  ...
}:

let
  cfg = config.services.portal;

  optionalEnv = name: value: lib.optionalAttrs (value != null) { ${name} = value; };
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
      default = "0.0.0.0";
      description = "Listen address.";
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

    agentApi = lib.mkOption {
      type = lib.types.enum [
        "openai"
        "anthropic"
      ];
      default = "openai";
      description = ''
        Wire format for the agent chat (?intent=realtime). "openai" targets
        /v1/chat/completions, "anthropic" targets /v1/messages.
      '';
    };

    agentHost = lib.mkOption {
      type = lib.types.nullOr lib.types.str;
      default = null;
      description = "Host for the agent-chat LLM. Null falls back to the per-API default.";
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
      default = "Systran/faster-whisper-small";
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
      }
      // lib.optionalAttrs (cfg.upstreamHosts != [ ]) {
        PORTAL_UPSTREAM = lib.concatStringsSep "," cfg.upstreamHosts;
      }
      // lib.optionalAttrs cfg.tlsInsecure { PORTAL_TLS_INSECURE = "1"; }
      // optionalEnv "PORTAL_AGENT_HOST" cfg.agentHost
      // optionalEnv "PORTAL_AGENT_MODEL" cfg.agentModel
      // cfg.environment;

      serviceConfig = {
        ExecStart = lib.getExe cfg.package;
        Restart = "on-failure";
        RestartSec = "5s";
        DynamicUser = true;
        EnvironmentFile = lib.mkIf (cfg.agentKeyFile != null) cfg.agentKeyFile;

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
      };
    };

    networking.firewall.allowedTCPPorts = lib.mkIf cfg.openFirewall [ cfg.port ];
  };
}
