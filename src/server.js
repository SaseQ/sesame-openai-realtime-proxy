const fs = require("fs");
const path = require("path");
const http = require("http");
const { WebSocketServer, WebSocket } = require("ws");
const { RealtimeSession } = require("./realtime-session");
const { createAnonymousIdToken } = require("./sesame-client");
const log = require("./logger");

loadDotEnv();

const config = {
  host: process.env.HOST || "0.0.0.0",
  port: Number(process.env.PORT || 8080),
  sessionModel: process.env.REALTIME_SESSION_MODEL || "sesame-realtime-v1",
  sesameToken: process.env.SESAME_ID_TOKEN || "",
  sesameAllowAnonymous: parseBool(process.env.SESAME_ALLOW_ANONYMOUS, true),
  sesameFirebaseApiKey: process.env.SESAME_FIREBASE_API_KEY || "",
  sesameCharacter: process.env.SESAME_CHARACTER || "Miles",
  sesameClientName: process.env.SESAME_CLIENT_NAME || "Consumer-Web-App",
  sesameOrigin: process.env.SESAME_ORIGIN || "https://app.sesame.com",
  sesameTimezone: process.env.SESAME_TIMEZONE || "Europe/Warsaw",
  sesameClientSampleRate: Number(process.env.SESAME_CLIENT_SAMPLE_RATE || 16000),
  sesameUserAgent:
    process.env.SESAME_USER_AGENT ||
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/133.0.0.0 Safari/537.36",
  ensureExternalUser: parseBool(process.env.SESAME_ENSURE_EXTERNAL_USER, true),
  assistantAudioIdleMs: Number(process.env.ASSISTANT_AUDIO_IDLE_MS || 900),
  assistantAudioMinRms: Number(process.env.ASSISTANT_AUDIO_MIN_RMS || 3),
  inputCommitSilenceMs: Number(process.env.INPUT_COMMIT_SILENCE_MS || 1200),
  inputCommitSilenceChunkMs: Number(process.env.INPUT_COMMIT_SILENCE_CHUNK_MS || 40),
  responseStartTimeoutMs: Number(process.env.RESPONSE_START_TIMEOUT_MS || 8000),
};

const server = http.createServer((req, res) => {
  res.writeHead(404, { "Content-Type": "application/json" });
  res.end(JSON.stringify({ error: "Not Found" }));
});

const wss = new WebSocketServer({
  noServer: true,
  handleProtocols(protocols) {
    const offered = Array.from(protocols || []);
    if (offered.includes("realtime")) {
      return "realtime";
    }
    return offered[0] || false;
  },
});

server.on("upgrade", (req, socket, head) => {
  const requestUrl = new URL(req.url || "", `http://${req.headers.host || "localhost"}`);

  if (requestUrl.pathname !== "/v1/realtime") {
    socket.write("HTTP/1.1 404 Not Found\r\n\r\n");
    socket.destroy();
    return;
  }

  req._realtimeContext = {
    model: requestUrl.searchParams.get("model") || config.sessionModel,
    clientToken: getClientPresentedToken(req),
  };

  wss.handleUpgrade(req, socket, head, (ws) => {
    wss.emit("connection", ws, req);
  });
});

wss.on("connection", (ws, req) => {
  const context = req._realtimeContext || {};

  (async () => {
    const sesameToken = await resolveSesameToken({
      configuredToken: config.sesameToken,
      clientToken: context.clientToken,
      allowAnonymous: config.sesameAllowAnonymous,
      firebaseApiKey: config.sesameFirebaseApiKey,
    });

    if (!sesameToken) {
      sendWsError(ws, "authentication_error", "missing_sesame_token", "Failed to resolve Sesame token");
      ws.close(1008, "Missing sesame token");
      return;
    }

    if (ws.readyState !== WebSocket.OPEN) {
      return;
    }

    const session = new RealtimeSession({
      clientSocket: ws,
      model: context.model,
      sesameToken,
      character: config.sesameCharacter,
      clientName: config.sesameClientName,
      origin: config.sesameOrigin,
      timezone: config.sesameTimezone,
      clientSampleRate: config.sesameClientSampleRate,
      userAgent: config.sesameUserAgent,
      ensureExternalUserEnabled: config.ensureExternalUser,
      idleMs: config.assistantAudioIdleMs,
      assistantAudioMinRms: config.assistantAudioMinRms,
      commitSilenceMs: config.inputCommitSilenceMs,
      commitSilenceChunkMs: config.inputCommitSilenceChunkMs,
      responseStartTimeoutMs: config.responseStartTimeoutMs,
    });

    await session.start();
  })().catch((error) => {
    log.error("Failed to start realtime session", { message: error.message });
    sendWsError(ws, "server_error", "session_start_failed", error.message);
    ws.close(1011, "Session start failed");
  });
});

server.listen(config.port, config.host, () => {
  log.info("Sesame OpenAI Realtime proxy listening", {
    host: config.host,
    port: config.port,
    path: "/v1/realtime",
  });
});

function getClientPresentedToken(req) {
  return getBearerToken(req.headers.authorization) || getSubprotocolToken(req.headers["sec-websocket-protocol"]);
}

function getBearerToken(authorizationHeader) {
  if (!authorizationHeader || typeof authorizationHeader !== "string") {
    return "";
  }

  const parts = authorizationHeader.trim().split(/\s+/);
  if (parts.length !== 2 || parts[0].toLowerCase() !== "bearer") {
    return "";
  }
  return parts[1];
}

function getSubprotocolToken(rawSubprotocolHeader) {
  if (!rawSubprotocolHeader || typeof rawSubprotocolHeader !== "string") {
    return "";
  }

  const protocols = rawSubprotocolHeader
    .split(",")
    .map((entry) => entry.trim())
    .filter(Boolean);

  for (const protocol of protocols) {
    if (protocol.startsWith("openai-insecure-api-key.")) {
      return protocol.slice("openai-insecure-api-key.".length);
    }
    if (protocol.startsWith("openai-ephemeral-token.")) {
      return protocol.slice("openai-ephemeral-token.".length);
    }
  }

  return "";
}

function parseBool(value, fallback) {
  if (value === undefined || value === null || value === "") {
    return fallback;
  }
  const normalized = String(value).trim().toLowerCase();
  if (["1", "true", "yes", "on"].includes(normalized)) {
    return true;
  }
  if (["0", "false", "no", "off"].includes(normalized)) {
    return false;
  }
  return fallback;
}

async function resolveSesameToken({
  configuredToken,
  clientToken,
  allowAnonymous,
  firebaseApiKey,
}) {
  if (configuredToken) {
    return configuredToken;
  }

  if (clientToken) {
    return clientToken;
  }

  if (!allowAnonymous) {
    return "";
  }

  log.info("No Sesame token provided; creating anonymous token");
  return createAnonymousIdToken(firebaseApiKey || undefined);
}

function sendWsError(ws, errorType, code, message) {
  if (!ws || ws.readyState !== WebSocket.OPEN) {
    return;
  }

  ws.send(
    JSON.stringify({
      event_id: `evt_${Date.now()}`,
      type: "error",
      error: {
        type: errorType,
        code,
        message,
      },
    }),
  );
}

function loadDotEnv() {
  const envPath = path.resolve(process.cwd(), ".env");
  if (!fs.existsSync(envPath)) {
    return;
  }

  const lines = fs.readFileSync(envPath, "utf8").split(/\r?\n/);
  for (const rawLine of lines) {
    const line = rawLine.trim();
    if (!line || line.startsWith("#")) {
      continue;
    }

    const separator = line.indexOf("=");
    if (separator === -1) {
      continue;
    }

    const key = line.slice(0, separator).trim();
    if (!key || process.env[key] !== undefined) {
      continue;
    }

    let value = line.slice(separator + 1).trim();
    if (
      (value.startsWith("\"") && value.endsWith("\"")) ||
      (value.startsWith("'") && value.endsWith("'"))
    ) {
      value = value.slice(1, -1);
    }

    process.env[key] = value;
  }
}
