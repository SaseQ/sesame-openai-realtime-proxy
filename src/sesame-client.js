const { EventEmitter } = require("events");
const https = require("https");
const { WebSocket } = require("ws");
const { randomUUID } = require("crypto");
const log = require("./logger");
const DEFAULT_FIREBASE_API_KEY = "AIzaSyDtC7Uwb5pGAsdmrH2T4Gqdk5Mga07jYPM";

class SesameClient extends EventEmitter {
  constructor(options) {
    super();
    this.idToken = options.idToken;
    this.character = options.character || "Miles";
    this.clientName = options.clientName || "Consumer-Web-App";
    this.origin = options.origin || "https://app.sesame.com";
    this.userAgent = options.userAgent;
    this.timezone = options.timezone || "Europe/Warsaw";
    this.clientSampleRate = normalizeClientSampleRate(options.clientSampleRate);

    this.socket = null;
    this.sessionId = null;
    this.callId = null;
    this.serverSampleRate = 24000;
    this.audioCodec = "none";

    this.pendingCallReconnect = false;
    this.firstAudioReceived = false;

    this.pingInterval = null;
    this.lastPingAt = 0;

    this._connectPromise = null;
    this._connectResolve = null;
    this._connectReject = null;
  }

  async connect() {
    if (!this.idToken) {
      throw new Error("Sesame id_token is required");
    }

    if (this.isReady()) {
      return;
    }

    if (this._connectPromise) {
      return this._connectPromise;
    }

    this._connectPromise = new Promise((resolve, reject) => {
      this._connectResolve = resolve;
      this._connectReject = reject;

      const wsUrl = new URL("wss://sesameai.app/agent-service-0/v1/connect");
      wsUrl.searchParams.set("id_token", this.idToken);
      wsUrl.searchParams.set("client_name", this.clientName);
      wsUrl.searchParams.set("character", this.character);
      wsUrl.searchParams.set("usercontext", JSON.stringify({ timezone: this.timezone }));

      this.socket = new WebSocket(wsUrl.toString(), {
        headers: {
          Origin: this.origin,
          "User-Agent": this.userAgent,
        },
      });

      const connectTimeout = setTimeout(() => {
        if (!this.isReady()) {
          this._failConnect(new Error("Timed out while connecting to Sesame websocket"));
          this.close();
        }
      }, 12000);

      this.socket.on("open", () => {
        log.debug("Connected TCP websocket to Sesame");
        this._startPingLoop();
      });

      this.socket.on("message", (raw) => {
        this._handleMessage(raw.toString("utf8"));
      });

      this.socket.on("error", (error) => {
        clearTimeout(connectTimeout);
        this._failConnect(error);
        this._connectPromise = null;
        this.emit("error", error);
      });

      this.socket.on("close", (code, reasonBuffer) => {
        clearTimeout(connectTimeout);
        const reason = Buffer.isBuffer(reasonBuffer)
          ? reasonBuffer.toString("utf8")
          : String(reasonBuffer || "");
        this._stopPingLoop();
        this.callId = null;

        if (this._connectReject) {
          this._failConnect(new Error(`Sesame websocket closed during connect (${code})`));
        }

        this._connectPromise = null;
        this.emit("closed", { code, reason });
      });
    });

    return this._connectPromise;
  }

  isReady() {
    return Boolean(
      this.socket &&
        this.socket.readyState === WebSocket.OPEN &&
        this.sessionId &&
        this.callId,
    );
  }

  sendAudioBase64(audioBase64) {
    if (!audioBase64 || typeof audioBase64 !== "string") {
      return;
    }

    this._sendWithPing({
      type: "audio",
      session_id: this.sessionId,
      call_id: this.callId,
      content: {
        audio_data: audioBase64,
      },
    });
  }

  reconnectCall() {
    this.pendingCallReconnect = true;

    if (this.callId) {
      this._send({
        type: "call_disconnect",
        session_id: this.sessionId,
        call_id: this.callId,
        request_id: randomUUID(),
        content: {
          reason: "user_request",
        },
      });
      return;
    }

    if (this.sessionId) {
      this.pendingCallReconnect = false;
      this._sendCallConnect();
    }
  }

  setClientSampleRate(sampleRate) {
    const normalizedRate = normalizeClientSampleRate(sampleRate);
    this.clientSampleRate = normalizedRate;
    return this.clientSampleRate;
  }

  createSilenceAudioBase64(durationMs = 220) {
    const safeDurationMs = Number(durationMs);
    if (!Number.isFinite(safeDurationMs) || safeDurationMs <= 0) {
      return "";
    }

    const sampleCount = Math.max(1, Math.round((this.clientSampleRate * safeDurationMs) / 1000));
    const silenceBytes = Buffer.alloc(sampleCount * 2);
    return silenceBytes.toString("base64");
  }

  close() {
    this._stopPingLoop();
    if (this.socket) {
      try {
        this.socket.close();
      } catch (_err) {
        // no-op
      }
      this.socket = null;
    }
    this.sessionId = null;
    this.callId = null;
  }

  _handleMessage(rawMessage) {
    let data;
    try {
      data = JSON.parse(rawMessage);
    } catch (_err) {
      log.warn("Sesame sent non-JSON message");
      return;
    }

    const type = data.type;
    if (type === "initialize") {
      this.sessionId = data.session_id;
      this._sendClientLocationState();
      this._sendCallConnect();
      return;
    }

    if (type === "call_connect_response") {
      this.sessionId = data.session_id;
      this.callId = data.call_id;

      const content = data.content || {};
      this.serverSampleRate = content.sample_rate || this.serverSampleRate;
      this.audioCodec = content.audio_codec || this.audioCodec;

      this._resolveConnect();
      this.emit("ready", {
        sessionId: this.sessionId,
        callId: this.callId,
        sampleRate: this.serverSampleRate,
        audioCodec: this.audioCodec,
      });
      return;
    }

    if (type === "audio") {
      const audioBase64 = data?.content?.audio_data;
      if (audioBase64) {
        if (!this.firstAudioReceived) {
          this.firstAudioReceived = true;
          const warmupChunk = "A".repeat(1707) + "=";
          this.sendAudioBase64(warmupChunk);
          this.sendAudioBase64(warmupChunk);
        }
        this.emit("audio", audioBase64);
      }
      return;
    }

    if (type === "call_disconnect_response") {
      this.callId = null;
      this.emit("call_disconnected", data);
      if (this.pendingCallReconnect) {
        this.pendingCallReconnect = false;
        this._sendCallConnect();
      }
      return;
    }

    if (type === "error") {
      const error = new Error(data?.content?.message || "Sesame websocket error");
      error.payload = data;
      this.emit("error", error);
      return;
    }

    if (type === "ping_response") {
      return;
    }

    log.debug("Unhandled Sesame message", { type });
  }

  _sendClientLocationState() {
    if (!this.sessionId) {
      return;
    }

    this._send({
      type: "client_location_state",
      session_id: this.sessionId,
      call_id: null,
      content: {
        latitude: 0,
        longitude: 0,
        address: "",
        timezone: this.timezone,
      },
    });
  }

  _sendCallConnect() {
    if (!this.sessionId) {
      return;
    }

    this._send({
      type: "call_connect",
      session_id: this.sessionId,
      call_id: null,
      request_id: randomUUID(),
      content: {
        sample_rate: this.clientSampleRate,
        audio_codec: "none",
        reconnect: false,
        is_private: false,
        client_name: this.clientName,
        client_metadata: {
          language: "en-US",
          user_agent: this.userAgent,
          mobile_browser: false,
          media_devices: [
            {
              deviceId: "default",
              kind: "audioinput",
              label: "Default - Microphone",
              groupId: "default",
            },
            {
              deviceId: "default",
              kind: "audiooutput",
              label: "Default - Speaker",
              groupId: "default",
            },
          ],
        },
        settings: {
          character: this.character,
        },
      },
    });
  }

  _sendPing() {
    if (!this.sessionId) {
      return;
    }

    this.lastPingAt = Date.now();
    this._send({
      type: "ping",
      session_id: this.sessionId,
      call_id: this.callId,
      request_id: randomUUID(),
      content: "ping",
    });
  }

  _sendWithPing(message) {
    if (this.callId && Date.now() - this.lastPingAt > 1500) {
      this._sendPing();
    }
    this._send(message);
  }

  _send(message) {
    if (!this.socket || this.socket.readyState !== WebSocket.OPEN) {
      return;
    }

    try {
      this.socket.send(JSON.stringify(message));
    } catch (error) {
      this.emit("error", error);
    }
  }

  _startPingLoop() {
    this._stopPingLoop();
    this.pingInterval = setInterval(() => {
      if (this.sessionId && this.socket && this.socket.readyState === WebSocket.OPEN) {
        this._sendPing();
      }
    }, 8000);
  }

  _stopPingLoop() {
    if (this.pingInterval) {
      clearInterval(this.pingInterval);
      this.pingInterval = null;
    }
  }

  _resolveConnect() {
    if (this._connectResolve) {
      this._connectResolve();
      this._connectResolve = null;
      this._connectReject = null;
    }
  }

  _failConnect(error) {
    if (this._connectReject) {
      this._connectReject(error);
      this._connectResolve = null;
      this._connectReject = null;
    }
  }
}

function normalizeClientSampleRate(sampleRate) {
  const parsed = Number(sampleRate);
  if (!Number.isFinite(parsed)) {
    return 16000;
  }

  const integerRate = Math.trunc(parsed);
  if (integerRate < 8000 || integerRate > 96000) {
    return 16000;
  }

  return integerRate;
}

async function ensureExternalUser({ idToken, clientName }) {
  if (!idToken) {
    throw new Error("Cannot ensure external user without id token");
  }

  const response = await httpJsonRequest({
    method: "PUT",
    url: "https://sesameai.app/api/external/user",
    headers: {
      Authorization: `Bearer ${idToken}`,
      "Client-Name": clientName,
      "Content-Type": "application/json",
    },
    body: "{}",
  });
  return response;
}

async function createAnonymousIdToken(apiKey = DEFAULT_FIREBASE_API_KEY) {
  if (!apiKey) {
    throw new Error("Missing Firebase API key for anonymous auth");
  }

  const response = await httpJsonRequest({
    method: "POST",
    url: `https://identitytoolkit.googleapis.com/v1/accounts:signUp?key=${encodeURIComponent(
      apiKey,
    )}`,
    headers: {
      "Content-Type": "application/json",
      Accept: "*/*",
    },
    body: JSON.stringify({
      returnSecureToken: true,
    }),
  });

  const idToken = response?.idToken;
  if (!idToken || typeof idToken !== "string") {
    throw new Error("Anonymous signup did not return idToken");
  }

  return idToken;
}

function httpJsonRequest({ method, url, headers, body }) {
  return new Promise((resolve, reject) => {
    const target = new URL(url);
    const request = https.request(
      {
        protocol: target.protocol,
        hostname: target.hostname,
        port: target.port || 443,
        path: `${target.pathname}${target.search}`,
        method,
        headers,
      },
      (response) => {
        let chunks = "";
        response.setEncoding("utf8");
        response.on("data", (chunk) => {
          chunks += chunk;
        });
        response.on("end", () => {
          const bodyText = chunks || "{}";
          const statusCode = Number(response.statusCode || 0);
          if (statusCode < 200 || statusCode >= 300) {
            reject(
              new Error(
                `Failed request (${statusCode || 500}): ${bodyText}`,
              ),
            );
            return;
          }

          try {
            resolve(JSON.parse(bodyText));
          } catch (_error) {
            resolve({});
          }
        });
      },
    );

    request.on("error", reject);
    request.write(body || "");
    request.end();
  });
}

module.exports = {
  SesameClient,
  ensureExternalUser,
  createAnonymousIdToken,
};
