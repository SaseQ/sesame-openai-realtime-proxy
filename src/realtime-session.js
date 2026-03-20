const { randomUUID } = require("crypto");
const { WebSocket } = require("ws");
const { SesameClient, ensureExternalUser } = require("./sesame-client");
const log = require("./logger");

const DEFAULT_TURN_DETECTION = {
  type: "server_vad",
  threshold: 0.5,
  prefix_padding_ms: 300,
  silence_duration_ms: 200,
};

function createDefaultSession(model) {
  return {
    id: `sess_${randomUUID()}`,
    object: "realtime.session",
    model,
    modalities: ["audio", "text"],
    instructions: "",
    voice: "alloy",
    input_audio_format: "pcm16",
    output_audio_format: "pcm16",
    input_audio_transcription: null,
    turn_detection: { ...DEFAULT_TURN_DETECTION },
    tools: [],
    tool_choice: "auto",
    temperature: 0.8,
    max_response_output_tokens: "inf",
  };
}

function mergeSession(baseSession, patch) {
  const next = { ...baseSession };
  for (const [key, value] of Object.entries(patch || {})) {
    if (value === undefined) {
      continue;
    }
    next[key] = value;
  }
  return next;
}

function toPositiveInteger(value) {
  const parsed = Number(value);
  if (!Number.isFinite(parsed)) {
    return null;
  }

  const integerValue = Math.trunc(parsed);
  if (integerValue <= 0) {
    return null;
  }

  return integerValue;
}

function extractInputAudioRate(sessionPatch) {
  if (!sessionPatch || typeof sessionPatch !== "object") {
    return null;
  }

  const gaRate = toPositiveInteger(sessionPatch?.audio?.input?.format?.rate);
  if (gaRate) {
    return gaRate;
  }

  const gaSampleRate = toPositiveInteger(sessionPatch?.audio?.input?.format?.sample_rate);
  if (gaSampleRate) {
    return gaSampleRate;
  }

  const compatRate = toPositiveInteger(sessionPatch?.input_audio_format?.rate);
  if (compatRate) {
    return compatRate;
  }

  return null;
}

function pcm16Rms(buffer) {
  if (!buffer || buffer.length < 2) {
    return 0;
  }

  const processBytes = buffer.length - (buffer.length % 2);
  if (processBytes <= 0) {
    return 0;
  }

  let sumSquares = 0;
  let samples = 0;
  for (let index = 0; index < processBytes; index += 2) {
    const sample = buffer.readInt16LE(index);
    sumSquares += sample * sample;
    samples += 1;
  }

  if (samples === 0) {
    return 0;
  }

  return Math.sqrt(sumSquares / samples);
}

class RealtimeSession {
  constructor(options) {
    this.clientSocket = options.clientSocket;
    this.model = options.model;
    this.idleMs = options.idleMs;
    this.ensureExternalUserEnabled = options.ensureExternalUserEnabled;
    this.commitSilenceMs = Math.max(0, Number(options.commitSilenceMs || 1200));
    this.commitSilenceChunkMs = Math.max(20, Number(options.commitSilenceChunkMs || 40));
    this.responseStartTimeoutMs = Math.max(0, Number(options.responseStartTimeoutMs || 8000));
    this.assistantAudioMinRms = Math.max(0, Number(options.assistantAudioMinRms || 3));

    this.session = createDefaultSession(this.model);
    this.sesame = new SesameClient({
      idToken: options.sesameToken,
      character: options.character,
      clientName: options.clientName,
      origin: options.origin,
      timezone: options.timezone,
      userAgent: options.userAgent,
      clientSampleRate: options.clientSampleRate,
    });

    this.pendingInputAudio = [];
    this.inputSpeechStartedAt = null;
    this.inputAudioOpen = false;

    this.currentResponse = null;
    this.responseIdleTimer = null;
    this.responseStartTimer = null;
    this.commitSilenceTailTimer = null;
    this.commitSilenceTailState = null;
    this.ignoreAssistantAudio = false;
    this.filteredAssistantAudioChunks = 0;
    this.upstreamAssistantAudioChunks = 0;

    this.closed = false;

    this._bindEvents();
  }

  async start() {
    this.sendEvent({
      type: "session.created",
      session: this.session,
    });

    if (this.ensureExternalUserEnabled) {
      try {
        await ensureExternalUser({
          idToken: this.sesame.idToken,
          clientName: this.sesame.clientName,
        });
      } catch (error) {
        log.warn("Failed to ensure external user; continuing session start", {
          message: error.message,
        });
      }
    }

    await this.sesame.connect();

    if (this.pendingInputAudio.length > 0) {
      for (const chunk of this.pendingInputAudio) {
        this.sesame.sendAudioBase64(chunk);
      }
      this.pendingInputAudio = [];
    }

    log.info("Realtime session connected", {
      model: this.model,
      sesameCharacter: this.sesame.character,
      clientSampleRate: this.sesame.clientSampleRate,
    });
  }

  shutdown(code = 1000, reason = "") {
    if (this.closed) {
      return;
    }
    this.closed = true;

    if (this.responseIdleTimer) {
      clearTimeout(this.responseIdleTimer);
      this.responseIdleTimer = null;
    }

    if (this.responseStartTimer) {
      clearTimeout(this.responseStartTimer);
      this.responseStartTimer = null;
    }
    this._stopCommitSilenceTail();

    this.sesame.close();

    if (this.clientSocket.readyState === WebSocket.OPEN) {
      this.clientSocket.close(code, reason);
    }
  }

  _bindEvents() {
    this.clientSocket.on("message", (raw) => {
      this._handleClientMessage(raw.toString("utf8"));
    });

    this.clientSocket.on("close", () => {
      this.shutdown();
    });

    this.clientSocket.on("error", (error) => {
      log.warn("Client websocket error", { message: error.message });
      this.shutdown();
    });

    this.sesame.on("audio", (audioBase64) => {
      this._handleAssistantAudio(audioBase64);
    });

    this.sesame.on("error", (error) => {
      this.sendError("server_error", "sesame_error", error.message || "Sesame error");
      log.error("Sesame error", { message: error.message });
    });

    this.sesame.on("closed", ({ code, reason }) => {
      if (this.closed) {
        return;
      }
      log.warn("Sesame websocket closed", { code, reason });
      this.sendError(
        "server_error",
        "sesame_disconnected",
        "Upstream Sesame websocket disconnected",
      );
      this.shutdown(1011, "Upstream disconnected");
    });
  }

  _handleClientMessage(rawMessage) {
    let event;
    try {
      event = JSON.parse(rawMessage);
    } catch (_err) {
      this.sendError("invalid_request_error", "invalid_json", "Message must be valid JSON");
      return;
    }

    const type = event?.type;
    if (!type) {
      this.sendError("invalid_request_error", "missing_type", "Client event must include type");
      return;
    }

    switch (type) {
      case "session.update":
        this._onSessionUpdate(event);
        break;
      case "input_audio_buffer.append":
        this._onInputAudioAppend(event);
        break;
      case "input_audio_buffer.commit":
        this._onInputAudioCommit();
        break;
      case "input_audio_buffer.clear":
        this._onInputAudioClear();
        break;
      case "conversation.item.create":
        this._onConversationItemCreate(event);
        break;
      case "conversation.item.delete":
      case "conversation.item.truncate":
        break;
      case "response.create":
        this._startResponse();
        break;
      case "response.cancel":
        this._cancelResponse();
        break;
      default:
        this.sendError(
          "invalid_request_error",
          "unsupported_event",
          `Unsupported client event type: ${type}`,
        );
    }
  }

  _onSessionUpdate(event) {
    if (!event.session || typeof event.session !== "object") {
      this.sendError(
        "invalid_request_error",
        "invalid_session_payload",
        "session.update requires object in session field",
      );
      return;
    }

    const requestedRate = extractInputAudioRate(event.session);
    if (requestedRate && requestedRate !== this.sesame.clientSampleRate) {
      this.sesame.setClientSampleRate(requestedRate);
      log.info("Updated Sesame client sample rate from session.update", {
        sampleRate: requestedRate,
      });

      if (this.sesame.isReady()) {
        this.sesame.reconnectCall();
      }
    }

    this.session = mergeSession(this.session, event.session);

    this.sendEvent({
      type: "session.updated",
      session: this.session,
    });
  }

  _onInputAudioAppend(event) {
    const audioBase64 = event.audio;
    if (!audioBase64 || typeof audioBase64 !== "string") {
      this.sendError(
        "invalid_request_error",
        "invalid_audio_chunk",
        "input_audio_buffer.append requires base64 string in audio",
      );
      return;
    }

    if (!this.inputAudioOpen) {
      this._stopCommitSilenceTail();
      this.inputAudioOpen = true;
      this.inputSpeechStartedAt = Date.now();
      this.sendEvent({
        type: "input_audio_buffer.speech_started",
        audio_start_ms: 0,
      });
    }

    if (this.sesame.isReady()) {
      this.sesame.sendAudioBase64(audioBase64);
    } else {
      this.pendingInputAudio.push(audioBase64);
    }
  }

  _onInputAudioCommit() {
    if (this.inputAudioOpen) {
      const elapsed = Math.max(0, Date.now() - (this.inputSpeechStartedAt || Date.now()));
      this.sendEvent({
        type: "input_audio_buffer.speech_stopped",
        audio_end_ms: elapsed,
      });
    }

    const userItem = {
      id: `item_${randomUUID()}`,
      type: "message",
      role: "user",
      content: [
        {
          type: "input_audio",
          transcript: null,
        },
      ],
    };

    this.sendEvent({
      type: "input_audio_buffer.committed",
      item_id: userItem.id,
    });

    this.sendEvent({
      type: "conversation.item.created",
      item: userItem,
    });

    if (this.session.input_audio_transcription) {
      this.sendEvent({
        type: "conversation.item.input_audio_transcription.failed",
        item_id: userItem.id,
        error: {
          type: "server_error",
          code: "transcription_not_available",
          message: "Sesame upstream does not provide transcription in this proxy",
        },
      });
    }

    this._startCommitSilenceTail();

    this.inputAudioOpen = false;
    this.inputSpeechStartedAt = null;
  }

  _onInputAudioClear() {
    this.pendingInputAudio = [];
    this.inputAudioOpen = false;
    this.inputSpeechStartedAt = null;

    this.sendEvent({
      type: "input_audio_buffer.cleared",
    });
  }

  _onConversationItemCreate(event) {
    if (!event.item || typeof event.item !== "object") {
      this.sendError(
        "invalid_request_error",
        "invalid_item_payload",
        "conversation.item.create requires object in item field",
      );
      return;
    }

    const item = {
      ...event.item,
      id: event.item.id || `item_${randomUUID()}`,
    };

    this.sendEvent({
      type: "conversation.item.created",
      item,
    });
    log.debug("conversation.item.create accepted as local context only", {
      itemId: item.id,
      itemType: item.type,
    });
  }

  _startResponse() {
    this.ignoreAssistantAudio = false;

    if (this.currentResponse) {
      return;
    }

    const responseId = `resp_${randomUUID()}`;
    this.currentResponse = {
      id: responseId,
      status: "in_progress",
      startedAt: Date.now(),
      outputItem: null,
    };

    this.sendEvent({
      type: "response.created",
      response: {
        id: responseId,
        object: "realtime.response",
        status: "in_progress",
        output: [],
        usage: null,
      },
    });
    this.currentResponse.startUpstreamAudioChunkCount = this.upstreamAssistantAudioChunks;
    this.currentResponse.startFilteredAudioChunkCount = this.filteredAssistantAudioChunks;

    if (this.responseStartTimer) {
      clearTimeout(this.responseStartTimer);
    }

    if (this.responseStartTimeoutMs > 0) {
      this.responseStartTimer = setTimeout(() => {
        if (this.currentResponse && !this.currentResponse.outputItem) {
          const upstreamChunkDelta =
            this.upstreamAssistantAudioChunks -
            Number(this.currentResponse.startUpstreamAudioChunkCount || 0);
          const filteredChunkDelta =
            this.filteredAssistantAudioChunks -
            Number(this.currentResponse.startFilteredAudioChunkCount || 0);
          log.warn("No assistant audio after response.create; auto-finishing response", {
            timeoutMs: this.responseStartTimeoutMs,
            upstreamChunkDelta,
            filteredChunkDelta,
          });
          this._finishResponse("completed");
        }
      }, this.responseStartTimeoutMs);
    }
  }

  _cancelResponse() {
    if (!this.currentResponse) {
      this.ignoreAssistantAudio = true;
      return;
    }

    this._finishResponse("cancelled");
    this.ignoreAssistantAudio = true;
  }

  _handleAssistantAudio(audioBase64) {
    if (this.ignoreAssistantAudio) {
      return;
    }

    this.upstreamAssistantAudioChunks += 1;

    const audioBytes = Buffer.from(audioBase64, "base64");
    if (!audioBytes || audioBytes.length < 2) {
      return;
    }

    const audioRms = pcm16Rms(audioBytes);
    if (audioRms < this.assistantAudioMinRms) {
      this.filteredAssistantAudioChunks += 1;
      if (this.filteredAssistantAudioChunks === 1 || this.filteredAssistantAudioChunks % 200 === 0) {
        log.debug("Filtered low-RMS assistant chunk", {
          rms: Number(audioRms.toFixed(2)),
          threshold: this.assistantAudioMinRms,
          filteredChunks: this.filteredAssistantAudioChunks,
        });
      }
      return;
    }

    if (!this.currentResponse) {
      this._startResponse();
    }

    if (this.responseStartTimer) {
      clearTimeout(this.responseStartTimer);
      this.responseStartTimer = null;
    }

    if (!this.currentResponse.outputItem) {
      const item = {
        id: `item_${randomUUID()}`,
        type: "message",
        role: "assistant",
        status: "in_progress",
        content: [
          {
            type: "audio",
            transcript: "",
          },
        ],
      };

      this.currentResponse.outputItem = item;

      this.sendEvent({
        type: "conversation.item.created",
        item,
      });

      this.sendEvent({
        type: "response.output_item.added",
        response_id: this.currentResponse.id,
        output_index: 0,
        item,
      });

      this.sendEvent({
        type: "response.content_part.added",
        response_id: this.currentResponse.id,
        item_id: item.id,
        output_index: 0,
        content_index: 0,
        part: {
          type: "audio",
          transcript: "",
        },
      });
    }

    this.sendEvent({
      type: "response.audio.delta",
      response_id: this.currentResponse.id,
      item_id: this.currentResponse.outputItem.id,
      output_index: 0,
      content_index: 0,
      delta: audioBase64,
    });

    this._touchResponseIdleTimer();
  }

  _touchResponseIdleTimer() {
    if (this.responseIdleTimer) {
      clearTimeout(this.responseIdleTimer);
    }

    this.responseIdleTimer = setTimeout(() => {
      this._finishResponse("completed");
    }, this.idleMs);
  }

  _startCommitSilenceTail() {
    this._stopCommitSilenceTail();

    if (this.commitSilenceMs <= 0) {
      return;
    }

    this.commitSilenceTailState = {
      remainingMs: this.commitSilenceMs,
    };

    log.debug("Starting commit silence tail stream", {
      totalMs: this.commitSilenceMs,
      chunkMs: this.commitSilenceChunkMs,
      sampleRate: this.sesame.clientSampleRate,
    });

    const tick = () => {
      if (this.closed || !this.commitSilenceTailState) {
        this._stopCommitSilenceTail();
        return;
      }

      const state = this.commitSilenceTailState;
      const sendMs = Math.min(this.commitSilenceChunkMs, state.remainingMs);
      if (sendMs <= 0) {
        this._stopCommitSilenceTail();
        return;
      }

      const chunk = this.sesame.createSilenceAudioBase64(sendMs);
      if (chunk) {
        if (this.sesame.isReady()) {
          this.sesame.sendAudioBase64(chunk);
        } else {
          this.pendingInputAudio.push(chunk);
        }
      }

      state.remainingMs -= sendMs;
      if (state.remainingMs <= 0) {
        this._stopCommitSilenceTail();
        return;
      }

      this.commitSilenceTailTimer = setTimeout(tick, sendMs);
    };

    tick();
  }

  _stopCommitSilenceTail() {
    if (this.commitSilenceTailTimer) {
      clearTimeout(this.commitSilenceTailTimer);
      this.commitSilenceTailTimer = null;
    }
    this.commitSilenceTailState = null;
  }

  _finishResponse(status) {
    if (!this.currentResponse) {
      return;
    }

    if (this.responseIdleTimer) {
      clearTimeout(this.responseIdleTimer);
      this.responseIdleTimer = null;
    }

    if (this.responseStartTimer) {
      clearTimeout(this.responseStartTimer);
      this.responseStartTimer = null;
    }

    const response = this.currentResponse;
    const outputItem = response.outputItem;

    if (outputItem) {
      this.sendEvent({
        type: "response.audio.done",
        response_id: response.id,
        item_id: outputItem.id,
        output_index: 0,
        content_index: 0,
      });

      this.sendEvent({
        type: "response.content_part.done",
        response_id: response.id,
        item_id: outputItem.id,
        output_index: 0,
        content_index: 0,
        part: {
          type: "audio",
          transcript: "",
        },
      });

      this.sendEvent({
        type: "response.output_item.done",
        response_id: response.id,
        output_index: 0,
        item: {
          ...outputItem,
          status: "completed",
        },
      });
    }

    this.sendEvent({
      type: "response.done",
      response: {
        id: response.id,
        object: "realtime.response",
        status,
        output: outputItem
          ? [
              {
                ...outputItem,
                status: "completed",
              },
            ]
          : [],
        usage: {
          total_tokens: 0,
          input_tokens: 0,
          output_tokens: 0,
        },
      },
    });

    this.sendEvent({
      type: "rate_limits.updated",
      rate_limits: [
        {
          name: "requests",
          limit: 1000,
          remaining: 999,
          reset_seconds: 1,
        },
        {
          name: "tokens",
          limit: 100000,
          remaining: 100000,
          reset_seconds: 1,
        },
      ],
    });

    this.currentResponse = null;
  }

  sendError(errorType, code, message) {
    this.sendEvent({
      type: "error",
      error: {
        type: errorType,
        code,
        message,
      },
    });
  }

  sendEvent(payload) {
    if (this.closed || this.clientSocket.readyState !== WebSocket.OPEN) {
      return;
    }

    const event = {
      event_id: `evt_${randomUUID()}`,
      ...payload,
    };

    this.clientSocket.send(JSON.stringify(event));
  }
}

module.exports = {
  RealtimeSession,
};
