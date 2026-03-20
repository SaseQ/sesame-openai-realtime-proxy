# Sesame OpenAI Realtime Proxy (Node.js)

A lightweight WebSocket proxy that exposes an OpenAI Realtime-style endpoint and maps audio traffic to Sesame AI.  
The project is designed for practical endpoint replacement on the client side without rebuilding the entire realtime pipeline.

## Key Features

- OpenAI Realtime-compatible endpoint: `ws://<host>:<port>/v1/realtime`
- Token support from:
  - `Authorization: Bearer <TOKEN>`
  - subprotocol `openai-insecure-api-key.<TOKEN>` or `openai-ephemeral-token.<TOKEN>`
- Anonymous Firebase token fallback (when no token is provided and `SESAME_ALLOW_ANONYMOUS=true`)
- Forwards incoming audio stream (`input_audio_buffer.append`) to Sesame upstream
- Streams assistant audio as `response.audio.delta`
- Emulates key OpenAI Realtime session/response events

## Requirements

- Node.js `>= 16.14`

## Quick Start

```bash
npm install
cp .env.example .env
npm run dev
```

By default, the server starts on `ws://localhost:8080/v1/realtime`.

## Running

```bash
npm run dev
```

Production mode:

```bash
npm start
```

## Configuration (`.env`)

| Variable | Default | Description |
|---|---|---|
| `HOST` | `0.0.0.0` | HTTP/WS bind interface. |
| `PORT` | `8080` | Proxy server port. |
| `SESAME_ID_TOKEN` | empty | If set, overrides token provided by the client. |
| `SESAME_ALLOW_ANONYMOUS` | `true` | Creates an anonymous Firebase token when no token is provided. |
| `SESAME_FIREBASE_API_KEY` | empty | Override Firebase API key for anonymous auth. |
| `SESAME_CHARACTER` | `Miles` | Character/voice passed during `call_connect`. |
| `SESAME_CLIENT_NAME` | `Consumer-Web-App` | Client identifier/header used for Sesame upstream. |
| `SESAME_ORIGIN` | `https://app.sesame.com` | `Origin` sent to upstream WebSocket. |
| `SESAME_TIMEZONE` | `Europe/Warsaw` | Timezone sent in `usercontext`. |
| `SESAME_CLIENT_SAMPLE_RATE` | `16000` | Input sample rate; can be updated through `session.update`. |
| `SESAME_USER_AGENT` | value from `.env.example` | `User-Agent` used for upstream connection. |
| `SESAME_ENSURE_EXTERNAL_USER` | `true` | Calls `PUT /api/external/user` before session start. |
| `ASSISTANT_AUDIO_IDLE_MS` | `900` | Silence window before auto-finishing a response (`response.done`). |
| `ASSISTANT_AUDIO_MIN_RMS` | `3` | Filters very quiet PCM16 assistant chunks. |
| `INPUT_COMMIT_SILENCE_MS` | `1200` | Synthetic silence appended after `input_audio_buffer.commit`. |
| `INPUT_COMMIT_SILENCE_CHUNK_MS` | `40` | Chunk size for streamed synthetic commit-tail silence. |
| `RESPONSE_START_TIMEOUT_MS` | `8000` | Timeout for first assistant audio after `response.create`. |
| `LOG_LEVEL` | `info` | Logging level: `error`, `warn`, `info`, `debug`. |

> [!IMPORTANT]
> Never commit `.env` files or raw tokens (`SESAME_ID_TOKEN`, client bearer tokens).

## Authentication Strategy

The proxy resolves tokens in this order:

1. `SESAME_ID_TOKEN` from environment
2. token provided by client (`Authorization` or OpenAI-style subprotocol)
3. anonymous Firebase token (only when `SESAME_ALLOW_ANONYMOUS=true`)

If none is available, the session is rejected with `authentication_error`.

## Event Compatibility

Supported client events:

- `session.update`
- `input_audio_buffer.append`
- `input_audio_buffer.commit`
- `input_audio_buffer.clear`
- `conversation.item.create` (local context only, not forwarded upstream)
- `conversation.item.delete` (no-op)
- `conversation.item.truncate` (no-op)
- `response.create`
- `response.cancel`

Emitted server events:

- `session.created`
- `session.updated`
- `error`
- `input_audio_buffer.speech_started`
- `input_audio_buffer.speech_stopped`
- `input_audio_buffer.committed`
- `input_audio_buffer.cleared`
- `conversation.item.created`
- `conversation.item.input_audio_transcription.failed`
- `response.created`
- `response.output_item.added`
- `response.output_item.done`
- `response.content_part.added`
- `response.content_part.done`
- `response.audio.delta`
- `response.audio.done`
- `response.done`
- `rate_limits.updated`

> [!NOTE]
> The `model` query param in `ws://.../v1/realtime?model=...` is accepted for compatibility, but does not directly control Sesame model selection.

## Known Limitations

- No native Sesame upstream text events:
  - no `response.text.delta` / `response.text.done`
  - no `response.audio_transcript.delta` / `response.audio_transcript.done`
  - no function-calling stream (`response.function_call_arguments.*`)
- `conversation.item.create` is not forwarded to Sesame (upstream is audio-first).
- `response.audio.done` and `response.done` completion relies on silence heuristics and timeouts.

## Connection Test (`wscat`)

```bash
npx wscat -c ws://localhost:8080/v1/realtime -H "Authorization: Bearer <TOKEN>"
```

Minimal manual validation flow:

1. After connect, you should receive `session.created`.
2. Send `input_audio_buffer.append` (base64 PCM16), then `input_audio_buffer.commit`.
3. Expect `response.audio.delta` during assistant output.
4. Turn completion should end with `response.done`.

## Code Architecture

- `src/server.js` - process entrypoint, HTTP upgrade handling, `/v1/realtime` routing
- `src/realtime-session.js` - OpenAI-style event mapping and session lifecycle
- `src/sesame-client.js` - low-level Sesame WS client and token-backed upstream calls
- `src/logger.js` - lightweight structured logger controlled by `LOG_LEVEL`
