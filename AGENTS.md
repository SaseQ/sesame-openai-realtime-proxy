# Repository Guidelines

## Project Structure & Module Organization
- `src/server.js`: process entrypoint; HTTP upgrade handling and `/v1/realtime` WebSocket routing.
- `src/realtime-session.js`: OpenAI Realtime-style event mapping and session lifecycle.
- `src/sesame-client.js`: low-level Sesame WebSocket client, reconnect flow, and token-backed upstream calls.
- `src/logger.js`: lightweight structured logger controlled by `LOG_LEVEL`.
- `.env.example`: canonical list of runtime configuration keys. Keep it aligned with new env vars.

## Build, Test, and Development Commands
- `npm install`: install runtime dependency (`ws`) and lockfile-resolved versions.
- `cp .env.example .env`: initialize local configuration before starting.
- `npm run dev`: start proxy in development mode (`NODE_ENV=development`).
- `npm start`: run production-style startup (`node src/server.js`).

There is no separate build step (plain Node.js runtime, no transpilation).

## Coding Style & Naming Conventions
- Use CommonJS modules (`require`, `module.exports`).
- Match existing formatting: 2-space indentation, semicolons, double quotes.
- Naming: `camelCase` for variables/functions, `PascalCase` for classes (for example `RealtimeSession`, `SesameClient`).
- Keep event names and protocol fields explicit and stable (for example `response.audio.delta`, `input_audio_buffer.commit`).
- No ESLint/Prettier is configured; keep diffs small and style-consistent with neighboring code.

## Testing Guidelines
- No automated test framework is configured yet.
- Validate changes with local WebSocket smoke tests against `ws://localhost:8080/v1/realtime`.
- Example connection check: `npx wscat -c ws://localhost:8080/v1/realtime -H "Authorization: Bearer <TOKEN>"`.
- For behavior changes, verify event flow end-to-end: `session.created` -> audio append/commit -> `response.audio.delta` -> `response.done`.

## Commit & Pull Request Guidelines
- Local snapshot has no `.git` history, so follow Conventional Commits moving forward (`feat:`, `fix:`, `chore:`).
- Keep one logical change per commit and use imperative subjects.
- PRs should include: purpose, config/env changes, manual verification steps, and relevant log/event snippets.

## Security & Configuration Tips
- Never commit `.env` or raw tokens.
- Add any new env key to both `.env.example` and `README.md`.
- Avoid logging sensitive headers, full bearer tokens, or raw user audio payloads.
