const LEVELS = {
  error: 0,
  warn: 1,
  info: 2,
  debug: 3,
};

const configuredLevel = (process.env.LOG_LEVEL || "info").toLowerCase();
const currentLevel = LEVELS[configuredLevel] ?? LEVELS.info;

function formatLine(level, message, meta) {
  const ts = new Date().toISOString();
  const payload = meta ? ` ${JSON.stringify(meta)}` : "";
  return `${ts} [${level.toUpperCase()}] ${message}${payload}`;
}

function shouldLog(level) {
  return (LEVELS[level] ?? LEVELS.info) <= currentLevel;
}

module.exports = {
  error(message, meta) {
    if (shouldLog("error")) {
      console.error(formatLine("error", message, meta));
    }
  },
  warn(message, meta) {
    if (shouldLog("warn")) {
      console.warn(formatLine("warn", message, meta));
    }
  },
  info(message, meta) {
    if (shouldLog("info")) {
      console.log(formatLine("info", message, meta));
    }
  },
  debug(message, meta) {
    if (shouldLog("debug")) {
      console.log(formatLine("debug", message, meta));
    }
  },
};
