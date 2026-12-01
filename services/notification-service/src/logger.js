'use strict';

const os = require('node:os');

const LEVELS = {
  debug: 10,
  info: 20,
  warn: 30,
  error: 40,
};

const SERVICE_NAME = 'notification-service';
const REPLICA_ID = process.env.HOSTNAME || os.hostname();
const configuredLevelName = (process.env.LOG_LEVEL || 'info').toLowerCase();
const minLevel = LEVELS[configuredLevelName] || LEVELS.info;

function serializeMeta(meta = {}) {
  const out = {};
  for (const [key, value] of Object.entries(meta)) {
    if (value instanceof Error) {
      out[key] = {
        name: value.name,
        message: value.message,
        stack: value.stack,
      };
    } else if (value !== undefined) {
      out[key] = value;
    }
  }
  return out;
}

function writeLog(level, msg, meta) {
  if ((LEVELS[level] || LEVELS.info) < minLevel) {
    return;
  }

  const entry = {
    timestamp: new Date().toISOString(),
    level,
    service: SERVICE_NAME,
    replica: REPLICA_ID,
    msg,
    ...serializeMeta(meta),
  };

  const line = JSON.stringify(entry);
  if (level === 'error') {
    process.stderr.write(`${line}\n`);
  } else {
    process.stdout.write(`${line}\n`);
  }
}

module.exports = {
  SERVICE_NAME,
  REPLICA_ID,
  debug: (msg, meta) => writeLog('debug', msg, meta),
  info: (msg, meta) => writeLog('info', msg, meta),
  warn: (msg, meta) => writeLog('warn', msg, meta),
  error: (msg, meta) => writeLog('error', msg, meta),
};
