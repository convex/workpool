import { v, type Infer } from "convex/values";
import { env } from "./_generated/server.js";

export const DEFAULT_LOG_LEVEL: LogLevel = "REPORT";

// NOTE: the ordering here is important! A config level of "INFO" will log
// "INFO", "REPORT", "WARN", and "ERROR" events.
export const logLevel = v.union(
  v.literal("DEBUG"),
  v.literal("TRACE"),
  v.literal("INFO"),
  v.literal("REPORT"),
  v.literal("WARN"),
  v.literal("ERROR"),
);
export type LogLevel = Infer<typeof logLevel>;

export type Logger = {
  debug: (...args: unknown[]) => void;
  info: (...args: unknown[]) => void;
  warn: (...args: unknown[]) => void;
  error: (...args: unknown[]) => void;
  time: (label: string) => void;
  timeEnd: (label: string) => void;
  event: (event: string, payload: Record<string, unknown>) => void;
};

const logLevelOrder = logLevel.members.map((l) => l.value);
const logLevelByName = logLevelOrder.reduce(
  (acc, l, i) => {
    acc[l] = i;
    return acc;
  },
  {} as Record<LogLevel, number>,
);
export function effectiveLogLevel(level?: LogLevel): LogLevel {
  return env.LOG_LEVEL ?? level ?? DEFAULT_LOG_LEVEL;
}
export function shouldLog(config: LogLevel | undefined, level: LogLevel) {
  return logLevelByName[effectiveLogLevel(config)] <= logLevelByName[level];
}
const DEBUG = logLevelByName["DEBUG"];
const TRACE = logLevelByName["TRACE"];
const INFO = logLevelByName["INFO"];
const REPORT = logLevelByName["REPORT"];
const WARN = logLevelByName["WARN"];
const ERROR = logLevelByName["ERROR"];

/** Events logged at REPORT as well as INFO and below. */
const REPORT_EVENTS = new Set(["report", "deadLettered"]);

export function createLogger(level?: LogLevel): Logger {
  const resolvedLevel = effectiveLogLevel(level);
  const levelIndex = logLevelByName[resolvedLevel];
  if (levelIndex === undefined) {
    throw new Error(`Invalid log level: ${resolvedLevel}`);
  }
  return {
    debug: (...args: unknown[]) => {
      if (levelIndex <= DEBUG) {
        console.debug(...args);
      }
    },
    info: (...args: unknown[]) => {
      if (levelIndex <= INFO) {
        console.info(...args);
      }
    },
    warn: (...args: unknown[]) => {
      if (levelIndex <= WARN) {
        console.warn(...args);
      }
    },
    error: (...args: unknown[]) => {
      if (levelIndex <= ERROR) {
        console.error(...args);
      }
    },
    time: (label: string) => {
      if (levelIndex <= TRACE) {
        console.time(label);
      }
    },
    timeEnd: (label: string) => {
      if (levelIndex <= TRACE) {
        console.timeEnd(label);
      }
    },
    event: (event: string, payload: Record<string, unknown>) => {
      const fullPayload = {
        component: "workpool",
        event,
        ...payload,
      };
      if (levelIndex === REPORT && REPORT_EVENTS.has(event)) {
        console.info(JSON.stringify(fullPayload));
      } else if (levelIndex <= INFO) {
        console.info(JSON.stringify(fullPayload));
      }
    },
  };
}
