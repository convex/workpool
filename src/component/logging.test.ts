import { afterEach, describe, expect, it, vi } from "vitest";
import { createLogger, effectiveLogLevel, shouldLog } from "./logging.js";

describe("logging", () => {
  describe("shouldLog", () => {
    it("should return true if the log level is above the config level", () => {
      expect(shouldLog("INFO", "DEBUG")).toBe(false);
    });
    it("should return false if the log level is below the config level", () => {
      expect(shouldLog("INFO", "WARN")).toBe(true);
    });
    it("should return true if the log level is equal to the config level", () => {
      expect(shouldLog("INFO", "INFO")).toBe(true);
    });
    it("uses the effective configured log level", () => {
      process.env.LOG_LEVEL = "ERROR";
      expect(shouldLog("INFO", "WARN")).toBe(false);
      delete process.env.LOG_LEVEL;
    });
  });

  describe("LOG_LEVEL env override", () => {
    afterEach(() => {
      delete process.env.LOG_LEVEL;
      vi.restoreAllMocks();
    });

    it("uses the caller's level when LOG_LEVEL is unset", () => {
      delete process.env.LOG_LEVEL;
      const info = vi.spyOn(console, "info").mockImplementation(() => {});
      createLogger("INFO").info("hello");
      expect(info).toHaveBeenCalled();
    });
    it("defaults to REPORT when LOG_LEVEL and caller level are unset", () => {
      delete process.env.LOG_LEVEL;
      expect(effectiveLogLevel()).toBe("REPORT");
    });
    it("LOG_LEVEL takes precedence over the caller's level", () => {
      process.env.LOG_LEVEL = "ERROR";
      const info = vi.spyOn(console, "info").mockImplementation(() => {});
      // Caller asks for INFO, but the env var raises the bar to ERROR.
      createLogger("INFO").info("hello");
      expect(info).not.toHaveBeenCalled();
      expect(effectiveLogLevel("INFO")).toBe("ERROR");
    });
  });

  describe("events", () => {
    afterEach(() => vi.restoreAllMocks());

    it("logs the report and dead-lettering at REPORT, and other events below", () => {
      const info = vi.spyOn(console, "info").mockImplementation(() => {});
      const logger = createLogger("REPORT");
      logger.event("report", {});
      logger.event("deadLettered", {});
      logger.event("completed", {});
      expect(info.mock.calls.map(([line]) => JSON.parse(line).event)).toEqual([
        "report",
        "deadLettered",
      ]);
    });

    it("doesn't log dead-lettering above REPORT", () => {
      const info = vi.spyOn(console, "info").mockImplementation(() => {});
      createLogger("WARN").event("deadLettered", {});
      expect(info).not.toHaveBeenCalled();
    });
  });
});
