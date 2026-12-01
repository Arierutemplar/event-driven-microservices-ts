import { afterEach, describe, expect, it, vi } from "vitest";

afterEach(() => {
  delete window.__ANALYTICS_CONFIG__;
  vi.resetModules();
});

describe("runtime frontend configuration", () => {
  it("uses environment-specific public URLs supplied at runtime", async () => {
    window.__ANALYTICS_CONFIG__ = {
      API_URL: "https://analytics.example.com",
      WS_URL: "wss://analytics.example.com/ws",
      WS_TICKET_URL: "/api/ws-ticket",
    };

    const config = await import("./config");

    expect(config.API_URL).toBe("https://analytics.example.com");
    expect(config.WS_URL).toBe("wss://analytics.example.com/ws");
    expect(config.WS_TICKET_URL).toBe("/api/ws-ticket");
  });

  it("preserves build-time defaults when runtime URLs are not supplied", async () => {
    window.__ANALYTICS_CONFIG__ = {};

    const config = await import("./config");

    expect(config.API_URL).toBe("http://localhost:8080");
    expect(config.WS_URL).toBe("ws://localhost:8080/ws");
    expect(config.WS_TICKET_URL).toBeUndefined();
  });
});
