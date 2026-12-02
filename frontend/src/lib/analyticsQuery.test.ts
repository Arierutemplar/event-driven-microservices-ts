import { describe, expect, it } from "vitest";
import { analyticsQueryPath } from "./analyticsQuery";

describe("analyticsQueryPath", () => {
  it("arma from, to, interval, type y limit", () => {
    const path = analyticsQueryPath({
      from: "2026-12-02T15:00:00Z",
      to: "2026-12-02T16:00:00Z",
      type: " click ",
      interval: "hour",
      limit: 50,
    });
    const params = new URL(path, "http://localhost").searchParams;
    expect(params.get("from")).toBe("2026-12-02T15:00:00.000Z");
    expect(params.get("to")).toBe("2026-12-02T16:00:00.000Z");
    expect(params.get("type")).toBe("click");
    expect(params.get("interval")).toBe("hour");
    expect(params.get("limit")).toBe("50");
    expect(path.startsWith("/api/analytics/query?")).toBe(true);
  });
});
