import { API_URL, ingestHeaders } from "../config";

export interface AnalyticsQueryInput {
  from: string;
  to: string;
  type: string;
  interval: "minute" | "hour" | "day";
  limit: number;
}

export interface AnalyticsBucket {
  bucket: string;
  event_type: string;
  count: number;
}

export interface AnalyticsQueryResponse {
  tenant_id: string;
  from: string;
  to: string;
  interval: string;
  type: string;
  buckets: AnalyticsBucket[];
}

/** Ruta relativa de GET /api/analytics/query. `from` y `to` salen en RFC3339. */
export function analyticsQueryPath(input: AnalyticsQueryInput): string {
  const params = new URLSearchParams();
  params.set("from", new Date(input.from).toISOString());
  params.set("to", new Date(input.to).toISOString());
  params.set("interval", input.interval);
  params.set("limit", String(input.limit));
  if (input.type.trim()) params.set("type", input.type.trim());
  return `/api/analytics/query?${params.toString()}`;
}

export async function fetchAnalyticsQuery(input: AnalyticsQueryInput, signal?: AbortSignal): Promise<AnalyticsQueryResponse> {
  const res = await fetch(`${API_URL}${analyticsQueryPath(input)}`, { headers: ingestHeaders(), signal });
  if (!res.ok) {
    const detail = (await res.text()).trim().slice(0, 160);
    throw new Error(detail || `HTTP ${res.status}`);
  }
  return (await res.json()) as AnalyticsQueryResponse;
}
