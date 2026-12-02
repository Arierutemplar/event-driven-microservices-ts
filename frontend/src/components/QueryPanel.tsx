import { useState } from "react";
import { fetchAnalyticsQuery, type AnalyticsBucket } from "../lib/analyticsQuery";

export default function QueryPanel() {
  const [from, setFrom] = useState("2026-12-02T00:00");
  const [to, setTo] = useState("2026-12-03T00:00");
  const [type, setType] = useState("");
  const [interval, setInterval] = useState<"minute" | "hour" | "day">("hour");
  const [buckets, setBuckets] = useState<AnalyticsBucket[] | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [loading, setLoading] = useState(false);

  const run = async () => {
    setLoading(true);
    setError(null);
    try {
      const body = await fetchAnalyticsQuery({ from, to, type, interval, limit: 100 });
      setBuckets(body.buckets);
    } catch (err) {
      setBuckets(null);
      setError(err instanceof Error ? err.message : "no se pudo consultar");
    } finally {
      setLoading(false);
    }
  };

  return (
    <section className="rounded-2xl border border-slate-800 bg-slate-900 p-6">
      <h2 className="text-sm uppercase tracking-wider text-slate-400">Consulta analítica</h2>
      <div className="mt-4 grid gap-3 sm:grid-cols-2 lg:grid-cols-5">
        <label className="text-xs text-slate-400">
          Desde
          <input className="mt-1 w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-sm" type="datetime-local" value={from} onChange={(e) => setFrom(e.target.value)} />
        </label>
        <label className="text-xs text-slate-400">
          Hasta
          <input className="mt-1 w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-sm" type="datetime-local" value={to} onChange={(e) => setTo(e.target.value)} />
        </label>
        <label className="text-xs text-slate-400">
          Tipo
          <input className="mt-1 w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-sm" placeholder="click" value={type} onChange={(e) => setType(e.target.value)} />
        </label>
        <label className="text-xs text-slate-400">
          Intervalo
          <select className="mt-1 w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-sm" value={interval} onChange={(e) => setInterval(e.target.value as "minute" | "hour" | "day")}>
            <option value="minute">minute</option>
            <option value="hour">hour</option>
            <option value="day">day</option>
          </select>
        </label>
        <button className="self-end rounded-lg bg-indigo-500 px-4 py-2 text-sm font-medium disabled:opacity-50" type="button" disabled={loading} onClick={() => void run()}>
          {loading ? "Consultando" : "Consultar"}
        </button>
      </div>
      {error && <p className="mt-3 text-sm text-rose-300">{error}</p>}
      {buckets && (
        <table className="mt-4 w-full text-left text-sm">
          <thead className="text-xs uppercase text-slate-500">
            <tr>
              <th className="py-2">Intervalo</th>
              <th>Tipo</th>
              <th className="text-right">Eventos</th>
            </tr>
          </thead>
          <tbody>
            {buckets.length === 0 && (
              <tr>
                <td className="py-2 text-slate-500" colSpan={3}>Sin eventos en el rango</td>
              </tr>
            )}
            {buckets.map((b) => (
              <tr key={`${b.bucket}-${b.event_type}`} className="border-t border-slate-800">
                <td className="py-2 font-mono text-xs">{b.bucket}</td>
                <td>{b.event_type}</td>
                <td className="text-right tabular-nums">{b.count}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
    </section>
  );
}
