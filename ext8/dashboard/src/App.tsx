import { useCallback, useEffect, useState, type FormEvent } from "react";
import { ApiError, getStats, listJobs, replayJob, STATUSES, type Job, type Stats, type Status } from "./api";

const KEY_STORAGE = "dispatch.apiKey";
const REFRESH_MS = 5000;

// The key lives in sessionStorage: it survives a page reload but is gone
// when the tab closes. Fine for a local tool; a real product would use a
// login and an HTTP-only cookie instead of handing the key to JavaScript.
export default function App() {
  const [key, setKey] = useState(() => sessionStorage.getItem(KEY_STORAGE) ?? "");
  const signOut = () => {
    sessionStorage.removeItem(KEY_STORAGE);
    setKey("");
  };
  if (!key) {
    return (
      <KeyForm
        onKey={(k) => {
          sessionStorage.setItem(KEY_STORAGE, k);
          setKey(k);
        }}
      />
    );
  }
  return <Dashboard apiKey={key} onSignOut={signOut} />;
}

function KeyForm({ onKey }: { onKey: (key: string) => void }) {
  const [value, setValue] = useState("");
  const submit = (e: FormEvent) => {
    e.preventDefault();
    if (value.trim()) onKey(value.trim());
  };
  return (
    <main className="signin">
      <form onSubmit={submit} className="card">
        <h1>Dispatch</h1>
        <p className="muted">Paste an API key (from <code>keygen</code>) to see its jobs.</p>
        <input
          type="password"
          placeholder="dk_..."
          value={value}
          onChange={(e) => setValue(e.target.value)}
          autoFocus
          aria-label="API key"
        />
        <button type="submit" disabled={!value.trim()}>
          Open dashboard
        </button>
      </form>
    </main>
  );
}

/** A readable message for any error the API calls throw. */
function describe(err: unknown): string {
  if (err instanceof ApiError) {
    if (err.status === 401) return "This API key is not valid.";
    if (err.status === 429) return `Rate limited: try again in ${err.retryAfter ?? "a few"} s.`;
    return `${err.status}: ${err.message}`;
  }
  return "Cannot reach the API. Is it running on :8080?";
}

function Dashboard({ apiKey, onSignOut }: { apiKey: string; onSignOut: () => void }) {
  const [stats, setStats] = useState<Stats | null>(null);
  const [filter, setFilter] = useState<Status | "">("dead");
  const [jobs, setJobs] = useState<Job[]>([]);
  const [cursor, setCursor] = useState<string | undefined>();
  const [pages, setPages] = useState(1);
  const [error, setError] = useState("");
  const [notice, setNotice] = useState("");
  const [busy, setBusy] = useState<string | null>(null); // job being replayed
  const [updated, setUpdated] = useState<Date | null>(null);

  const refreshStats = useCallback(async () => {
    try {
      setStats(await getStats(apiKey));
      setUpdated(new Date());
      setError("");
    } catch (err) {
      setError(describe(err));
    }
  }, [apiKey]);

  // Load the first page of the current filter (replacing the list).
  const loadFirst = useCallback(async () => {
    try {
      const page = await listJobs(apiKey, filter);
      setJobs(page.jobs);
      setCursor(page.next_cursor);
      setPages(1);
      setError("");
    } catch (err) {
      setError(describe(err));
    }
  }, [apiKey, filter]);

  // Append the next page: the API continues right after the last job we
  // have (a cursor), so nothing is skipped or repeated even while new jobs
  // keep arriving at the top.
  const loadMore = async () => {
    if (!cursor) return;
    try {
      const page = await listJobs(apiKey, filter, cursor);
      setJobs((prev) => [...prev, ...page.jobs]);
      setCursor(page.next_cursor);
      setPages((n) => n + 1);
    } catch (err) {
      setError(describe(err));
    }
  };

  const replay = async (job: Job) => {
    setBusy(job.id);
    try {
      await replayJob(apiKey, job.id);
      setNotice(`Replayed ${job.id.slice(0, 8)}: it's queued again.`);
      await Promise.all([loadFirst(), refreshStats()]);
    } catch (err) {
      setError(describe(err));
    } finally {
      setBusy(null);
    }
  };

  // Stats refresh every 5 s. The job list refreshes too, but only while
  // you're on the first page: reloading would throw away pages you loaded.
  useEffect(() => {
    void refreshStats();
    const t = setInterval(() => void refreshStats(), REFRESH_MS);
    return () => clearInterval(t);
  }, [refreshStats]);
  useEffect(() => {
    void loadFirst();
  }, [loadFirst]);
  useEffect(() => {
    if (pages > 1) return;
    const t = setInterval(() => void loadFirst(), REFRESH_MS);
    return () => clearInterval(t);
  }, [loadFirst, pages]);

  useEffect(() => {
    if (!notice) return;
    const t = setTimeout(() => setNotice(""), 4000);
    return () => clearTimeout(t);
  }, [notice]);

  return (
    <main>
      <header>
        <h1>Dispatch</h1>
        <span className="muted">
          {updated ? `updated ${updated.toLocaleTimeString()}` : "loading…"} · refreshes every 5 s
        </span>
        <button className="ghost" onClick={onSignOut}>
          Change key
        </button>
      </header>

      {error && <div className="banner error">{error}</div>}
      {notice && <div className="banner ok">{notice}</div>}

      <section className="counts" aria-label="Jobs per status">
        {STATUSES.map((s) => (
          <button
            key={s}
            className={`count ${s} ${filter === s ? "selected" : ""}`}
            onClick={() => setFilter(s)}
            title={`Show ${s} jobs`}
          >
            <span className="label">{s}</span>
            <span className="value">{stats ? stats.counts[s].toLocaleString() : "–"}</span>
          </button>
        ))}
      </section>

      <section className="card">
        <h2>Queues</h2>
        {stats && stats.queues.length === 0 ? (
          <p className="muted">No jobs waiting. Every queue is drained.</p>
        ) : (
          <table>
            <thead>
              <tr>
                <th>Queue</th>
                <th className="num">Ready jobs</th>
                <th className="num">Oldest waiting</th>
              </tr>
            </thead>
            <tbody>
              {stats?.queues.map((q) => (
                <tr key={q.queue}>
                  <td>{q.queue}</td>
                  <td className="num">{q.depth.toLocaleString()}</td>
                  <td className={`num ${q.lag_seconds > 60 ? "warn" : ""}`}>{seconds(q.lag_seconds)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        )}
      </section>

      <section className="card">
        <div className="row">
          <h2>Jobs</h2>
          <div className="tabs" role="tablist">
            {(["", ...STATUSES] as const).map((s) => (
              <button
                key={s || "all"}
                role="tab"
                aria-selected={filter === s}
                className={filter === s ? "active" : ""}
                onClick={() => setFilter(s)}
              >
                {s || "all"}
              </button>
            ))}
          </div>
        </div>
        {jobs.length === 0 ? (
          <p className="muted">No {filter || ""} jobs.</p>
        ) : (
          <table>
            <thead>
              <tr>
                <th>Job</th>
                <th>Type</th>
                <th>Status</th>
                <th>Queue</th>
                <th className="num">Attempts</th>
                <th>Created</th>
                <th>Last error</th>
                <th />
              </tr>
            </thead>
            <tbody>
              {jobs.map((j) => (
                <tr key={j.id}>
                  <td>
                    <code title={j.id}>{j.id.slice(0, 8)}</code>
                    {j.workflow_step && <span className="tag" title={`workflow ${j.workflow_run_id}`}>{j.workflow_step}</span>}
                  </td>
                  <td>{j.type}</td>
                  <td>
                    <span className={`badge ${j.status}`}>{j.status}</span>
                  </td>
                  <td>{j.queue}</td>
                  <td className="num">
                    {j.attempts}/{j.max_attempts}
                  </td>
                  <td title={j.created_at}>{ago(j.created_at)}</td>
                  <td className="error-text" title={j.last_error}>
                    {j.last_error ?? ""}
                  </td>
                  <td>
                    {j.status === "dead" && (
                      <button onClick={() => void replay(j)} disabled={busy === j.id}>
                        {busy === j.id ? "Replaying…" : "Replay"}
                      </button>
                    )}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        )}
        <div className="row">
          <span className="muted">
            {jobs.length} shown{cursor ? "" : jobs.length ? " · that's all" : ""}
          </span>
          {cursor && (
            <button className="ghost" onClick={() => void loadMore()}>
              Load 50 more
            </button>
          )}
        </div>
      </section>
    </main>
  );
}

function seconds(s: number): string {
  if (s < 60) return `${s.toFixed(1)} s`;
  if (s < 3600) return `${Math.floor(s / 60)} min ${Math.round(s % 60)} s`;
  return `${(s / 3600).toFixed(1)} h`;
}

function ago(iso: string): string {
  const s = (Date.now() - new Date(iso).getTime()) / 1000;
  if (s < 60) return `${Math.max(0, Math.round(s))} s ago`;
  if (s < 3600) return `${Math.round(s / 60)} min ago`;
  if (s < 86400) return `${Math.round(s / 3600)} h ago`;
  return new Date(iso).toLocaleDateString();
}
