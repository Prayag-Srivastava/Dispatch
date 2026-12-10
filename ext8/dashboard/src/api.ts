// Typed calls to the Dispatch API (through Vite's /api proxy).

export type Status = "queued" | "running" | "succeeded" | "failed" | "dead";
export const STATUSES: Status[] = ["queued", "running", "succeeded", "failed", "dead"];

export interface Job {
  id: string;
  type: string;
  status: Status;
  queue: string;
  priority: number;
  attempts: number;
  max_attempts: number;
  run_at: string;
  created_at: string;
  last_error?: string;
  workflow_run_id?: string;
  workflow_step?: string;
}

export interface JobPage {
  jobs: Job[];
  next_cursor?: string; // absent on the last page
}

export interface Stats {
  counts: Record<Status, number>;
  queues: { queue: string; depth: number; lag_seconds: number }[];
}

/** An error response from the API, with its status code. */
export class ApiError extends Error {
  constructor(
    public status: number,
    message: string,
    public retryAfter?: string,
  ) {
    super(message);
  }
}

async function call<T>(key: string, method: string, path: string): Promise<T> {
  const resp = await fetch("/api" + path, {
    method,
    headers: { Authorization: "Bearer " + key },
  });
  const body = await resp.json().catch(() => ({}));
  if (!resp.ok) {
    // The API answers errors as {"error": "..."}.
    const msg = typeof body?.error === "string" ? body.error : resp.statusText;
    throw new ApiError(resp.status, msg, resp.headers.get("Retry-After") ?? undefined);
  }
  return body as T;
}

export function getStats(key: string): Promise<Stats> {
  return call(key, "GET", "/stats");
}

export function listJobs(key: string, status: Status | "", cursor?: string): Promise<JobPage> {
  const q = new URLSearchParams({ limit: "50" });
  if (status) q.set("status", status);
  if (cursor) q.set("cursor", cursor);
  return call(key, "GET", "/jobs?" + q.toString());
}

export function replayJob(key: string, id: string): Promise<Job> {
  return call(key, "POST", `/jobs/${encodeURIComponent(id)}/replay`);
}
