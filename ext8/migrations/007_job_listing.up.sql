-- Extension 8: indexes for the dashboard's job list (GET /jobs).
--
-- The list is "this key's jobs, newest first", optionally of one status,
-- paged with a cursor: WHERE (created_at, id) < (cursor) ORDER BY
-- created_at DESC, id DESC LIMIT n. These indexes have exactly that order,
-- so each page is a short index range scan, however deep you page.
CREATE INDEX jobs_list_idx        ON jobs (api_key_id, created_at DESC, id DESC);
CREATE INDEX jobs_list_status_idx ON jobs (api_key_id, status, created_at DESC, id DESC);
