-- Failure rate per job type over the last hour, from the attempts history.
-- 100.0 (not 100) forces decimal division; integer division would give 0.
SELECT j.type,
       count(*) FILTER (WHERE a.outcome = 'failed') AS failed,
       count(*)                                     AS total,
       round(100.0 * count(*) FILTER (WHERE a.outcome = 'failed') / count(*), 1) AS failure_pct
FROM job_attempts a
JOIN jobs j ON j.id = a.job_id
WHERE a.started_at > now() - interval '1 hour'
  AND a.outcome IS NOT NULL      -- attempts still running have no outcome yet
GROUP BY j.type
ORDER BY failure_pct DESC;
