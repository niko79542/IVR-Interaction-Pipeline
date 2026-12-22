-- duration anomolies and tail drift

SELECT
  event_date,
  COUNT(*) AS n,
  COUNT_IF(duration_sec < 0) AS negative_dur,
  COUNT_IF(duration_sec > 14400) AS over_4h_dur,
  APPROX_PERCENTILE(duration_sec, 0.99) AS p99_dur,
  MAX(duration_sec) AS max_dur
FROM clean_events
GROUP BY event_date
ORDER BY event_date;

-- state replay and clock-contradiction 

SELECT
  event_id,
  version,
  reprocessed,
  event_ts,
  processed_at
FROM clean_events
WHERE reprocessed = TRUE
  AND processed_at < event_ts;


-- partition skew and tiny file / sparse bucket check

SELECT
  event_date,
  channel,
  COUNT(*) AS row_count,
  COUNT(DISTINCT session_id) AS sessions
FROM clean_events
GROUP BY event_date, channel
HAVING COUNT(*) < 100
ORDER BY row_count ASC;

-- "how do you verify a replay?", name the three layers in order: (1) uniqueness + null invariants, (2) FULL OUTER JOIN / EXCEPT on touched partitions, and (3) a negative check on untouched partitions + tail/distribution stats.

-- High-ROI (Worth Drilling Cold)

--     Deduplication & tie-breaking (ROW_NUMBER() / QUALIFY): Arguably the #1 practical pattern. Expect follow-ups on late arrivals, out-of-order versions, and keeping audit visibility instead of blindly deleting.

--     Set diffs & CDC (FULL OUTER JOIN, IS DISTINCT FROM, EXCEPT): Great for proving what was added, dropped, or mutated—and a classic trap if you forget NULL semantics (NULL = NULL is unknown).

--     Conditional / blast-radius aggregations: SUM(CASE WHEN ... THEN ... ELSE 0 END) or FILTER (WHERE ...), plus checking untouched partitions so a fix doesn't cause collateral damage.

--     Duplicate-key & null-invariant checks: COUNT(*) - COUNT(DISTINCT event_id) and GROUP BY ... HAVING COUNT(*) > 1 are simple, but interviewers love asking how you'd isolate which rows broke a constraint.