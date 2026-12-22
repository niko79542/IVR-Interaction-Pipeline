-- missing extra or changed_ids

SELECT
  COALESCE(b.event_id, a.event_id) AS event_id,
  CASE
    WHEN b.event_id IS NULL THEN 'ADDED'
    WHEN a.event_id IS NULL THEN 'MISSING'
    WHEN b.version IS DISTINCT FROM a.version
      OR b.duration_sec IS DISTINCT FROM a.duration_sec
      OR b.event_ts IS DISTINCT FROM a.event_ts THEN 'CHANGED'
    ELSE 'UNCHANGED'
  END AS diff_status,
  b.version AS before_version,
  a.version AS after_version,
  b.duration_sec AS before_duration,
  a.duration_sec AS after_duration
FROM clean_events_before b
FULL OUTER JOIN clean_events a
  ON b.event_id = a.event_id
WHERE b.event_date = DATE '2026-12-22'
   OR a.event_date = DATE '2026-12-22'
HAVING diff_status <> 'UNCHANGED';

-- quick set level

SELECT event_id, version, event_ts, duration_sec FROM clean_events_before WHERE event_date = DATE '2026-12-22'
EXCEPT
SELECT event_id, version, event_ts, duration_sec FROM clean_events        WHERE event_date = DATE '2026-12-22';

-- collateral damage guard

SELECT event_date, COUNT(*) AS rows, SUM(duration_sec) AS dur_sum
FROM clean_events_before
WHERE event_date <> DATE '2026-12-22'
GROUP BY event_date
EXCEPT
SELECT event_date, COUNT(*) AS rows, SUM(duration_sec) AS dur_sum
FROM clean_events
WHERE event_date <> DATE '2026-12-22'
GROUP BY event_date;