-- duplicate events

SELECT
  COUNT(*) AS row_count,
  COUNT(DISTINCT event_id) AS distinct_events,
  COUNT(*) - COUNT(DISTINCT event_id) AS duplicate_rows
FROM clean_events
WHERE event_date = DATE '2026-12-22';

-- exact offending 

SELECT event_id, COUNT(*) AS cnt
FROM clean_events
WHERE event_date = DATE '2026-12-22'
GROUP BY event_id
HAVING COUNT(*) > 1
ORDER BY cnt DESC;

