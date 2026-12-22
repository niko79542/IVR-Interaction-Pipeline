-- count distinct event_id

SELECT
    count(*) as row_count,
    COUNT(DISTINCT event_id) as distinct_events,
    COUNT(*) - COUNT(DISTINCT event_id) as duplicate_rows
FROM clean_events
WHERE event_date = '2026-12-26'

