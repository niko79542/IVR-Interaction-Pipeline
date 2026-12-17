# Choosing one record per event ID

The pipeline quarantines invalid records before ranking. A malformed correction therefore leaves a valid original eligible to win.

For each `event_id` in the input batch, the pipeline keeps the first valid record under this ordering.

```sql
ORDER BY COALESCE(payload.reprocessed, false) DESC,
         event_ts DESC, duration_sec DESC, session_id ASC,
         channel ASC, event_type ASC, to_json(payload) ASC
```

In this simulation, a correction can fix the recorded time itself. For example, a flagged correction at 10:15 replaces an original at 10:30. Missing and false flags have equal priority. When two corrections compete, the later event timestamp wins. Duration and the remaining fields break ties consistently across input orders. Identical copies produce the same output row.

The generator emits at most one correction per event and uses it to compute expected metrics before shuffling. The tests also exercise multiple corrections for a single event.

## Limits

This policy assumes flagged corrections are authoritative. The source has no version or processing sequence, so the pipeline cannot tell which correction was issued last or distinguish a stale flagged replay from a newer unflagged update. A source with reliable revision numbers could rank those first.
