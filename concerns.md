

Partitioning around file size limits blast radius (what gets touched) and scan cost.  

DLQ Replay.  Creates a repeatable replicable operation, providing we guard against stale replays against newer state

Replay validation: did the fix restore true totals without duping keps or silently dropping unrelated ones

To Verify:
    - Hash Keys, check before and after
    - SQL FULL OUTER JOIN / EXCEPT (missing, changed, extra IDS)

At 10M Scale:
- Hash on Partitions touched by the replay
- Column level null or distribution checks
- Assert by records where reprocessed= true
