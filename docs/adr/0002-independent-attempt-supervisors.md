---
status: accepted
---

# Run each Attempt under an independent supervisor

Each active Attempt runs under a dedicated supervisor process that owns its Runner process tree, Output capture, control channel, and atomic terminal packet, while only the Queue daemon owns durable Queue transitions. The extra process lets active work survive daemon restarts and later reconnect without guessing from a reused PID or losing exit status, Output, and Cancellation control; a supervisor never schedules, retries, interprets service results, or writes SQLite.
