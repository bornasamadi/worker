---
"graphile-worker": patch
---

Fix bug where a job that finished after its lock was reset could delete the
newer attempt another worker pool had since started, or a replacement payload
queued for the same `job_key`.
