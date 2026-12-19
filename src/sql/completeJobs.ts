import type { DbJob, WithPgClient, WorkerPool } from "../interfaces.ts";
import type { CompiledSharedOptions } from "../lib.ts";

const manualPrepare = false;

export async function batchCompleteJobs(
  compiledSharedOptions: CompiledSharedOptions,
  withPgClient: WithPgClient,
  workerPool: WorkerPool,
  jobs: ReadonlyArray<DbJob>,
): Promise<void> {
  const poolId = workerPool.id;
  const {
    escapedWorkerSchema,
    workerSchema,
    resolvedPreset: {
      worker: { preparedStatements },
    },
  } = compiledSharedOptions;

  // A late completion must not delete a job another pool has since locked, or a
  // replacement payload queued after the lock was reset (revision changed).
  // While we still hold the lock, the job is ours to complete.
  const jobIdsWithoutQueue: string[] = [];
  const revisionsWithoutQueue: number[] = [];
  const jobIdsWithQueue: string[] = [];
  const revisionsWithQueue: number[] = [];
  for (const job of jobs) {
    if (job.job_queue_id != null) {
      jobIdsWithQueue.push(job.id);
      revisionsWithQueue.push(job.revision);
    } else {
      jobIdsWithoutQueue.push(job.id);
      revisionsWithoutQueue.push(job.revision);
    }
  }

  if (jobIdsWithQueue.length > 0) {
    await withPgClient((client) =>
      client.query({
        text: `\
with j as (
delete from ${escapedWorkerSchema}._private_jobs as jobs
using unnest($1::bigint[], $2::int[]) n(id, revision)
where jobs.id = n.id and (jobs.locked_by = $3::text or (jobs.locked_by is null and jobs.revision = n.revision))
returning *
)
update ${escapedWorkerSchema}._private_job_queues as job_queues
set locked_by = null, locked_at = null
from j
where job_queues.id = j.job_queue_id and job_queues.locked_by = $3::text;`,
        values: [jobIdsWithQueue, revisionsWithQueue, poolId],
        name: !preparedStatements
          ? undefined
          : `complete_job_q/${workerSchema}`,
      }),
    );
  }
  if (jobIdsWithoutQueue.length === 1) {
    await withPgClient((client) =>
      client.query({
        text: `\
delete from ${escapedWorkerSchema}._private_jobs as jobs
where id = $1::bigint and (locked_by = $2::text or (locked_by is null and revision = $3::int))`,
        values: [jobIdsWithoutQueue[0], poolId, revisionsWithoutQueue[0]],
        name: !preparedStatements ? undefined : `complete_job/${workerSchema}`,
      }),
    );
  } else if (jobIdsWithoutQueue.length > 1) {
    if (manualPrepare) {
      await withPgClient((client) =>
        client.query({
          text: `\
prepare gwcj (bigint) as delete from ${escapedWorkerSchema}._private_jobs where id = $1;
${jobIdsWithoutQueue.map((id) => `execute gwcj(${id});`).join("\n")}
deallocate gwcj;`,
        }),
      );
    } else {
      await withPgClient((client) =>
        client.query({
          text: `\
delete from ${escapedWorkerSchema}._private_jobs as jobs
using unnest($1::bigint[], $2::int[]) n(id, revision)
where jobs.id = n.id and (jobs.locked_by = $3::text or (jobs.locked_by is null and jobs.revision = n.revision))`,
          values: [jobIdsWithoutQueue, revisionsWithoutQueue, poolId],
          name: !preparedStatements
            ? undefined
            : `complete_jobs/${workerSchema}`,
        }),
      );
    }
  }

  // Avoid slow drain of named queues by nudging now lock is released
  if (jobIdsWithQueue.length > 0) {
    workerPool.nudge(jobIdsWithQueue.length);
  }
}
