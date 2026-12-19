import type { DbJob, WorkerPool } from "../src/interfaces.ts";
import { processSharedOptions } from "../src/lib.ts";
import { batchCompleteJobs } from "../src/sql/completeJobs.ts";
import {
  ESCAPED_GRAPHILE_WORKER_SCHEMA,
  reset,
  withPgPool,
} from "./helpers.ts";

const options = {};

test.each([
  ["one job without a queue", 1, null],
  ["several jobs without a queue", 3, null],
  ["jobs with a queue", 2, "q1"],
])(
  "a late completeJob doesn't delete a job another worker has locked (%s)",
  (_label, jobCount, queueName) =>
    withPgPool(async (pgPool) => {
      await reset(pgPool, options);
      const compiledSharedOptions = processSharedOptions(options);
      const pool = (id: string) =>
        ({ id, nudge() {} }) as unknown as WorkerPool;
      const withPgClient = <T>(cb: (client: any) => Promise<T>) => cb(pgPool);

      for (let i = 0; i < jobCount; i++) {
        await pgPool.query(
          `select ${ESCAPED_GRAPHILE_WORKER_SCHEMA}.add_job('job1', '{}'::json, $1::text)`,
          [queueName],
        );
      }
      const lock = async (poolId: string, attempts: number) => {
        const { rows } = await pgPool.query<DbJob>(
          `update ${ESCAPED_GRAPHILE_WORKER_SCHEMA}._private_jobs
           set locked_by = $1, locked_at = now(), attempts = $2
           returning *`,
          [poolId, attempts],
        );
        await pgPool.query(
          `update ${ESCAPED_GRAPHILE_WORKER_SCHEMA}._private_job_queues
           set locked_by = $1, locked_at = now()`,
          [poolId],
        );
        return rows;
      };
      const remaining = async () => {
        const { rows } = await pgPool.query(
          `select count(*)::int as n from ${ESCAPED_GRAPHILE_WORKER_SCHEMA}._private_jobs`,
        );
        return rows[0].n;
      };

      // Worker 1 is slow. Its lock is reset and worker 2 starts attempt 2.
      const attempt1 = await lock("pool_1", 1);
      const attempt2 = await lock("pool_2", 2);

      // Worker 1 finishes late. Attempt 2 must survive.
      await batchCompleteJobs(
        compiledSharedOptions,
        withPgClient,
        pool("pool_1"),
        attempt1,
      );
      expect(await remaining()).toBe(jobCount);

      // Worker 2 completing its own attempt still works.
      await batchCompleteJobs(
        compiledSharedOptions,
        withPgClient,
        pool("pool_2"),
        attempt2,
      );
      expect(await remaining()).toBe(0);
    }),
);

describe("a job whose lock or key changed while it ran", () => {
  const setup = async (pgPool: any, queueName: string | null) => {
    await reset(pgPool, options);
    const compiledSharedOptions = processSharedOptions(options);
    const workerPool = { id: "pool_1", nudge() {} } as unknown as WorkerPool;
    const withPgClient = <T>(cb: (client: any) => Promise<T>) => cb(pgPool);
    await pgPool.query(
      `select ${ESCAPED_GRAPHILE_WORKER_SCHEMA}.add_job('job1', '{}'::json, queue_name := $1::text, job_key := 'k')`,
      [queueName],
    );
    const { rows } = await pgPool.query(
      `update ${ESCAPED_GRAPHILE_WORKER_SCHEMA}._private_jobs
       set locked_by = 'pool_1', locked_at = now(), attempts = 1
       returning *`,
    );
    await pgPool.query(
      `update ${ESCAPED_GRAPHILE_WORKER_SCHEMA}._private_job_queues
       set locked_by = 'pool_1', locked_at = now()`,
    );
    const complete = () =>
      batchCompleteJobs(
        compiledSharedOptions,
        withPgClient,
        workerPool,
        rows as DbJob[],
      );
    const count = async (sql: string) =>
      (
        await pgPool.query(
          `select count(*)::int as n from ${ESCAPED_GRAPHILE_WORKER_SCHEMA}.${sql}`,
        )
      ).rows[0].n;
    return { complete, count };
  };

  test.each([null, "q1"])(
    "is still completed after its job_key is replaced (queue %s)",
    (queueName) =>
      withPgPool(async (pgPool) => {
        const { complete, count } = await setup(pgPool, queueName);
        // Replacing a running job leaves it to finish, and queues a new one
        await pgPool.query(
          `select ${ESCAPED_GRAPHILE_WORKER_SCHEMA}.add_job('job1', '{"v":2}'::json, queue_name := $1::text, job_key := 'k')`,
          [queueName],
        );
        await complete();
        expect(await count("_private_jobs where locked_by is not null")).toBe(
          0,
        );
        if (queueName) {
          expect(
            await count("_private_job_queues where locked_by is not null"),
          ).toBe(0);
        }
      }),
  );

  test.each([null, "q1"])(
    "is still completed after unsafe_dedupe hits its job_key (queue %s)",
    (queueName) =>
      withPgPool(async (pgPool) => {
        const { complete, count } = await setup(pgPool, queueName);
        // unsafe_dedupe bumps the revision of the running job
        await pgPool.query(
          `select ${ESCAPED_GRAPHILE_WORKER_SCHEMA}.add_job('job1', '{}'::json, queue_name := $1::text, job_key := 'k', job_key_mode := 'unsafe_dedupe')`,
          [queueName],
        );
        await complete();
        expect(await count("_private_jobs")).toBe(0);
        expect(
          await count("_private_job_queues where locked_by is not null"),
        ).toBe(0);
      }),
  );

  test("is still completed after its job_key is removed", () =>
    withPgPool(async (pgPool) => {
      const { complete, count } = await setup(pgPool, null);
      await pgPool.query(
        `select ${ESCAPED_GRAPHILE_WORKER_SCHEMA}.remove_job('k')`,
      );
      await complete();
      expect(await count("_private_jobs")).toBe(0);
    }));

  test("is completed when its lock was reset and nobody picked it up", () =>
    withPgPool(async (pgPool) => {
      const { complete, count } = await setup(pgPool, null);
      await pgPool.query(
        `update ${ESCAPED_GRAPHILE_WORKER_SCHEMA}._private_jobs set locked_by = null, locked_at = null`,
      );
      await complete();
      expect(await count("_private_jobs")).toBe(0);
    }));

  test("is not completed when its payload was replaced after a lock reset", () =>
    withPgPool(async (pgPool) => {
      const { complete, count } = await setup(pgPool, null);
      await pgPool.query(
        `update ${ESCAPED_GRAPHILE_WORKER_SCHEMA}._private_jobs set locked_by = null, locked_at = null`,
      );
      await pgPool.query(
        `select ${ESCAPED_GRAPHILE_WORKER_SCHEMA}.add_job('job1', '{"v":2}'::json, job_key := 'k')`,
      );
      await complete();
      expect(await count("_private_jobs")).toBe(1);
    }));
});
