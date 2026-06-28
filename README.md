# Job Queue

A Redis-backed job queue built from scratch in TypeScript.

This repository is currently in the early core-engine phase. The first piece is the `Queue` class, which can create jobs, store job metadata in Redis, place immediate jobs into a waiting list, place delayed jobs into a sorted set, and return basic queue stats.

## Goals

- Build a small distributed job queue without BullMQ or another queue framework.
- Use Redis primitives directly so the queue internals are easy to understand.
- Support immediate jobs, delayed jobs, worker processing, retries, dead-letter jobs, stall detection, and eventually a dashboard.
- Keep job pickup atomic so multiple workers cannot process the same job.

## Current Status

Implemented:

- Core package skeleton in `packages/core`.
- `Queue` class with Redis key helpers.
- `addJob()` for immediate and delayed jobs.
- `getJob()` for reading job metadata back from Redis.
- `getStats()` for waiting, delayed, active, dead, completed, and failed counts.
- Redis service in `docker-compose.yml`.

Not implemented yet:

- Worker processing loop.
- Scheduler for moving delayed jobs into the waiting queue.
- Stall detector.
- API server.
- Dashboard.
- Tests.

## Architecture Notes

Redis keys currently follow this shape:

```text
job:{jobId}                     Hash
queue:{name}:waiting            List
queue:{name}:active             List
queue:{name}:delayed            Sorted set
queue:{name}:dead               List
queue:{name}:completed:count    String counter
queue:{name}:failed:count       String counter
```

The waiting queue uses FIFO ordering with Redis list ends:

```text
LPUSH queue:{name}:waiting jobId
BLMOVE queue:{name}:waiting queue:{name}:active RIGHT LEFT timeout
```

Jobs are pushed onto the left side of the waiting list. Workers will pop from the right side using `BLMOVE`, so the oldest job is processed first while pickup remains atomic.

## Project Layout

```text
packages/
  core/
    src/
      Queue.ts
      Worker.ts
      types.ts
      index.ts
docker-compose.yml
```

## Prerequisites

- Docker, for local Redis.
- Bun or a TypeScript-capable Node.js workflow for the core package.

## Local Redis

Start Redis:

```bash
docker compose up -d redis
```

Stop Redis:

```bash
docker compose down
```

## Development Notes

The project is not production-ready yet. The implementation is intentionally small and explicit while the queue mechanics are being built out.

Before the first serious milestone, the next useful tasks are:

- Finish `Queue.getJobs()`.
- Add the `Worker` class with `BLMOVE`.
- Add a scheduler for delayed jobs.
- Add basic tests around Redis key behavior and FIFO ordering.
