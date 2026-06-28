import Redis from 'ioredis';
import { v4 as uuidv4 } from 'uuid';
import type { QueueOptions, JobStatus, JobData, JobOptions } from './types';

export class Queue {
    public name: string;
    private redis: Redis;
    private options: Required<QueueOptions>;

    keys = {
        waiting: () => `queue:${this.name}:waiting`,
        delayed: () => `queue:${this.name}:delayed`,
        dead: () => `queue:${this.name}:dead`,
        active: () => `queue:${this.name}:active`,
        job: (id: string) => `job:${id}`,
        completedCount: () => `queue:${this.name}:completed:count`,
        failedCount: () => `queue:${this.name}:failed:count`,
    }

    constructor(name: string, redis: Redis, options: QueueOptions) {
        this.name = name;
        this.redis = redis;
        this.options = {
            maxRetries: options.maxRetries ?? 1,
            stallTimeout: options.stallTimeout ?? 60000,
        };
    }

    async addJob(jobName: string, payload: object, jobOptions: JobOptions = {}): Promise<JobData> {
        const id = uuidv4();
        const now = Date.now();
        const delay = jobOptions?.delay ?? 0;
        const maxRetries = jobOptions?.maxRetries ?? this.options.maxRetries ?? 1;
        const status: JobStatus = delay > 0 ? 'delayed' : 'waiting';
        const runAt = now + delay;
        const jobData = {
            id,
            name: jobName,
            payload: JSON.stringify(payload),
            status,
            attempts: 0,
            maxRetries,
            createdAt: now,
            startedAt: 0,
            completedAt: 0,
            failedAt: 0,
            error: '',
            workerId: '',
        };
        // TODO: Add try catch
        // Insert job in required queue
        // MULTI/EXEC - Either all LPUSH/ZADD, HSET succed or both fails
        const pipeline = this.redis.multi();

        // Add job data to redis
        pipeline.hset(this.keys.job(id), jobData);

        if (delay > 0) {
            // Add to sorted set to delayed queue with delayed time as score
            pipeline.zadd(this.keys.delayed(), runAt, id);
        } else {
            // Immediately add job to waiting list with lpush
            pipeline.lpush(this.keys.waiting(), id);
        }

        // TODO: Add try catch and only reurn jobData is case of success throw error inside catch
        await pipeline.exec();

        return jobData;
    }

    async getJob(id: string): Promise<JobData | null> {
        // TODO: Add try catch
        const jobData = await this.redis.hgetall(this.keys.job(id));
        if (!jobData || !jobData.id) return null;
        return {
            ...jobData,
            attempts: parseInt(jobData.attempts ?? '0'),
            maxRetries: parseInt(jobData.maxRetries ?? '1'),
            createdAt: parseInt(jobData.createdAt ?? '0'),
            startedAt: parseInt(jobData.startedAt ?? '0'),
            completedAt: parseInt(jobData.completedAt ?? '0'),
            failedAt: parseInt(jobData.failedAt ?? '0'),
        } as JobData;
    }

    async getStats() {
        // TODO: Add try catch and also fix the cases where one promise fails what will be sent in response?
        const [waiting, delayed, dead, active, completed, failed] = await Promise.allSettled([
            this.redis.llen(this.keys.waiting()),
            this.redis.zcard(this.keys.delayed()),
            this.redis.llen(this.keys.dead()),
            this.redis.llen(this.keys.active()),
            this.redis.get(this.keys.completedCount()),
            this.redis.get(this.keys.failedCount())
        ])

        const numberValue = (result: PromiseSettledResult<number>) =>
            result.status === 'fulfilled' ? result.value : 0;

        return {
            waiting: numberValue(waiting),
            delayed: numberValue(delayed),
            dead: numberValue(dead),
            active: numberValue(active),
            completed: parseInt(completed.status === 'fulfilled' ? completed.value ?? '0' : '0'),
            failed: parseInt(failed.status === 'fulfilled' ? failed.value ?? '0' : '0'),
        }
    }

    async getJobs(status: JobStatus, limit: number = 50) {
        // TODO: This function find and returns the job based on status and limit (Implement later)
    }
};
