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

        try {
            await pipeline.exec();
            const result = await this.getJob(id);
            if (!result) {
                throw new Error(`Job ${id} was not found after creation`);
            }
            return result;
        } catch (error) {
            console.error(`Error while adding job to queue:`, error);
            throw new Error(`Error while adding job to queue: ${error}`);
        }
    }

    async getJob(id: string): Promise<JobData | null> {
        try {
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
        } catch (error) {
            console.error('Error while fetching the job from redis: ', error);
            throw new Error(`Error while fetching job id: ${id}`);
        }
    }

    async getStats() {
        try {
            const results = await this.redis
                .pipeline()
                .llen(this.keys.waiting())
                .zcard(this.keys.delayed())
                .llen(this.keys.dead())
                .llen(this.keys.active())
                .get(this.keys.completedCount())
                .get(this.keys.failedCount())
                .exec();

            const valueAt = <T>(index: number): T | null => {
                const result = results?.[index] as [Error | null, T] | undefined;
                return result && !result[0] ? result[1] : null;
            };
            const countAt = (index: number): number | null => {
                const result = results?.[index] as [Error | null, string | null] | undefined;
                return result && !result[0] ? parseInt(result[1] ?? '0') : null;
            };

            return {
                waiting: valueAt<number>(0),
                delayed: valueAt<number>(1),
                dead: valueAt<number>(2),
                active: valueAt<number>(3),
                completed: countAt(4),
                failed: countAt(5),
            }
        } catch (error) {
            console.error('Error while fetching the status of queues: ', error);
            throw new Error('Error while fetching status from redis');
        }
    }

    async getJobs(status: JobStatus, limit: number = 50): Promise<JobData[]> {
        try {
            let jobIds: string[] = [];
            switch (status) {
                case 'waiting':
                    // List
                    jobIds = await this.redis.lrange(this.keys.waiting(), 0, limit - 1);
                    break;
                case 'active':
                    // List
                    jobIds = await this.redis.lrange(this.keys.active(), 0, limit - 1);
                    break;
                case 'delayed':
                    // Sorted Set
                    jobIds = await this.redis.zrange(this.keys.delayed(), 0, limit - 1);
                    break;
                case 'dead':
                    // List
                    jobIds = await this.redis.lrange(this.keys.dead(), 0, limit - 1);
                    break;
            }

            const pipeline = this.redis.pipeline();
            for (const jobId of jobIds) {
                pipeline.hgetall(this.keys.job(jobId));
            }

            const results = await pipeline.exec();

            if (!results) return [];

            const jobs: JobData[] = [];
            for (const result of results) {
                const [error, jobData] = result as [Error | null, Record<string, string> | null];
                if (error || !jobData || !jobData.id) continue;

                jobs.push({
                    ...jobData,
                    attempts: parseInt(jobData.attempts ?? '0'),
                    maxRetries: parseInt(jobData.maxRetries ?? '1'),
                    createdAt: parseInt(jobData.createdAt ?? '0'),
                    startedAt: parseInt(jobData.startedAt ?? '0'),
                    completedAt: parseInt(jobData.completedAt ?? '0'),
                    failedAt: parseInt(jobData.failedAt ?? '0'),
                } as JobData);
            }
            return jobs;
        } catch (error) {
            console.error('Error while fetching jobs from queue: ', error);
            throw new Error('Error while fetching jobs from queue');
        }
    }
};
