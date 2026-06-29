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
            const [waiting, delayed, dead, active, completed, failed] = await Promise.allSettled([
                this.redis.llen(this.keys.waiting()),
                this.redis.zcard(this.keys.delayed()),
                this.redis.llen(this.keys.dead()),
                this.redis.llen(this.keys.active()),
                this.redis.get(this.keys.completedCount()),
                this.redis.get(this.keys.failedCount())
            ])

            const numberValue = (result: PromiseSettledResult<number>) =>
                result.status === 'fulfilled' ? result.value : null;

            return {
                waiting: numberValue(waiting),
                delayed: numberValue(delayed),
                dead: numberValue(dead),
                active: numberValue(active),
                completed: completed.status === 'fulfilled' ? parseInt(completed.value ?? '0') : null,
                failed: failed.status === 'fulfilled' ? parseInt(failed.value ?? '0') : null,
            }
        } catch (error) {
            console.error('Error while fetching the status of queues: ', error);
            throw new Error('Error while fetching status from redis');
        }
    }

    async getJobs(status: JobStatus, limit: number = 50): Promise<JobData[]> {
        try {
            let jobs: string[] = [];
            switch (status) {
                case 'waiting':
                    // List
                    jobs = await this.redis.lrange(this.keys.waiting(), 0, limit - 1);
                    break;
                case 'active':
                    // List
                    jobs = await this.redis.lrange(this.keys.active(), 0, limit - 1);
                    break;
                case 'delayed':
                    // Sorted Set
                    jobs = await this.redis.zrange(this.keys.delayed(), 0, limit - 1);
                    break;
                case 'dead':
                    // List
                    jobs = await this.redis.lrange(this.keys.dead(), 0, limit - 1);
                    break;
            }

            const results = await Promise.allSettled(jobs.map(jobId => this.getJob(jobId)));
            return results.reduce<JobData[]>((jobList, result) => {
                if (result.status === 'fulfilled' && result.value) {
                    jobList.push(result.value);
                }
                return jobList;
            }, []);
        } catch (error) {
            console.error('Error while fetching jobs from queue: ', error);
            throw new Error('Error while fetching jobs from queue');
        }
    }
};
