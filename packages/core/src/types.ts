export type JobStatus = 'waiting' | 'active' | 'delayed' | 'completed' | 'failed' | 'dead'

export interface JobData {
    id: string, // UUID
    name: string,
    payload: string, // JSON Stringify
    status: JobStatus,
    attempts: number,
    maxRetries: number,
    createdAt: number, // Unix ms timestamp
    startedAt: number,
    completedAt: number,
    failedAt: number,
    error: string,
    workerId: string, // UUID
};

export interface JobOptions {
    delay?: number, // delay in ms
    maxRetries?: number, // default 1
}

export interface QueueOptions {
    maxRetries: number, // default Queue level max retry attempts for all jobs
    stallTimeout: number, // ms before a job is considered stalled, default 60000
}