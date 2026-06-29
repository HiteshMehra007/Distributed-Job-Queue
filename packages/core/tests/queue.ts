import Redis from "ioredis";
import { Queue } from "../src/Queue";

const redis = new Redis('redis://localhost:6379');

const emailQueue = new Queue("email", redis, {
    maxRetries: 2,
    stallTimeout: 30000,
});

const job1 = await emailQueue.addJob("normal-email", {
    "to": ["abc@gmail.com", "xyz@gmail.com", "test@gmail.com"],
    "message": "Test message for email",
    "title": "Testing Title"
});

const job2 = await emailQueue.addJob("delayed-email", {
    "to": ["abc@gmail.com", "xyz@gmail.com", "test@gmail.com"],
    "message": "Test message for email",
    "title": "Testing Title"
}, {
    delay: 5000,
});

const jobStats = await emailQueue.getStats();
const waitingJobs = await emailQueue.getJobs('waiting');
const delayedJobs = await emailQueue.getJobs('delayed');

console.log("Job 1: ", job1);
console.log("Job 2: ", job2);
console.log("Stats : ", jobStats);
console.log("Waiting Jobs : ", waitingJobs);
console.log("Delayed Jobs : ", delayedJobs);