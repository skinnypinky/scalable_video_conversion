import { runUpload } from './upload-helper.js';

const num = (name, def) => Number(__ENV[name] || def);

const DURATION_MIN = num('DURATION_MIN', 240);
const WARMUP_MIN = num('WARMUP_MIN', 5);
const BURST_EVERY_MIN = num('BURST_EVERY_MIN', 30);
const BURST_JOBS = num('BURST_JOBS', 20);
const BURST_VUS = num('BURST_VUS', 6);
const TAIL_MIN = num('TAIL_MIN', 20);

const scenarios = {
    base_load: {
        executor: 'constant-vus',
        vus: num('VUS', 2),
        duration: `${DURATION_MIN}m`,
        gracefulStop: '5m',
        exec: 'run',
    },
};

// One burst every BURST_EVERY_MIN, none in the warmup or the tail.
for (let t = WARMUP_MIN, i = 1; t <= DURATION_MIN - TAIL_MIN; t += BURST_EVERY_MIN, i++) {
    scenarios[`burst_${i}`] = {
        executor: 'shared-iterations',
        vus: BURST_VUS,
        iterations: BURST_JOBS,
        maxDuration: '20m',
        startTime: `${t}m`,
        gracefulStop: '5m',
        exec: 'run',
    };
}

export const options = {
    scenarios,
    thresholds: {
        jobs_completed: ['count>0'],
        jobs_failed: ['count==0'],
        checks: ['rate>0.95'],
        http_req_failed: ['rate<0.01'],
        jobs_timed_out: ['count==0'],
        // Looser than your 60 s: a 20-job burst queues behind 3 workers.
        job_completion_time: ['p(95)<180000'],
    },
};

export function run() {
    runUpload();
}