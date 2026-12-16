
import { runUpload } from './upload-helper.js';

export const options = {
    scenarios: {
        video_uploads: {
            executor: 'ramping-vus',
            startVUs: 2,
            stages: [
                { duration: '2m', target: 5 },
                { duration: '2m', target: 10 },
                { duration: '2m', target: 15 },
                { duration: '2m', target: 0 },
            ],
            gracefulRampDown: '5m',
            gracefulStop: '5m',
        },
    },

    thresholds: {
        jobs_completed: ['count>0'],
        jobs_failed: ['count==0'],
        checks: ['rate>0.95'],
        http_req_failed: ['rate<0.05'],
        jobs_timed_out: ['count==0'],
    },
};

export default function () {
    runUpload();
}
