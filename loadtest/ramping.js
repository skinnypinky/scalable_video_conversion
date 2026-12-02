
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
            gracefulRampDown: '30s',
        },
    },

    thresholds: {
        checks: ['rate>0.95'],
        http_req_failed: ['rate<0.05'],
        jobs_timed_out: ['count==0'],
    },
};

export default function () {
    runUpload();
}
