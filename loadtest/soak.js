
import { runUpload } from './upload-helper.js';

export const options = {
    scenarios: {
        video_uploads: {
            executor: 'constant-vus',
            vus: Number(__ENV.VUS || 5),
            duration: __ENV.DURATION || '30m',
            gracefulStop: '2m',
        },
    },

    thresholds: {
        checks: ['rate>0.95'],
        http_req_failed: ['rate<0.01'],
        jobs_timed_out: ['count==0'],
        job_completion_time: ['p(95)<60000'],
    },
};

export default function () {
    runUpload();
}
