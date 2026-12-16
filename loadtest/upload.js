
import { runUpload } from './upload-helper.js';

export const options = {
    scenarios: {
        video_uploads: {
            executor: 'constant-vus',
            vus: Number(__ENV.VUS || 5),
            duration: __ENV.DURATION || '1m',
            gracefulStop: '5m',
        },
    },

    thresholds: {
        jobs_completed: ['count>0'],
        jobs_failed: ['count==0'],
        checks: ['rate>0.95'],
        http_req_failed: ['rate<0.05'],
        job_completion_time: ['p(95)<60000'],
        video_upload_duration: ['p(95)<2000'],
        jobs_timed_out: ['count==0'],
    },
};

export default function () {
    runUpload();
}
