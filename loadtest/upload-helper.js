
import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter, Trend } from 'k6/metrics';

const BASE_URL = __ENV.BASE_URL || 'http://localhost:8000';
const VIDEO_PATH = __ENV.VIDEO_PATH || './sample.mp4';
const POLL_INTERVAL = Number(__ENV.POLL_INTERVAL || 1);
const JOB_TIMEOUT = Number(__ENV.JOB_TIMEOUT || 120);

export const jobCompletionTime = new Trend('job_completion_time');
export const jobEndToEndTime = new Trend('job_end_to_end_time');
export const videoUploadDuration = new Trend('video_upload_duration');

export const jobsCompleted = new Counter('jobs_completed');
export const jobsTimedOut = new Counter('jobs_timed_out');
export const jobsFailed = new Counter('jobs_failed');

const video = open(VIDEO_PATH, 'b');

const THINK_TIME = Number(__ENV.THINK_TIME || 0);

if (!Number.isFinite(THINK_TIME) || THINK_TIME < 0) {
    throw new Error('THINK_TIME must be a non-negative number of seconds');
}

export function runUpload() {
    try {
        return executeUpload();
    } finally {
        if (THINK_TIME > 0) {
            sleep(THINK_TIME);
        }
    }
}

function executeUpload() {
    jobsCompleted.add(0);
    jobsFailed.add(0);
    jobsTimedOut.add(0);

    const endToEndStart = Date.now();

    // Upload video
    const uploadStart = Date.now();

    const response = http.post(
        `${BASE_URL}/upload`,
        {
            file: http.file(video, 'sample.mp4', 'video/mp4'),
        }
    );

    videoUploadDuration.add(Date.now() - uploadStart);

    const uploadOk = check(response, {
        'upload accepted (202)': (r) => r.status === 202,
    });

    if (!uploadOk) {
        jobsFailed.add(1);
        return;
    }

    const body = response.json();

    const jobId = body.job_id;

    const jobStart = Date.now();

    check(jobId, {
        'job ID returned': (id) => Boolean(id),
    });

    if (!jobId) {
        jobsFailed.add(1);
        return;
    }

    // Poll job status
    const deadline = Date.now() + JOB_TIMEOUT * 1000;

    while (Date.now() < deadline) {
        const statusResponse = http.get(
            `${BASE_URL}/status/${jobId}`,
            { tags: { name: 'GET /status/:job_id' } }
        );

        if (statusResponse.status === 200) {
            const status = statusResponse.json().status;

            if (status === 'COMPLETED') {
                const completedAt = Date.now();

                jobCompletionTime.add(completedAt - jobStart);
                jobEndToEndTime.add(completedAt - endToEndStart);

                jobsCompleted.add(1);

                check(status, {
                    'job completed successfully': (s) => s === 'COMPLETED',
                });

                return;
            }

            if (status === 'FAILED') {
                jobsFailed.add(1);
                return;
            }
        }

        sleep(POLL_INTERVAL);
    }

    jobsTimedOut.add(1);
    console.error(`Job ${jobId} timed out`);
}
