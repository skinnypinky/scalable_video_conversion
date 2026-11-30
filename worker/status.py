import json
import os
import uuid
from pathlib import Path
from datetime import datetime, timezone

STATUS_DIR = Path("tests/videos/status")


def update_status(job_id, status):
    STATUS_DIR.mkdir(parents=True, exist_ok=True)

    data = {
        "job_id": job_id,
        "status": status,
        "updated_at": datetime.now(timezone.utc).isoformat()
    }

    path = STATUS_DIR / f"{job_id}.json"
    temp = STATUS_DIR / f"{job_id}.{uuid.uuid4()}.tmp"

    temp.write_text(json.dumps(data, indent=4))
    os.replace(temp, path)

