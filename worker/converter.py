import os
import subprocess
import sys
import time
import uuid
from pathlib import Path


def convert_video(input_path, output_path):
    start_time = time.perf_counter()

    output = Path(output_path)
    output.parent.mkdir(parents=True, exist_ok=True)

    temporary = output.with_name(
        f".{output.stem}.{uuid.uuid4().hex}.tmp{output.suffix}"
    )

    print(f"Converting {input_path}...", flush=True)

    try:
        subprocess.run(
            [
                "ffmpeg",
                "-hide_banner",
                "-loglevel", "error",
                "-nostdin",
                "-y",
                "-i", input_path,
                "-c:v", "libvpx-vp9",
                "-crf", "32",
                "-b:v", "0",
                "-c:a", "libopus",
                str(temporary),
            ],
            check=True,
            timeout=600,
        )

        os.replace(temporary, output)

    finally:
        temporary.unlink(missing_ok=True)

    duration = time.perf_counter() - start_time

    print(f"Conversion completed in {duration:.2f} seconds", flush=True)
    print(f"Output: {output_path}", flush=True)


if __name__ == "__main__":
    convert_video(sys.argv[1], sys.argv[2])
