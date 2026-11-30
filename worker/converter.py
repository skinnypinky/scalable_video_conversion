import subprocess
import sys
import time
from pathlib import Path


def convert_video(input_path, output_path):
    start_time = time.perf_counter()

    Path(output_path).parent.mkdir(
        parents=True, exist_ok=True
    )

    print(f"Converting {input_path}...")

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
            output_path,
        ],
        check=True,
        timeout=600,
    )

    duration = time.perf_counter() - start_time

    print(f"Conversion completed in {duration:.2f} seconds")
    print(f"Output: {output_path}")


if __name__ == "__main__":
    convert_video(sys.argv[1], sys.argv[2])

