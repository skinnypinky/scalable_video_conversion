# scalable_video_conversion
edit

Generate video example:

ffmpeg -f lavfi \
    -i testsrc2=size=1920x1080:rate=30 \
    -t 60 \
    -c:v libx264 \
    -pix_fmt yuv420p \
    tests/videos/test_1080p_60s.mp4
