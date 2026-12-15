# Emery tier-3 standby node for Render FREE web service (512 MB / 0.1 vCPU). Public repo: protocol code only. The watcher code arrives as a Render secret file.
FROM python:3.12-slim
RUN apt-get update && apt-get install -y --no-install-recommends ffmpeg libgl1 libglib2.0-0 ca-certificates curl && rm -rf /var/lib/apt/lists/*
RUN pip install --no-cache-dir faster-whisper==1.1.1 rapidocr_onnxruntime pillow yt-dlp requests paho-mqtt==2.1.0 cryptography numpy
ENV HF_HOME=/opt/hf PYTHONUNBUFFERED=1 MALLOC_ARENA_MAX=2 OMP_NUM_THREADS=1
RUN python -c "from faster_whisper import WhisperModel; WhisperModel('tiny.en',device='cpu',compute_type='int8')" && python -c "from rapidocr_onnxruntime import RapidOCR; RapidOCR()"
COPY app/ /app/
EXPOSE 10000
CMD ["bash","/app/entry.sh"]
