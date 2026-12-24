FROM python:3.11-slim-bookworm
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PLAYWRIGHT_BROWSERS_PATH=/opt/browsers \
    DATA_DIR=/data HOST=0.0.0.0 SHARE_HOST=0.0.0.0
WORKDIR /studio
COPY requirements.txt .
RUN apt-get update && apt-get install -y --no-install-recommends 7zip ffmpeg megatools libatomic1 \
    && pip install --no-cache-dir -r requirements.txt \
    && python -m playwright install --with-deps chromium firefox \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --create-home --uid 10001 studio \
    && install -d -m 0700 -o studio -g studio /data
COPY app/ app/
USER studio
EXPOSE 8000 8001
CMD ["python", "-m", "app.server"]
