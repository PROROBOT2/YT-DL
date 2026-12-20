FROM python:3.11-slim

# Deno: yt-dlp ko YouTube JS challenges solve karne ke liye chahiye
COPY --from=denoland/deno:bin /deno /usr/local/bin/deno

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PORT=7860 \
    HOME=/home/user \
    TMP_DIR=/tmp/ytdl

# Install ffmpeg and certificates for yt-dlp + media merging/splitting
RUN apt-get update && apt-get install -y --no-install-recommends \
    ffmpeg \
    ca-certificates \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Create non-root user (required by Hugging Face Spaces)
RUN useradd -m -u 1000 user
WORKDIR /home/user/app

COPY --chown=user:user requirements.txt .
RUN pip install --no-cache-dir --upgrade pip \
    && pip install --no-cache-dir -r requirements.txt

COPY --chown=user:user bot.py .
RUN mkdir -p /tmp/ytdl && chown -R user:user /tmp/ytdl

USER user

EXPOSE 7860

CMD ["python", "bot.py"]
