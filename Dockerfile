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
    libcairo2 \
    libpango-1.0-0 \
    libpangocairo-1.0-0 \
    libjpeg62-turbo \
    libgif7 \
    libpixman-1-0 \
    libfontconfig1 \
    && rm -rf /var/lib/apt/lists/*

# Create non-root user (required by Hugging Face Spaces)
RUN useradd -m -u 1000 user
WORKDIR /home/user/app

COPY --chown=user:user requirements.txt .
RUN pip install --no-cache-dir --upgrade pip \
    && pip install --no-cache-dir -r requirements.txt

# PO-token provider plugin: fixes "only storyboard / no downloadable formats" on datacenter IPs.
# Every step is allowed to fail: the bot then simply runs without it.
RUN pip install --no-cache-dir "bgutil-ytdlp-pot-provider==2.0.2" \
    || echo "WARNING: could not install the PO token plugin; continuing without it"

COPY --chown=user:user bot.py .
RUN mkdir -p /tmp/ytdl && chown -R user:user /tmp/ytdl

USER user

# Provider script (runs with Deno, started by yt-dlp only when needed). Version must match the plugin.
RUN ( cd /home/user \
    && curl -fsSL "https://github.com/Brainicism/bgutil-ytdlp-pot-provider/archive/refs/tags/2.0.2.tar.gz" | tar xz \
    && mv bgutil-ytdlp-pot-provider-2.0.2 bgutil-ytdlp-pot-provider \
    && cd bgutil-ytdlp-pot-provider/server \
    && deno install --allow-scripts=npm:canvas --frozen ) \
    || echo "WARNING: could not set up the PO token script; continuing without it"

EXPOSE 7860

CMD ["python", "bot.py"]
