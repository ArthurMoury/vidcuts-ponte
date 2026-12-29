FROM node:22-slim

RUN apt-get update && apt-get install -y --no-install-recommends \
    ffmpeg \
    python3 \
    python3-venv \
    ca-certificates \
  && rm -rf /var/lib/apt/lists/*

RUN python3 -m venv /opt/ytdlp \
  && /opt/ytdlp/bin/pip install --no-cache-dir --upgrade "yt-dlp[default]"

WORKDIR /app
COPY server.mjs ./server.mjs

ENV PATH="/opt/ytdlp/bin:${PATH}"
ENV PORT=4417

EXPOSE 4417

CMD ["node", "server.mjs"]
