# ── Keltner ATR Bot  —  Docker Image ─────────────────────────────────────────
#
# Build:   docker build -t keltner-atr-bot .
# Run:     docker run -p 8770:8770 \
#            -v $(pwd)/data:/app/data \
#            -v $(pwd)/settings.json:/app/settings.json \
#            keltner-atr-bot
#
# The dashboard will be available at http://localhost:8770
#   /app/data      persists the OHLCV backtest cache
#   settings.json  holds your Phemex API keys + config — mount it to persist;
#                  it is intentionally NOT baked into the image (see .dockerignore)
# ─────────────────────────────────────────────────────────────────────────────

FROM python:3.12-slim

# System deps
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Install Python dependencies first (better layer caching)
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy project files
COPY bot.py app.py main.py phemex_md.py phemex_ws.py strategy.py backtest.py ./
COPY static/ static/

# Create data directory (will be overridden by volume mount)
RUN mkdir -p data

# Expose dashboard port
EXPOSE 8770

# Health check
HEALTHCHECK --interval=30s --timeout=10s --start-period=15s --retries=3 \
  CMD python -c "import urllib.request; urllib.request.urlopen('http://localhost:8770/api/status')"

# Start the dashboard
CMD ["python", "main.py", "--host", "0.0.0.0", "--port", "8770", "--no-browser"]
