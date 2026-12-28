# WoL proxy for LM Studio / local LLM backends
FROM python:3.11-slim

WORKDIR /app

# Copy our files in
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY main.py .

# Run as a non-root user
RUN useradd --create-home --uid 10001 wolproxy
USER wolproxy

# App listens on port 31234
EXPOSE 31234

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:31234/health', timeout=4)"

CMD ["python", "main.py"]
