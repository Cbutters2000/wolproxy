wolproxy
========

A small FastAPI proxy that wakes a sleeping Windows LM Studio host with
Wake-on-LAN, waits for it to answer, then forwards your requests (including
streamed chat completions) to it. Point your client at the proxy instead
of at LM Studio directly.

Why it exists
-------------
The host sleeps on Windows' input-idle timer. Network traffic and GPU
work do not reset that timer, so a long generation can freeze mid-stream
when the box falls asleep. The proxy fixes both halves of the problem:

  1. Resume after idle: every new request sends a magic packet and waits
     for the backend before forwarding. No streaming data is needed to
     detect activity -- the proxy sees the request before the backend does.
  2. Mid-stream sleep: while a request/stream is in flight, a background
     loop sends a magic packet every KEEPALIVE_INTERVAL (default 3
     minutes). If the host slept, the next packet wakes it and generation
     resumes. When nothing is active, poking stops and the host sleeps
     normally.

Requirements
------------
  * A Windows host running LM Studio (or any HTTP backend) that wakes
    from sleep on a magic packet -- verify WoL-from-sleep specifically,
    not just WoL from shutdown; they are different settings.
  * The proxy host on the same LAN (broadcast domain) as the target.
  * Docker, or Python 3.11+ to run main.py directly.

Configuration
-------------
Set these environment variables (LM_STUDIO_IP and LM_STUDIO_MAC are
required; the proxy refuses to start without them):

  LM_STUDIO_IP                IP of the LM Studio host
  LM_STUDIO_MAC               MAC address of the LM Studio host
  LM_STUDIO_PORT              default 1234
  WAKE_TIMEOUT                default 180 (seconds to wait for backend)
  STREAM_IDLE_TIMEOUT         default 300 (seconds without upstream bytes)
  KEEPALIVE_INTERVAL          default 180 (seconds between WoL pokes
                              while active)
  KEEPALIVE_CHECK_INTERVAL    default 30 (seconds between loop checks)
  KEEPALIVE_IDLE_GRACE        default 120 (seconds after last activity
                              before keepalive stops)
  LOG_LEVEL                   default INFO

Run with Docker
---------------
  docker build -t wolproxy .
  docker run --rm -p 31234:31234 \
    -e LM_STUDIO_IP=192.168.1.50 \
    -e LM_STUDIO_MAC=AA:BB:CC:DD:EE:FF \
    wolproxy

Then point your client at http://<proxy-host>:31234/v1/... instead of
http://<lm-studio-host>:1234/v1/...

Run without Docker
------------------
  pip install -r requirements.txt
  LM_STUDIO_IP=192.168.1.50 LM_STUDIO_MAC=AA:BB:CC:DD:EE:FF python main.py

The app listens on port 31234.

Endpoints
---------
  GET /health                 proxy status: in-flight count, time since
                              last activity and last WoL
  /{any path}                 forwarded to the backend after a wake check
                              (GET, POST, PUT, DELETE, OPTIONS, PATCH)

Notes / caveats
---------------
  * WoL from sleep must be enabled on the target (magic-packet wake plus
    wake timers / NIC power state). A packet to an already-awake machine
    is harmless, which is why periodic poking is safe.
  * Your client should wait longer than KEEPALIVE_INTERVAL + wake time
    before giving up on a request, or retry it -- otherwise a request
    that resumes after a sleep may look like a timeout to the client.
  * The periodic poke only covers in-flight requests. If a client opens
    a connection and then goes quiet, no new signal arrives; rely on the
    per-request wake when it next sends a request.
