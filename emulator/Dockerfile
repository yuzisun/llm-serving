FROM mirror.gcr.io/library/python:3.12-slim
WORKDIR /app
# KV-cache events (optional at runtime, enabled with EMU_KV_EVENTS_PORT): pinned to the versions in uv.lock
RUN pip install --no-cache-dir pyzmq==27.3.0 msgpack==1.2.4
COPY emulator/ /app/emulator/
RUN useradd -u 1000 app
USER 1000
EXPOSE 8000 5557
ENTRYPOINT ["python", "-m", "emulator.server", "--port", "8000"]
