FROM mirror.gcr.io/library/python:3.12-slim
WORKDIR /app
COPY emulator/ /app/emulator/
RUN useradd -u 1000 app
USER 1000
EXPOSE 8000
ENTRYPOINT ["python", "-m", "emulator.server", "--port", "8000"]
