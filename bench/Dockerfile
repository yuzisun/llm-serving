FROM mirror.gcr.io/library/python:3.12-slim
WORKDIR /app
COPY bench/ /app/bench/
RUN useradd -u 1000 app
USER 1000
ENTRYPOINT ["python", "-m", "bench.loadgen"]
