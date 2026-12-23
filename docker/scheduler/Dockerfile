FROM docker:28-cli AS docker-cli

FROM python:3.11-slim-bookworm
RUN apt-get update \
    && apt-get install -y --no-install-recommends cron \
    && rm -rf /var/lib/apt/lists/*
COPY --from=docker-cli /usr/local/bin/docker /usr/local/bin/docker
RUN pip install --no-cache-dir happybase==1.3.0 jsonschema==4.23.0
WORKDIR /project
CMD ["bash", "docker/scheduler/start.sh"]
