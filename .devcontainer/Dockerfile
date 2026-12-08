# Codespaces image: Python 3.11 + Java 17 (Docker is added by the docker-in-docker feature).
FROM mcr.microsoft.com/devcontainers/python:1-3.11-bookworm

# This base image ships an apt source for Yarn whose signing keys expired in January 2026. Any
# `apt-get update` (ours, and the one inside the docker-in-docker feature) then fails, and Codespaces
# starts in "recovery mode". We do not need Yarn, so remove that source.
RUN rm -f /etc/apt/sources.list.d/yarn.list \
 && apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jdk-headless \
 && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
