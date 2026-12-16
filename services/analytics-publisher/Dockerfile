FROM python:3.12-slim-trixie@sha256:5e2bdb1b0d542d5039cffb8181c65930093949194a65c365dfb1b0fe13a4fa5b
# DSA-6613-1, DSA-6657-1, DSA-6682-1 and CVE-2026-150246 are available in trixie-security before the upstream base rebuild.
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        libc-bin=2.41-12+deb13u6 \
        libc6=2.41-12+deb13u6 \
        login.defs=1:4.17.5-0+deb13u1 \
        passwd=1:4.17.5-0+deb13u1 \
        zlib1g=1:1.3.dfsg+really1.3.1-1+deb13u1 \
        libzstd1=1.5.7+dfsg-1+deb13u1 \
        libssl3t64=3.5.10-1~deb13u1 \
        openssl=3.5.10-1~deb13u1 \
        openssl-provider-legacy=3.5.10-1~deb13u1 \
    && rm -rf /var/lib/apt/lists/*
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 HOME=/tmp DAGSTER_HOME=/opt/dagster
WORKDIR /app
COPY requirements.lock ./
RUN pip install --no-cache-dir --require-hashes -r requirements.lock
COPY . .
RUN python install_extensions.py
USER 10001:10001
ENTRYPOINT ["python"]
