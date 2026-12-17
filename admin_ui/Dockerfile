# AI-NOTICE:Schema-Version=0.1
# AI-NOTICE:License=AGPL-3.0-or-later
# AI-NOTICE:Project=Ava
# AI-NOTICE:Repository=https://github.com/pi0n00r/Ava

# Stage 1: Build Frontend
FROM node:24-bookworm-slim AS frontend-builder
WORKDIR /app/frontend
COPY admin_ui/frontend/package.json admin_ui/frontend/package-lock.json* ./
# Install all deps including devDependencies for build (vite, typescript, etc.)
RUN npm ci || npm install
ARG CACHEBUST=1
COPY admin_ui/frontend/ .
RUN npm run build
# Note: devDependencies are only in builder stage, not in final image

FROM golang:1.26-bookworm AS docker-plugins
COPY updater/build-docker-plugins.sh /build-docker-plugins.sh
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    GOMAXPROCS=2 sh /build-docker-plugins.sh

# Stage 2: Backend + Runtime
FROM python:3.11-slim-bookworm
WORKDIR /app

# Optimization env vars
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

# Install Docker CLI and Compose plugin for container management
# This allows admin-ui to start/stop/restart ai-engine and local-ai-server
RUN apt-get update && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
    ca-certificates \
    curl \
    git \
    gnupg \
    build-essential \
    python3-dev \
    tzdata \
    gosu \
    sox \
    libsox-fmt-all \
    && install -m 0755 -d /etc/apt/keyrings \
    && curl -fsSL https://download.docker.com/linux/debian/gpg | gpg --dearmor -o /etc/apt/keyrings/docker.gpg \
    && chmod a+r /etc/apt/keyrings/docker.gpg \
    && echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.gpg] https://download.docker.com/linux/debian $(. /etc/os-release && echo "$VERSION_CODENAME") stable" > /etc/apt/sources.list.d/docker.list \
    && apt-get update \
    && apt-get install -y --no-install-recommends docker-ce-cli \
    && apt-get install -y --no-install-recommends --only-upgrade \
        libc6 libc-bin bsdutils libblkid1 libmount1 libsmartcols1 libuuid1 mount util-linux util-linux-extra \
        zlib1g libzstd1 libpam0g libpam-modules libpam-modules-bin libpam-runtime \
    && for package in libc6 libc-bin; do \
        dpkg --compare-versions "$(dpkg-query -W -f='${Version}' "$package")" ge '2.36-9+deb12u15' || exit 1; \
    done \
    && for package in bsdutils libblkid1 libmount1 libsmartcols1 libuuid1 mount util-linux util-linux-extra; do \
        minimum='2.38.1-5+deb12u4'; \
        if [ "$package" = bsdutils ]; then minimum="1:$minimum"; fi; \
        dpkg --compare-versions "$(dpkg-query -W -f='${Version}' "$package")" ge "$minimum" || exit 1; \
    done \
    && for requirement in \
        'zlib1g=1:1.2.13.dfsg-1+deb12u1' \
        'libzstd1=1.5.4+dfsg2-5+deb12u1' \
        'libpam0g=1.5.2-6+deb12u3' \
        'libpam-modules=1.5.2-6+deb12u3' \
        'libpam-modules-bin=1.5.2-6+deb12u3' \
        'libpam-runtime=1.5.2-6+deb12u3'; do \
        package="${requirement%%=*}"; minimum="${requirement#*=}"; \
        status="$(dpkg-query -W -f='${Status}' "$package" 2>/dev/null || true)"; \
        if [ "$status" = 'install ok installed' ]; then \
            dpkg --compare-versions "$(dpkg-query -W -f='${Version}' "$package")" ge "$minimum" \
                || { echo "$package is below its required security version" >&2; exit 1; }; \
        fi; \
    done \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

COPY --from=docker-plugins /out/ /usr/libexec/docker/cli-plugins/
RUN docker buildx version && docker compose version

# Create non-root user (UID 1000) matching ai_engine's appuser
# This fixes SQLite permission issues when both containers write to shared ./data volume
# Docker socket access provided via group_add in docker-compose.yml
RUN useradd --create-home -u 1000 appuser

# Install Python dependencies (bcrypt has manylinux wheels, no gcc needed)
COPY admin_ui/backend/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt setuptools==80.10.2 && pip check

# Package the shared build runner independently of the mounted/rollback source.
COPY cli/internal/buildpolicy/compose-build.sh /usr/local/bin/aava-compose-build

# Copy backend code
COPY admin_ui/backend/ .

# The Admin API imports shared configuration, tools, and runtime helpers from
# the AI Engine package. Keep that package in the image instead of copying an
# incomplete subset that can pass the image build but fail at application boot.
COPY src/ ./src/

# The CLI embeds these same bytes; preparation has one set of report rules.
COPY cli/internal/prepare8/report.py ./upgrade_prep_report.py
COPY cli/internal/prepare8/readiness.py ./upgrade_prep_readiness.py
COPY cli/internal/prepare8/record.py ./upgrade_prep_record.py
COPY cli/internal/prepare8/receipt.py ./upgrade_prep_receipt_canonical.py
COPY cli/internal/prepare8/receipt_binding.py ./receipt_binding.py
ARG AAVA_BUILD_COMMIT=""
ARG AAVA_BUILD_VERSION=""
COPY scripts/build_prepare8_identity.py /tmp/build_prepare8_identity.py
COPY scripts/ava-upgrade-backup.sh scripts/ava-restore-7x.sh /tmp/prepare8-source/scripts/
COPY scripts/upgrade_recovery/backup.py scripts/upgrade_recovery/restore.py scripts/upgrade_recovery/common.py scripts/upgrade_recovery/images.py scripts/upgrade_recovery/volumes.py scripts/upgrade_recovery/host_command.py scripts/upgrade_recovery/backup_receipt.py /tmp/prepare8-source/scripts/upgrade_recovery/
RUN python /tmp/build_prepare8_identity.py --root /tmp/prepare8-source \
    --release "$AAVA_BUILD_VERSION" --source-commit "$AAVA_BUILD_COMMIT" \
    --output /app/upgrade_prep_tool_identity.json --allow-unavailable \
    && rm -rf /tmp/prepare8-source /tmp/build_prepare8_identity.py

COPY cli/internal/updatepreflight/probe.py /usr/local/lib/aava-update-preflight.py

# Copy built frontend assets to backend's static directory
COPY --from=frontend-builder /app/frontend/dist ./static

# Entrypoint: ensure appuser can access the Docker socket regardless of host docker group GID.
COPY admin_ui/entrypoint.sh /app/entrypoint.sh
RUN chmod +x /app/entrypoint.sh

# Expose default port (can be overridden by UVICORN_PORT)
EXPOSE 3003

ENTRYPOINT ["/app/entrypoint.sh"]

# Run the application
# NOTE: Binds to 0.0.0.0 by default for remote accessibility (common for Asterisk servers).
# SECURITY: Change admin password on first login and restrict port 3003 via firewall/VPN/reverse proxy.
# Port configurable via UVICORN_PORT env var.
CMD ["python", "/app/dual_stack_server.py"]
