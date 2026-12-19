# tribox keeper container: shadow mode by default.
#
#   docker build -t tribox-keeper .
#   docker run --rm --env-file .env \
#     -v "$PWD/data:/data" tribox-keeper
#
# The default CMD runs the keeper main loop in SHADOW mode (plan
# only, executes nothing).  After the shadow对照 period, open
# execution by overriding the command with the same arguments plus
# --execute:
#
#   docker run --rm --env-file .env -v "$PWD/data:/data" tribox-keeper \
#     python examples/keeper_main.py \
#       --config /data/config.json --state-dir /data/state --execute
#
# Secrets come from the environment (--env-file / compose env_file)
# only; config.json and state live in the /data volume.  Nothing
# secret is baked into the image (.dockerignore keeps .env, data/
# and config.json out of the build context).
FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /app

# Stdlib only -- no pip install, no network needed at build time.
COPY src/ ./src/
COPY examples/ ./examples/
COPY config.example.json ./config.example.json

# Non-root.  /data is the only writable path (config + state);
# make the host ./data directory writable by uid 10001, e.g.
#   mkdir -p data/state && sudo chown -R 10001:10001 data
RUN useradd --uid 10001 --no-create-home --shell /usr/sbin/nologin keeper \
    && mkdir -p /data/state \
    && chown -R keeper:keeper /data
USER keeper

VOLUME ["/data"]

# Default: shadow main loop (no --execute).  See header comment.
CMD ["python", "examples/keeper_main.py", \
     "--config", "/data/config.json", "--state-dir", "/data/state"]
