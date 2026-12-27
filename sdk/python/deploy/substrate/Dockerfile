FROM python:3.12-slim-bookworm@sha256:632b142d1919e68b62ff253ce73cec78dc0ea7ae7809f096f50e36311ac3d0b2

WORKDIR /app
COPY requirements-langgraph.txt deploy/substrate/requirements.lock /tmp/vela/
RUN python -m pip install --no-cache-dir --only-binary=:all: --no-deps --require-hashes \
      -r /tmp/vela/requirements.lock -c /tmp/vela/requirements-langgraph.txt \
    && python -m pip check \
    && rm -r /tmp/vela

COPY examples/langgraph_server.py ./examples/
COPY vela_runtime_sdk ./vela_runtime_sdk/
COPY vela_langgraph_adapter ./vela_langgraph_adapter/

RUN install -d -o 10001 -g 10001 /var/lib/vela /var/lib/vela/workspace /var/lib/vela/artifacts

ENV PYTHONDONTWRITEBYTECODE=1 \
    VELA_HOST=0.0.0.0 \
    VELA_PORT=8787 \
    VELA_WORKSPACE_ROOT=/var/lib/vela/workspace \
    VELA_ARTIFACT_DIR=/var/lib/vela/artifacts
USER 10001:10001
EXPOSE 8787
CMD ["/usr/local/bin/python3", "/app/examples/langgraph_server.py"]
