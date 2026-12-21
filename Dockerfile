FROM diygod/rsshub:latest

# Python pour le service MCP unifié (même patron que demcp-x-mcp)
RUN set -ex && \
    apt-get update && \
    apt-get install -yq --no-install-recommends python3 python3-venv curl dumb-init && \
    curl -LsSf https://astral.sh/uv/install.sh | sh && \
    rm -rf /var/lib/apt/lists/*

ENV PATH="/root/.local/bin:${PATH}"

WORKDIR /mcp
COPY pyproject.toml server.py ./
COPY modules/ ./modules/
RUN uv venv && uv pip install -e .

COPY start.sh /start.sh
RUN chmod +x /start.sh

EXPOSE 8080

# Render route le PORT env vers le service unifié ; RSSHub reste interne sur 1201
CMD ["/start.sh"]
