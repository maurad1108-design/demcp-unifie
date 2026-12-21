#!/bin/bash
set -e

# Port exposé par Render (fourni via PORT, défaut 8080) : le service unifié écoute dessus
RENDER_PORT="${PORT:-8080}"

# RSSHub interne, UNE seule instance pour tout le process, sur 1201
export PORT=1201
cd /app
npm run start &
sleep 8

# Service unifié sur le port Render
cd /mcp
export PORT="$RENDER_PORT"
export RSSHUB_URL="${RSSHUB_URL:-http://127.0.0.1:1201}"
exec uv run server.py
