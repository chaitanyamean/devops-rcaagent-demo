#!/bin/bash
# KubeOpsPilot — start the web server
# Usage: ./start.sh [port]

PORT=${1:-9091}
DIR="$(cd "$(dirname "$0")" && pwd)"

echo "Starting KubeOpsPilot on http://127.0.0.1:$PORT"
echo "Namespace: $(kubectl config view --minify -o jsonpath='{..namespace}' 2>/dev/null || echo 'default')"
echo ""

cd "$DIR"

# Use venv if exists, else system python
if [ -f ".venv/bin/python" ]; then
  PYTHON=".venv/bin/python"
  UV=".venv/bin/uvicorn"
else
  PYTHON="python3"
  UV="uvicorn"
fi

$UV server:app --host 127.0.0.1 --port $PORT
