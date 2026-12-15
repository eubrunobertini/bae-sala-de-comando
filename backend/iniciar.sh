#!/bin/bash
# Sala de Comando (Command Room) — start the backend (pidfile + PARADA kill switch).
cd "$(dirname "$0")"
if [ -f server.pid ] && kill -0 "$(cat server.pid)" 2>/dev/null; then
  echo "already running (pid $(cat server.pid))"
  exit 0
fi
rm -f PARADA
nohup python3 server.py > server.log 2>&1 &
echo $! > server.pid
echo "started pid $(cat server.pid)"
