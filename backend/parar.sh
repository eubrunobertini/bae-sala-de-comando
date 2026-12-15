#!/bin/bash
# Sala de Comando (Command Room) — stop the backend and arm the PARADA kill switch.
cd "$(dirname "$0")"
touch PARADA
if [ -f server.pid ]; then
  kill "$(cat server.pid)" 2>/dev/null
  sleep 1
  rm -f server.pid
  echo "stopped"
else
  echo "no pidfile — nothing running"
fi
