#!/bin/sh
# Starts Redis in the background if it isn't already running.
redis-cli ping >/dev/null 2>&1 && { echo "redis already running"; exit 0; }
/opt/homebrew/opt/redis/bin/redis-server /opt/homebrew/etc/redis.conf --daemonize yes
sleep 1
redis-cli ping
