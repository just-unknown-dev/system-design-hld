#!/bin/sh
# One "machine" running one Python process (the service). A deploy's SIGTERM (docker stop) is passed to the service,
# which stops gracefully. If the service crashes, the machine stays up, so its address refuses connections at once
# (as a real server's would) instead of vanishing from the network.
python "$@" &
pid=$!
trap 'kill -TERM $pid 2>/dev/null; wait $pid; exit 0' TERM INT
wait $pid
while true; do sleep 1 & wait $!; done   # the service is gone (it crashed): keep the machine up
