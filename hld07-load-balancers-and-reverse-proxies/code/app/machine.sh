#!/bin/sh
# One "machine" running the service. If the service crashes (we kill -9 it), the machine stays up, as a real
# server would: its address still answers, so new connections are refused at once instead of going unanswered.
#   docker compose exec app-2 sh -c 'kill -9 $(cat /tmp/app.pid)'   the service crashes; the machine stays up
#   docker compose kill app-2                                       the whole machine is gone (no answer at all)
#   docker compose pause app-2                                      the machine freezes (connected, but silent)
python app.py &
echo $! > /tmp/app.pid
trap 'kill $(cat /tmp/app.pid) 2>/dev/null; exit 0' TERM INT
while true; do sleep 1; done
