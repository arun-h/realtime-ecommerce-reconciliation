#!/bin/bash
# scripts/stop_demo.sh — gracefully stops all background pipeline processes
cd "$(dirname "$0")/.."
echo "Stopping pipeline components..."

active_names=()
active_pids=()

for name in orders inventory stripe_receiver stripe_listen spark; do
    pidfile="logs/${name}.pid"
    if [ -f "$pidfile" ]; then
        pid=$(cat "$pidfile")
        if kill -0 "$pid" 2>/dev/null; then
            kill -SIGTERM "$pid"
            echo "✓ Sent SIGTERM to $name (PID $pid)"
            active_names+=("$name")
            active_pids+=("$pid")
        else
            echo "  $name (PID $pid) already stopped"
            rm -f "$pidfile"
        fi
    fi
done

if [ ${#active_pids[@]} -gt 0 ]; then
    echo "Waiting up to 10s for graceful shutdown..."
    for _ in $(seq 1 20); do
        still_running=0
        for pid in "${active_pids[@]}"; do
            if kill -0 "$pid" 2>/dev/null; then
                still_running=1
                break
            fi
        done
        if [ "$still_running" -eq 0 ]; then
            break
        fi
        sleep 0.5
    done

    for i in "${!active_pids[@]}"; do
        name="${active_names[$i]}"
        pid="${active_pids[$i]}"
        if kill -0 "$pid" 2>/dev/null; then
            kill -SIGKILL "$pid" 2>/dev/null || true
            echo "! Force-killed $name (PID $pid) after timeout"
        fi
        rm -f "logs/${name}.pid"
    done
fi

echo "Done."
