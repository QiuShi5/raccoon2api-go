#!/bin/sh
set -eu

# Start an Xvfb virtual display if DISPLAY is not already set and reachable.
if [ -z "${DISPLAY:-}" ]; then
  export DISPLAY=:99
  Xvfb "$DISPLAY" -screen 0 1280x900x24 -nolisten tcp >/tmp/xvfb.log 2>&1 &
  for _ in 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15; do
    [ -S /tmp/.X11-unix/X99 ] && break
    sleep 0.2
  done
fi

# Optional VNC server so an operator can solve slider puzzles from a remote viewer.
if [ "${RACCOON_VNC:-}" = "1" ]; then
  if [ -n "${RACCOON_VNC_PASSWORD:-}" ]; then
    mkdir -p "$HOME/.vnc" && chmod 700 "$HOME/.vnc"
    x11vnc -storepasswd "$RACCOON_VNC_PASSWORD" "$HOME/.vnc/passwd" >/dev/null 2>&1
    x11vnc -display "$DISPLAY" -forever -shared -rfbport 5900 -rfbauth "$HOME/.vnc/passwd" >/tmp/x11vnc.log 2>&1 &
  else
    echo "RACCOON_VNC=1 requires RACCOON_VNC_PASSWORD; refusing to start unauthenticated VNC" >&2
    exit 1
  fi
fi

exec /gateway "$@"
