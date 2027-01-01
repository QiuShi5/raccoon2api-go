#!/bin/sh
set -eu

vnc_password=${RACCOON_VNC_PASSWORD:-}
unset RACCOON_VNC_PASSWORD

# Start an Xvfb virtual display if DISPLAY is not already set and reachable.
if [ -z "${DISPLAY:-}" ]; then
  export DISPLAY=:99
  Xvfb "$DISPLAY" -screen 0 1280x900x24 -nolisten tcp >/tmp/xvfb.log 2>&1 &
  for _ in 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15; do
    [ -S /tmp/.X11-unix/X99 ] && break
    sleep 0.2
  done
  if [ ! -S /tmp/.X11-unix/X99 ]; then
    unset DISPLAY
    echo "Warning: Xvfb failed to start; continuing without a display or VNC (see /tmp/xvfb.log)" >&2
  fi
fi

# Optional VNC server so an operator can solve slider puzzles from a remote viewer.
if [ "${RACCOON_VNC:-}" = "1" ]; then
  case "$vnc_password" in
    ''|'#'*|*__SKIP__*|*__COMM__*|__EMPTY__|__BEGIN_VIEWONLY__|*[[:cntrl:]]*)
      echo "RACCOON_VNC=1 requires a valid single-line RACCOON_VNC_PASSWORD; refusing to start unauthenticated VNC" >&2
      exit 1
      ;;
  esac
  if [ -n "${DISPLAY:-}" ]; then
    (umask 077; set -C; printf '%s\n' "$vnc_password" > /tmp/x11vnc.passwd)
    chmod 600 /tmp/x11vnc.passwd
    x11vnc -display "$DISPLAY" -forever -shared -rfbport 5900 -passwdfile rm:/tmp/x11vnc.passwd >/tmp/x11vnc.log 2>&1 &
  fi
fi

unset vnc_password
exec /gateway "$@"
