#!/bin/sh
# Attach to the ccroll master dashboard that ccroll-master.service runs in its own tmux
# (contrib/ccroll-master.service; see "Keep the master running in the background" in README.md).
# Detach with Ctrl-b d (q or Ctrl-C would quit the dashboard; the unit does not restart it).
exec tmux -L ccroll attach -t ccroll "$@"
