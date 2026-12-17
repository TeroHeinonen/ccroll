#!/bin/sh
# Restart the ccroll master that ccroll-master.service runs in its own tmux
# (contrib/ccroll-master.service; see "Keep the master running in the background" in README.md).
# The unit's stop sends the dashboard SIGTERM and waits for it to exit cleanly; tmux closes with it.
# Clients lose their link meanwhile and relink on their own, keeping their accounts.
#
#   ./restart-tmux-ccroll.sh       restart, then show that the session is up
#   ./restart-tmux-ccroll.sh -a    restart, then attach (detach with Ctrl-b d, not q)
set -e
unit=ccroll-master.service
if ! systemctl --user cat "$unit" >/dev/null 2>&1; then
    echo "$unit is not installed: see contrib/ccroll-master.service" >&2
    exit 1
fi
systemctl --user restart "$unit"
tmux -L ccroll ls
if [ "$1" = "-a" ]; then
    exec tmux -L ccroll attach -t ccroll
fi
echo "attach: tmux -L ccroll attach -t ccroll   (or ./ccroll-attach-tmux.sh)"
