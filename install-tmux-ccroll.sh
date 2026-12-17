#!/bin/sh
# Install the ccroll master as a systemd user service running in its own tmux
# (contrib/ccroll-master.service; see "Keep the master running in the background" in README.md).
# Safe to run again: an existing unit is backed up before it is replaced, and a
# running master is not restarted (./restart-tmux-ccroll.sh does that).
#
#   ./install-tmux-ccroll.sh
set -e
here=$(cd "$(dirname "$0")" && pwd)
unit=ccroll-master.service
src="$here/contrib/$unit"
dir="${XDG_CONFIG_HOME:-$HOME/.config}/systemd/user"
dest="$dir/$unit"
bin="$HOME/.local/bin/ccroll"

command -v tmux >/dev/null 2>&1 || { echo "tmux is not installed (sudo apt install tmux)" >&2; exit 1; }
command -v systemctl >/dev/null 2>&1 || { echo "systemctl not found: this needs systemd" >&2; exit 1; }
[ -f "$src" ] || { echo "missing $src" >&2; exit 1; }

# The unit runs ~/.local/bin/ccroll: a pipx install puts the command there;
# otherwise link it to this checkout.
if [ ! -e "$bin" ]; then
    mkdir -p "$(dirname "$bin")"
    ln -s "$here/ccroll.py" "$bin"
    echo "linked $bin -> $here/ccroll.py"
fi

mkdir -p "$dir"
if [ -f "$dest" ] && ! cmp -s "$src" "$dest"; then
    backup="$dest.bak.$(date +%Y%m%d-%H%M%S)"
    cp -p "$dest" "$backup"
    echo "replaced unit differs: old one kept as $backup"
fi
cp "$src" "$dest"
systemctl --user daemon-reload

was_active=no
systemctl --user is-active --quiet "$unit" && was_active=yes
systemctl --user enable --now "$unit"

# Without lingering, the user's services start only at login and stop at logout.
if [ "$(loginctl show-user "$(id -un)" -p Linger --value 2>/dev/null)" != "yes" ]; then
    if loginctl enable-linger "$(id -un)" 2>/dev/null; then
        echo "lingering enabled: the master starts at boot and survives logout"
    else
        echo "note: could not enable lingering; the master runs only while you are logged in." >&2
        echo "      to keep it running: sudo loginctl enable-linger $(id -un)" >&2
    fi
fi

tmux -L ccroll ls
if [ "$was_active" = yes ]; then
    echo "it was already running and was not restarted; to load a changed unit: ./restart-tmux-ccroll.sh"
fi
echo "attach: tmux -L ccroll attach -t ccroll   (or ./ccroll-attach-tmux.sh); detach with Ctrl-b d, not q"
