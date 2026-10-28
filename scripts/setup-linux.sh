#!/usr/bin/env bash
set -euo pipefail

if [[ "$(uname -s)" != Linux || "$(id -u)" == 0 ]]; then
  printf '%s\n' 'Run Linux setup as the intended Queue owner, without sudo.' >&2
  exit 1
fi
command -v node >/dev/null || { echo 'Install Node.js 24 or newer first.' >&2; exit 1; }
node --eval 'if (Number(process.versions.node.split(".")[0]) < 24) { console.error("Node.js 24 or newer is required."); process.exit(1); }'
command -v npm >/dev/null || { echo 'Install npm first.' >&2; exit 1; }
[[ -x /usr/bin/systemctl && -x /usr/bin/loginctl ]] || { echo 'Linux setup requires systemd and loginctl.' >&2; exit 1; }

# A normal login provides this. SSH without it may still have a lingering manager.
export XDG_RUNTIME_DIR="${XDG_RUNTIME_DIR:-/run/user/$(id -u)}"
/usr/bin/systemctl --user show --property=Version --value >/dev/null || {
  echo 'No reachable systemd user manager. Log in normally as the Queue owner; an administrator may need to enable lingering and start user@UID.service first.' >&2
  exit 1
}
umask 077
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."
npm ci --include=dev --ignore-scripts --no-audit --no-fund
npm run build
exec node dist/src/linux-setup.js
