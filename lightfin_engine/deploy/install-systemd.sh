#!/usr/bin/env bash
set -euo pipefail
umask 022

usage() {
    cat <<'EOF'
Usage:
  sudo install-systemd.sh voter ID LIGHTFIN VENUE_TOML CLUSTER_ENV
  sudo install-systemd.sh [--stage-only] admin LIGHTFIN_ADMIN ADMIN_JSON UI_DIR
  sudo install-systemd.sh [--stage-only] retention CAPTURE_ADAPTER

Install on the assigned Linux systemd host. Use --stage-only to prepare admin
state or configure capture access before starting the service.
EOF
}

die() {
    printf 'lightfin install: %s\n' "$1" >&2
    exit 1
}

create_account() {
    local account=$1
    if ! getent passwd "$account" >/dev/null; then
        useradd --system --user-group --no-create-home "$account"
    fi
}

require_stopped() {
    local unit=$1 state
    state=$(systemctl show --property=ActiveState --value "$unit")
    case "$state" in
        inactive|failed) ;;
        *) die "$unit is $state. Follow the service runbook before changing a live installation." ;;
    esac
}

stage_only=false
if [[ ${1:-} == --stage-only ]]; then
    stage_only=true
    shift
fi

case "${1:-}" in
    -h|--help) usage; exit 0 ;;
    voter)
        [[ $# == 5 && $stage_only == false ]] || die 'usage: voter ID LIGHTFIN VENUE_TOML CLUSTER_ENV'
        [[ $2 == [123] ]] || die 'voter ID must be 1, 2, or 3'
        [[ -f $3 && -x $3 && -f $4 && -f $5 ]] || die 'provide the built engine, venue TOML, and cluster.env'
        ;;
    admin)
        [[ $# == 4 ]] || die 'usage: [--stage-only] admin LIGHTFIN_ADMIN ADMIN_JSON UI_DIR'
        [[ -f $2 && -x $2 && -f $3 && -f $4/index.html ]] || die 'provide the built admin binary, admin.json, and built UI directory'
        ;;
    retention)
        [[ $# == 2 && -f $2 && -x $2 ]] || die 'provide the executable capture adapter'
        ;;
    *) usage >&2; exit 1 ;;
esac

[[ $(uname -s) == Linux && $EUID == 0 ]] || die 'run as root on a Linux systemd host'
units=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/systemd" && pwd)
unit_dir=/etc/systemd/system

exec 9>/run/lightfin-install.lock
flock -n 9 || die 'another Lightfin install is running'

case "$1" in
    voter)
        unit=lightfin.service
        unit_source="$units/lightfin-node$2.service"
        if [[ -e $unit_dir/$unit ]] && ! cmp -s -- "$unit_source" "$unit_dir/$unit"; then
            die 'the installed voter unit differs. Check the assigned ID and use a drop-in for service overrides.'
        fi
        require_stopped "$unit"
        mountpoint -q /var/lib/lightfin || die 'mount the voter WAL filesystem at /var/lib/lightfin first'
        create_account lightfin
        chown lightfin:lightfin /var/lib/lightfin
        install -d -m 0755 /etc/lightfin /usr/local/bin
        install -C -m 0644 -- "$5" /etc/lightfin/cluster.env
        install -C -m 0640 -g lightfin -- "$4" /etc/lightfin/venue.toml
        install -C -m 0755 -- "$3" /usr/local/bin/lightfin
        install -C -m 0644 -- "$unit_source" "$unit_dir/$unit"
        ;;
    admin)
        unit=lightfin-admin.service
        require_stopped "$unit"
        ui=$(realpath -- "$4")
        non_asset=$(find "$ui" ! -type d ! -type f -print -quit)
        [[ -z $non_asset ]] || die "the UI must contain only directories and regular files: $non_asset"
        create_account lightfin-admin
        install -d -m 0755 /etc/lightfin /usr/local/bin /usr/local/share/lightfin-admin
        install -d -m 0700 -o lightfin-admin -g lightfin-admin \
            /var/lib/lightfin-admin /var/lib/lightfin-admin/state /var/lib/lightfin-admin/recovery
        install -C -m 0640 -g lightfin-admin -- "$3" /etc/lightfin/admin.json
        install -C -m 0755 -- "$2" /usr/local/bin/lightfin-admin
        cp -R --no-preserve=mode,ownership -- "$ui"/. /usr/local/share/lightfin-admin/
        chmod -R u=rwX,go=rX /usr/local/share/lightfin-admin
        install -C -m 0644 -- "$units/$unit" "$unit_dir/$unit"
        ;;
    retention)
        unit=lightfin-retention.service
        timer=lightfin-retention.timer
        require_stopped "$unit"
        require_stopped "$timer"
        mountpoint -q /mnt/lightfin-vault || die 'mount the off-cluster vault at /mnt/lightfin-vault first'
        create_account lightfin-retention
        install -d -m 0755 /usr/local/libexec
        install -C -m 0755 -- "$2" /usr/local/libexec/lightfin-capture
        install -C -m 0644 -- "$units/$unit" "$units/$timer" "$unit_dir/"
        systemd-analyze verify "$unit_dir/$timer"
        ;;
esac

systemd-analyze verify "$unit_dir/$unit"
systemctl daemon-reload
if "$stage_only"; then
    exit 0
fi
if [[ $1 == retention ]]; then
    systemctl start "$unit"
    unit=$timer
fi
systemctl enable --now "$unit"
