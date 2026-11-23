#!/bin/sh
# Install the Sable universal forwarder from a release tarball.
#
#   install.sh --version 0.1.0 [--prefix /usr] [--enroll URL]
#
# Deliberately a shell script with no dependencies beyond coreutils: the hosts
# that most need a forwarder are the ones where installing yet another package
# manager plugin is a change-approval exercise.
#
# The script is idempotent. Running it twice upgrades the binary and leaves
# the spool, state directory and credentials untouched.
set -eu

VERSION=""
PREFIX="/usr"
ENROLL=""
SPOOL_ROOT="/var/lib/sable-forwarder"
CONF_DIR="/etc/sable-forwarder"
SERVICE_USER="sable-forwarder"

usage() {
    sed -n '2,12p' "$0" | sed 's/^# \{0,1\}//'
    exit "${1:-0}"
}

while [ $# -gt 0 ]; do
    case "$1" in
        --version) VERSION="${2:-}"; shift 2 ;;
        --prefix)  PREFIX="${2:-}"; shift 2 ;;
        --enroll)  ENROLL="${2:-}"; shift 2 ;;
        -h|--help) usage 0 ;;
        *) echo "unknown argument: $1" >&2; usage 1 ;;
    esac
done

[ -n "$VERSION" ] || { echo "--version is required" >&2; usage 1; }

# Refuse to run on an unsupported platform rather than installing a binary that
# fails at exec time with "cannot execute binary file", which is a much worse
# error message at 3 a.m.
case "$(uname -s)-$(uname -m)" in
    Linux-x86_64)  TARGET="x86_64-unknown-linux-musl" ;;
    Linux-aarch64) TARGET="aarch64-unknown-linux-musl" ;;
    Darwin-*)      echo "macOS is supported from source: cargo install --path agent/crates/fwd-agent" >&2; exit 1 ;;
    *)             echo "unsupported platform: $(uname -s)-$(uname -m)" >&2; exit 1 ;;
esac

# Root is required only for the system-wide install paths. Allow an unprivileged
# install into a prefix for testing, and say clearly why the rest is skipped.
if [ "$(id -u)" -ne 0 ]; then
    if [ "$PREFIX" = "/usr" ]; then
        echo "system install requires root; rerun with sudo or pass --prefix" >&2
        exit 1
    fi
    echo "warning: unprivileged install; the service unit and user will not be created" >&2
fi

TARBALL="sable-forwarder-${VERSION}-${TARGET}.tar.gz"
URL="https://github.com/sable-oss/sable/releases/download/v${VERSION}/${TARBALL}"
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT INT TERM

echo "downloading ${URL}"
if command -v curl >/dev/null 2>&1; then
    curl -fsSL "$URL" -o "$TMP/$TARBALL"
elif command -v wget >/dev/null 2>&1; then
    wget -q "$URL" -O "$TMP/$TARBALL"
else
    echo "curl or wget is required" >&2
    exit 1
fi

# Verify the published checksum before executing anything from the archive. A
# forwarder runs as a privileged reader of every log on the host; installing an
# unverified binary is not an acceptable risk.
curl -fsSL "${URL}.sha256" -o "$TMP/sha256" 2>/dev/null || {
    echo "error: checksum file is missing; refusing to install unverified binary" >&2
    exit 1
}
( cd "$TMP" && sed "s| .*| ${TARBALL}|" sha256 > expected.sha256 && sha256sum -c expected.sha256 )

tar -xzf "$TMP/$TARBALL" -C "$TMP"

# --- service account -------------------------------------------------------
if [ "$(id -u)" -eq 0 ] && ! id "$SERVICE_USER" >/dev/null 2>&1; then
    # A system account with no home and no shell: the forwarder must not be
    # usable as an interactive login.
    useradd --system --no-create-home --home-dir "$SPOOL_ROOT" \
            --shell /usr/sbin/nologin "$SERVICE_USER"
fi

# --- directories -----------------------------------------------------------
install -d -m 0755 "$PREFIX/bin"
install -d -m 0750 -o "$SERVICE_USER" -g "$SERVICE_USER" "$SPOOL_ROOT" 2>/dev/null || install -d -m 0750 "$SPOOL_ROOT"
install -d -m 0750 -o "$SERVICE_USER" -g "$SERVICE_USER" "$SPOOL_ROOT/spool" 2>/dev/null || true
install -d -m 0750 -o "$SERVICE_USER" -g "$SERVICE_USER" "$SPOOL_ROOT/state" 2>/dev/null || true
install -d -m 0750 "$CONF_DIR"

# --- binary ----------------------------------------------------------------
# Install to a temporary name and rename, so an interrupted upgrade cannot
# leave a half-written binary that the service will fail to exec.
install -m 0755 "$TMP/sable-forwarder" "$PREFIX/bin/.sable-forwarder.new"
mv -f "$PREFIX/bin/.sable-forwarder.new" "$PREFIX/bin/sable-forwarder"

# --- configuration ---------------------------------------------------------
if [ ! -f "$CONF_DIR/forwarder.toml" ]; then
    install -m 0640 "$TMP/forwarder.toml" "$CONF_DIR/forwarder.toml"
    echo "installed default config at $CONF_DIR/forwarder.toml"
    echo "  edit it, then run: sable-forwarder doctor $CONF_DIR/forwarder.toml"
else
    echo "keeping existing config at $CONF_DIR/forwarder.toml"
fi

# --- service ---------------------------------------------------------------
if [ "$(id -u)" -eq 0 ] && command -v systemctl >/dev/null 2>&1; then
    install -m 0644 "$TMP/sable-forwarder.service" /etc/systemd/system/sable-forwarder.service
    systemctl daemon-reload
    echo "service installed; enable it with: systemctl enable --now sable-forwarder"
fi

# --- enrollment ------------------------------------------------------------
if [ -n "$ENROLL" ]; then
    # Enrollment exchanges a one-time bootstrap code for a certificate and a
    # bound token. It is part of the Phase 3 gateway work, so this script fails
    # loudly rather than silently continuing unenrolled — an agent that starts
    # without credentials spools forever and looks healthy.
    echo "error: --enroll is not available in ${VERSION}: enrollment requires the" >&2
    echo "       Phase 3 gateway. Provision credentials manually:" >&2
    echo "         $CONF_DIR/ca.pem $CONF_DIR/forwarder.pem" >&2
    echo "         $CONF_DIR/forwarder-key.pem $CONF_DIR/token" >&2
    exit 1
fi

echo "sable-forwarder ${VERSION} installed at $PREFIX/bin/sable-forwarder"
