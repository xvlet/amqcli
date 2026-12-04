#!/bin/sh
set -eu

BIN="amqcli"
REPO="xvlet/amqcli"
INSTALL_DIR="${AMQCLI_INSTALL_DIR:-$HOME/.local/bin}"

main() {
    echo ""
    echo "                                _ _ "
    echo "   __ _ _ __ ___   __ _  ___| (_) "
    echo "  / _\` | '_ \` _ \ / _\` |/ __| | | "
    echo " | (_| | | | | | | (_| | (__| | | "
    echo "  \__,_|_| |_| |_|\__, |\___|_|_| "
    echo "                  |___/           amqcli installer 💫"
    echo "                                  github.com/xvlet/amqcli"
    echo ""

    # detect platform
    OS="$(uname -s)"
    case "$OS" in
        Linux)  os="linux" ;;
        Darwin) os="darwin" ;;
        AIX)    os="aix" ;;
        *)      err "unsupported OS: $OS" ;;
    esac

    ARCH="$(uname -m)"
    case "$ARCH" in
        x86_64|amd64)   arch="amd64" ;;
        aarch64|arm64)  arch="arm64" ;;
        ppc64*)         arch="ppc64" ;;
        *)              err "unsupported architecture: $ARCH" ;;
    esac

    log "detected ${os}/${arch}"

    # check dependencies
    need curl
    need grep
    need sed
    need tar

    TARGET="${os}_${arch}"
    ASSET_NAME="${BIN}_${TARGET}.tar.gz"
    log "fetching latest release manifest..."
    MANIFEST_URL="https://api.github.com/repos/${REPO}/releases/latest"
    MANIFEST="$(curl -fsSL --retry 3 --connect-timeout 10 --max-time 20 "$MANIFEST_URL")" \
        || err "can't reach GitHub API. Please try again later."

    # Extract version (POSIX BRE sed for AIX compatibility)
    VERSION="$(printf '%s\n' "$MANIFEST" | grep '"tag_name":' | head -n 1 | sed 's/.*"tag_name"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/')"

    # Extract exact asset URL for the target platform
    URL="$(printf '%s\n' "$MANIFEST" | grep '"browser_download_url":' | grep -F "/${ASSET_NAME}\"" | head -n 1 | sed 's/.*"browser_download_url"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/')"

    if [ -z "$URL" ]; then
        err "release manifest does not include a binary for ${TARGET} (${ASSET_NAME})"
    fi

    CHECKSUMS_URL="$(printf '%s\n' "$MANIFEST" | grep '"browser_download_url":' | grep -F '/checksums.txt"' | head -n 1 | sed 's/.*"browser_download_url"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/')"

    log "downloading ${VERSION}..."
    TMP="$(mktemp -d)"
    trap 'rm -rf "$TMP"' EXIT

    ARCHIVE="${TMP}/${ASSET_NAME}"
    if ! curl -fsSL --retry 3 --connect-timeout 10 --max-time 120 "$URL" -o "$ARCHIVE"; then
        err "download failed from ${URL}"
    fi

    # Verify SHA-256 checksum against checksums.txt when published
    if [ -n "$CHECKSUMS_URL" ]; then
        if curl -fsSL --retry 3 --connect-timeout 10 --max-time 30 "$CHECKSUMS_URL" -o "${TMP}/checksums.txt"; then
            EXPECTED_SHA="$(awk -v f="$ASSET_NAME" '$2 == f { print $1; exit }' "${TMP}/checksums.txt")"
            if [ -n "$EXPECTED_SHA" ]; then
                ACTUAL_SHA="$(sha256_file "$ARCHIVE")"
                if [ -n "$ACTUAL_SHA" ]; then
                    if [ "$ACTUAL_SHA" != "$EXPECTED_SHA" ]; then
                        err "checksum verification failed for ${ASSET_NAME} (expected ${EXPECTED_SHA}, got ${ACTUAL_SHA})"
                    fi
                    log "verified SHA-256 checksum"
                else
                    warn "no SHA-256 tool found (sha256sum/shasum/csum/openssl); skipping checksum verification"
                fi
            else
                err "no checksum entry found for ${ASSET_NAME} in checksums.txt"
            fi
        else
            err "failed to download checksums.txt from ${CHECKSUMS_URL}"
        fi
    fi

    log "extracting..."
    if command -v gzip >/dev/null 2>&1; then
        gzip -dc "$ARCHIVE" | (cd "$TMP" && tar -xf -) || err "extraction failed"
    else
        tar -xzf "$ARCHIVE" -C "$TMP" || err "extraction failed"
    fi

    # install
    mkdir -p "$INSTALL_DIR"

    # Sometimes binary is inside a folder, find it (POSIX/AIX compatible)
    BIN_PATH="$(find "$TMP" -type f -name "$BIN" | head -n 1)"
    if [ -z "$BIN_PATH" ]; then
        err "could not find ${BIN} binary in the extracted archive"
    fi

    mv "$BIN_PATH" "${INSTALL_DIR}/${BIN}"
    chmod +x "${INSTALL_DIR}/${BIN}"

    # Install config file if it doesn't exist
    if [ ! -f "$HOME/.amqcli.yml" ] && [ -f "$TMP/config.yml" ]; then
        cp "$TMP/config.yml" "$HOME/.amqcli.yml"
        log "installed default config to $HOME/.amqcli.yml"
    fi

    log "installed ${BIN} to ${INSTALL_DIR}/${BIN}"

    # check PATH
    case ":${PATH}:" in
        *":${INSTALL_DIR}:"*) ;;
        *)
            echo ""
            warn "${INSTALL_DIR} is not in your PATH"
            echo "  add it to your shell config:"
            echo ""
            echo "    export PATH=\"${INSTALL_DIR}:\$PATH\""
            echo ""
            ;;
    esac

    # verify
    if command -v "$BIN" >/dev/null 2>&1; then
        echo ""
        log "ready. run 'amqcli' to get started."
    fi

    echo ""
}

log()  { printf '  \033[32m>\033[0m %s\n' "$1"; }
warn() { printf '  \033[33m!\033[0m %s\n' "$1"; }
err()  { printf '  \033[31m✗\033[0m %s\n' "$1" >&2; exit 1; }

need() {
    if ! command -v "$1" >/dev/null 2>&1; then
        err "requires '$1' — install it first"
    fi
}

sha256_file() {
    if command -v sha256sum >/dev/null 2>&1; then
        sha256sum "$1" | awk '{print $1}'
    elif command -v shasum >/dev/null 2>&1; then
        shasum -a 256 "$1" | awk '{print $1}'
    elif command -v csum >/dev/null 2>&1; then
        csum -h SHA256 "$1" | awk '{print $1}'
    elif command -v openssl >/dev/null 2>&1; then
        openssl dgst -sha256 "$1" | awk '{print $NF}'
    else
        echo ""
    fi
}

main "$@"
