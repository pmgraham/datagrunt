#!/usr/bin/env bash
set -Eeuo pipefail
(( BASH_VERSINFO[0] > 4 || (BASH_VERSINFO[0] == 4 && BASH_VERSINFO[1] >= 4) )) || { printf 'error: bash >= 4.4 required\n' >&2; exit 2; }
shopt -s inherit_errexit

readonly APT_ETC_DIR="${APT_ETC_DIR:-/etc/apt}"
readonly APT_GET_BIN="${APT_GET_BIN:-apt-get}"
readonly TESSERACT_BIN="${TESSERACT_BIN:-tesseract}"
readonly USE_SUDO="${USE_SUDO:-auto}"
readonly KERNEL_UBUNTU_MIRROR="https://mirrors.edge.kernel.org/ubuntu/"
readonly APT_TIMEOUT_SEC="${APT_TIMEOUT_SEC:-120}"

WORK=""

cleanup() {
  if [[ -n "$WORK" && -d "$WORK" ]]; then
    rm -rf -- "$WORK"
  fi
}
trap cleanup EXIT

prepare_isolated_sources() {
  [[ -d "$APT_ETC_DIR" ]] || {
    printf 'error: APT_ETC_DIR does not exist: %s\n' "$APT_ETC_DIR" >&2
    exit 1
  }

  WORK="$(mktemp -d "${RUNNER_TEMP:-/tmp}/ci-apt-sources.XXXXXX")"
  chmod 0755 "$WORK"
  mkdir -p "${WORK}/sources.list.d"
  chmod 0755 "${WORK}/sources.list.d"
  : > "${WORK}/sources.list"
  chmod 0644 "${WORK}/sources.list"

  if [[ -f "${APT_ETC_DIR}/sources.list" ]]; then
    local grep_rc=0
    grep -E '^[[:space:]]*deb([[:space:]]+\[[^]]*\])?[[:space:]]+(mirror\+file:|https?://([A-Za-z0-9-]+\.)*(ubuntu\.com|debian\.org)/|https?://mirrors\.edge\.kernel\.org/)' \
      "${APT_ETC_DIR}/sources.list" > "${WORK}/sources.list" || grep_rc=$?
    if (( grep_rc > 1 )); then
      printf 'error: failed reading %s/sources.list (exit %d)\n' "$APT_ETC_DIR" "$grep_rc" >&2
      exit "$grep_rc"
    fi
  fi

  local src_file="" base=""
  shopt -s nullglob
  for src_file in "${APT_ETC_DIR}/sources.list.d/"*.sources "${APT_ETC_DIR}/sources.list.d/"*.list; do
    base="$(basename "$src_file")"
    case "$base" in
      ubuntu*.sources|ubuntu*.list|debian*.sources|debian*.list)
        cp -- "$src_file" "${WORK}/sources.list.d/${base}"
        chmod 0644 "${WORK}/sources.list.d/${base}"
        ;;
    esac
  done
  shopt -u nullglob

  if ! grep -Eq '^[[:space:]]*(deb[[:space:]]|URIs:)' "${WORK}/sources.list" "${WORK}/sources.list.d/"* 2>/dev/null; then
    printf 'error: no official Ubuntu or Debian APT sources found in %s\n' "$APT_ETC_DIR" >&2
    exit 1
  fi
}

switch_isolated_sources_to_kernel_mirror() {
  printf '%s\n' "$KERNEL_UBUNTU_MIRROR" > "${WORK}/apt-mirrors.txt"
  chmod 0644 "${WORK}/apt-mirrors.txt"

  local f=""
  shopt -s nullglob
  for f in "${WORK}/sources.list" "${WORK}/sources.list.d/"*; do
    [[ -f "$f" ]] || continue
    sed -i -E \
      -e "s|file:/etc/apt/apt-mirrors\.txt|file:${WORK}/apt-mirrors.txt|g" \
      -e "s|file:${APT_ETC_DIR}/apt-mirrors\.txt|file:${WORK}/apt-mirrors.txt|g" \
      -e "s|https?://([A-Za-z0-9-]+\.)*ubuntu\.com/ubuntu/?|${KERNEL_UBUNTU_MIRROR}|g" \
      "$f"
  done
  shopt -u nullglob
}

run_apt() {
  local -a prefix=()
  if [[ "$USE_SUDO" == "1" ]] || { [[ "$USE_SUDO" == "auto" ]] && [[ "$(id -u)" -ne 0 ]]; }; then
    prefix=(sudo)
  fi

  local -a apt_opts=(
    -o "Dir::Etc::sourcelist=${WORK}/sources.list"
    -o "Dir::Etc::sourceparts=${WORK}/sources.list.d"
    -o "APT::Get::List-Cleanup=0"
    -o "Acquire::Retries=3"
    -o "Acquire::http::Timeout=15"
    -o "Acquire::https::Timeout=15"
  )

  timeout "$APT_TIMEOUT_SEC" "${prefix[@]}" env DEBIAN_FRONTEND=noninteractive \
    "$APT_GET_BIN" "${apt_opts[@]}" "$@"
}

install_once() {
  run_apt update && run_apt install -y --no-install-recommends tesseract-ocr
}

main() {
  if command -v "$TESSERACT_BIN" >/dev/null 2>&1 && "$TESSERACT_BIN" --version >/dev/null 2>&1; then
    printf '[install_tesseract] tesseract already installed\n'
    return 0
  fi

  prepare_isolated_sources

  if ! install_once; then
    printf '[install_tesseract] primary Ubuntu mirror failed; falling back to %s\n' "$KERNEL_UBUNTU_MIRROR" >&2
    switch_isolated_sources_to_kernel_mirror
    install_once
  fi

  if ! command -v "$TESSERACT_BIN" >/dev/null 2>&1 || ! "$TESSERACT_BIN" --version >/dev/null 2>&1; then
    printf 'error: tesseract binary unavailable after apt-get install\n' >&2
    exit 1
  fi
}

if [[ "${BASH_SOURCE[0]}" == "${0}" ]]; then
  main "$@"
fi
