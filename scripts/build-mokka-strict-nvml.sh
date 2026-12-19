#!/usr/bin/env bash
# Build pinned NVIDIA Mokka (12eb12e) libnvidia-ml.so.1 with kmockgpu's
# compile-time unforgeable fail-closed strict isolation patch (P0-T04/T05/T06).
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
MOKKA_SRC="${1:-${REPO_ROOT}/k8s-test-infra}"
OUT_DIR="${2:-${REPO_ROOT}/dist/mokka-strict}"
PATCH_FILE="${REPO_ROOT}/patches/mokka-12eb12e-fail-closed-isolation.patch"
PINNED_COMMIT="12eb12e"

if [[ ! -d "${MOKKA_SRC}/.git" ]]; then
  echo "ERROR: Mokka git checkout not found at ${MOKKA_SRC}" >&2
  exit 1
fi

ACTUAL_COMMIT="$(git -C "${MOKKA_SRC}" rev-parse --short HEAD)"
if [[ "${ACTUAL_COMMIT}" != "${PINNED_COMMIT}" ]]; then
  echo "ERROR: expected pinned Mokka commit ${PINNED_COMMIT}, got ${ACTUAL_COMMIT}" >&2
  exit 1
fi

WORK_DIR="$(mktemp -d)"
trap 'rm -rf "${WORK_DIR}"' EXIT

echo "==> Cloning pinned Mokka (${PINNED_COMMIT}) into isolated build tree..."
git clone --quiet "${MOKKA_SRC}" "${WORK_DIR}/mokka"
git -C "${WORK_DIR}/mokka" apply "${PATCH_FILE}"

mkdir -p "${OUT_DIR}"
OUT_DIR="$(cd "${OUT_DIR}" && pwd)"
echo "==> Building libnvidia-ml.so.1 with baked kmockStrictIsolation=true..."
(
  cd "${WORK_DIR}/mokka/pkg/gpu/mocknvml/bridge"
  CGO_ENABLED=1 go build -buildmode=c-shared \
    -ldflags "-X github.com/NVIDIA/k8s-test-infra/pkg/gpu/mocknvml/engine.kmockStrictIsolation=true" \
    -o "${OUT_DIR}/libnvidia-ml.so.1" .
)
echo "==> Built ${OUT_DIR}/libnvidia-ml.so.1"
