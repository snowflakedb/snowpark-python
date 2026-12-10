#!/usr/bin/env bash
#
# Copyright (c) 2024 Snowflake Computing Inc. All rights reserved.
#

# This script is used to install protoc on Github actions.
# Alternatively, we can use third party action like below but it requires a IT update
# - name: Install Protoc
#  uses: arduino/setup-protoc@v3

set -eu

SCRIPT_NAME="$(basename "$0")"

echo "${SCRIPT_NAME} is running... "

PROTOC_VERSION=3.20.1
PROTOC_OS_ARCH=""
PROTOC_ZIP=""

buildProtocZIPName() {
  PROTOC_ZIP=protoc-${PROTOC_VERSION}-${PROTOC_OS_ARCH}.zip
}

getOSNameAndArch(){
  KERNEL_TYPE=$(uname -s | tr '[:upper:]' '[:lower:]')
  ARCH=$(uname -m)
  echo "Your OS is ${KERNEL_TYPE} and arch is ${ARCH}"

  case "${KERNEL_TYPE}" in
      linux)
        PROTOC_OS_ARCH="linux-x86_64"
        ;;
      darwin)
        PROTOC_OS_ARCH="osx-x86_64"
        ;;
      mingw64* | msys* | cygwin*)
        PROTOC_OS_ARCH="win64"
        ;;
      * )
        echo "Your Operating System ${KERNEL_TYPE} -> ITS NOT SUPPORTED"
        exit 1
      ;;
  esac
}


downloadProtoc() {
  URL="https://github.com/protocolbuffers/protobuf/releases/download/v${PROTOC_VERSION}/${PROTOC_ZIP}"

  echo "Downloading ${PROTOC_ZIP} at ${URL}"

  mkdir ${HOME}/local

  curl -L -o "${PROTOC_ZIP}" "${URL}"
  # Some runner images (e.g. windows-2025-vs2026) do not ship unzip in Git Bash.
  if command -v unzip &> /dev/null; then
    unzip -o "${PROTOC_ZIP}" -d  ${HOME}/local
  elif command -v 7z &> /dev/null; then
    7z x -y "${PROTOC_ZIP}" -o"${HOME}/local"
  else
    python -m zipfile -e "${PROTOC_ZIP}" ${HOME}/local
    chmod +x ${HOME}/local/bin/protoc*
  fi
  echo "$HOME/local/bin" >> $GITHUB_PATH
}


install() {
  getOSNameAndArch

  buildProtocZIPName

  downloadProtoc

  export PATH="$HOME/local/bin:$PATH"
  echo "Protoc version: $(protoc --version)"
}

install

# mypy-protobuf is used to generated typed Python code from protobuf
# Exact-version pinned (CWE-829): protoc-gen-mypy is executed while building the
# officially signed release, so an unpinned resolve would let a newly published
# mypy-protobuf run arbitrary code in the release job.
MYPY_PROTOBUF_VERSION="5.1.0"
if command -v uv &> /dev/null; then
    echo "Using uv to install mypy-protobuf"
    uv pip install "mypy-protobuf==${MYPY_PROTOBUF_VERSION}" --system
else
    echo "uv not available, using pip to install mypy-protobuf"
    pip install "mypy-protobuf==${MYPY_PROTOBUF_VERSION}"
fi
echo "mypy-protobuf version: $(protoc-gen-mypy --version)"

echo "${SCRIPT_NAME} done."
