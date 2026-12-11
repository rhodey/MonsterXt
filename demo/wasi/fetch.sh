#!/bin/sh
set -eu

dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
dest="$dir/wasi-sdk-34.0"

if [ -f "$dest/VERSION" ] && [ "$(head -n 1 "$dest/VERSION")" = "34.0" ]; then
    echo "WASI SDK 34.0 already installed at $dest"
    exit 0
fi

case "$(uname -s):$(uname -m)" in
    Darwin:arm64)  platform=arm64-macos ;;
    Darwin:x86_64) platform=x86_64-macos ;;
    Linux:aarch64) platform=arm64-linux ;;
    Linux:arm64)   platform=arm64-linux ;;
    Linux:x86_64)  platform=x86_64-linux ;;
    *)
        echo "Unsupported platform: $(uname -s):$(uname -m)" >&2
        exit 1
        ;;
esac

archive="wasi-sdk-34.0-$platform"
url="https://github.com/WebAssembly/wasi-sdk/releases/download/wasi-sdk-34/$archive.tar.gz"
tmp="$dir/$archive.tar.gz"

echo "Downloading $url ..."
curl --fail --location --retry 3 "$url" --output "$tmp"
rm -rf "$dest" "$dir/$archive"
tar -xzf "$tmp" -C "$dir"
mv "$dir/$archive" "$dest"
rm -f "$tmp"

echo "Installed WASI SDK $(head -n 1 "$dest/VERSION") at $dest"
