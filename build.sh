#!/usr/bin/env bash
set -euo pipefail

usage() {
    echo "Usage: $0 [starrocksreader|starrockswriter]" >&2
    exit 2
}

(( $# <= 1 )) || usage
plugin=${1-starrockswriter}
case "$plugin" in
    starrocksreader) kind=reader ;;
    starrockswriter) kind=writer ;;
    *) usage ;;
esac

cd "$(dirname "$0")"
mvn -pl "$plugin" -am clean package -Dmaven.test.skip=true

archive="$plugin.tar.gz"
staging_dir=$(mktemp -d "./.$plugin.XXXXXX")
trap 'rm -rf -- "$staging_dir"' EXIT
COPYFILE_DISABLE=1 tar -czf "$staging_dir/$archive" -C "$plugin/target/datax/plugin/$kind" "$plugin"
mv -f -- "$staging_dir/$archive" "$archive"
echo "Built $archive"
