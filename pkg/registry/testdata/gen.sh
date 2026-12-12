#!/usr/bin/env bash
# Builds the descriptor sets the tests read: sets/base.binpb from base/, and for each case in cases/,
# sets/<case>.binpb from base/ with the case's files laid over it and the paths in its DELETE file
# removed. Run it after changing a tree; it needs buf.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
mkdir -p "$here/sets"

build() {
	local name=$1 case=${2:-}
	local tree="$work/$name"
	mkdir "$tree"
	cp -R "$here/base/." "$tree/"
	if [[ -n $case ]]; then
		cp -R "$here/cases/$case/." "$tree/"
		if [[ -f $tree/DELETE ]]; then
			while IFS= read -r path; do
				[[ -n $path ]] && rm -- "$tree/$path"
			done <"$tree/DELETE"
		fi
	fi
	(cd "$tree" && buf build --as-file-descriptor-set --exclude-imports -o "$here/sets/$name.binpb")
}

build base
for dir in "$here"/cases/*/; do
	name=$(basename "$dir")
	build "$name" "$name"
done
