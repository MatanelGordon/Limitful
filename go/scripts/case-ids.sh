#!/bin/sh
# Compares the cases of docs/testing.md that are ready with the case IDs in the
# comments of the Go tests. Every ready case needs a test, or a line in
# cases-left-out.txt that says why it has none. Prints what does not match and
# exits 1 if anything does not.
set -eu
export LC_ALL=C
cd "$(dirname "$0")/.."

id='[A-Z]{2,3}-[0-9]{3}'
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

grep -E "^\| $id " ../docs/testing.md | tr -d '\r' >"$tmp/rows"
grep -oE "^\| $id" "$tmp/rows" | cut -c3- | sort -u >"$tmp/known"
grep -E '\| *Ready[^|]*\| *$' "$tmp/rows" | grep -oE "^\| $id" | cut -c3- | sort -u >"$tmp/ready"
find . -name '*_test.go' -exec grep -hE '^[[:space:]]*//' {} + | grep -oE "\b$id\b" | sort -u >"$tmp/tested" || true
grep -oE "^$id .+" scripts/cases-left-out.txt | cut -d' ' -f1 | sort -u >"$tmp/left-out" || true

failed=0
report() { # title, file with the IDs
	[ -s "$2" ] || return 0
	failed=1
	echo "$1:"
	sed 's/^/  /' "$2"
}
sort -u "$tmp/tested" "$tmp/left-out" | comm -23 "$tmp/ready" - >"$tmp/missing"
comm -12 "$tmp/tested" "$tmp/left-out" >"$tmp/stale"
sort -u "$tmp/tested" "$tmp/left-out" | comm -13 "$tmp/known" - >"$tmp/unknown"
report "Ready, but neither tested nor listed as left out" "$tmp/missing"
report "Listed as left out, but tested" "$tmp/stale"
report "Not a case of docs/testing.md" "$tmp/unknown"

echo "ready $(wc -l <"$tmp/ready"), tested $(comm -12 "$tmp/ready" "$tmp/tested" | wc -l), left out $(wc -l <"$tmp/left-out")"
exit $failed
