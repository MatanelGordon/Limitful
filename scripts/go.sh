#!/bin/sh
# One Go task across every module under go/. Call it through the make targets, which
# hold the heavy-command lock. FUZZTIME, BENCH and BENCHTIME tune fuzz and bench.
set -eu
cd "$(dirname "$0")/.."
root=$(pwd)
task=${1:?usage: go.sh download|build|test|race|coverage|lint|package|bench|fuzz}

scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT

# Read from a file, not a pipe, so that a failure inside the loop stops the script.
find go -name go.mod -exec dirname {} \; | sort >"$scratch/modules"

while read -r module <&3; do
	echo "== $module"
	cd "$root/$module"
	case $task in
	download) go mod download ;;
	build) go build ./... ;;
	test) go test ./... ;;
	race) go test -race -shuffle=on ./... ;;
	coverage)
		go test -coverprofile="$scratch/cover.out" ./...
		total=$(go tool cover -func="$scratch/cover.out" | awk '/^total:/ { sub("%", "", $3); print $3 }')
		echo "coverage: ${total:-0}%"
		# The 80% gate of CI, for a module that has tests at all.
		if [ -n "$(find . -name '*_test.go')" ]; then
			awk -v total="${total:-0}" 'BEGIN { exit !(total >= 80) }'
		fi
		;;
	lint)
		go vet ./...
		if [ -f "$root/go/.golangci.yml" ]; then
			# The version ci-go.yml pins.
			go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.16.0 \
				run --config "$root/go/.golangci.yml" ./...
		fi
		;;
	package)
		go mod tidy -diff
		go mod verify
		;;
	bench) go test -run=NONE -bench="${BENCH:-.}" -benchtime="${BENCHTIME:-1s}" -benchmem ./... ;;
	fuzz)
		# go test takes one fuzz target of one package at a time.
		go list ./... >"$scratch/packages"
		for package in $(tr -d '\r' <"$scratch/packages"); do
			go test -list='^Fuzz' "$package" >"$scratch/targets"
			for target in $(grep '^Fuzz' "$scratch/targets" | tr -d '\r' || true); do
				go test -run=NONE -fuzz="^$target\$" -fuzztime="${FUZZTIME:-30s}" "$package"
			done
		done
		;;
	*)
		echo "go.sh: unknown task '$task'" >&2
		exit 2
		;;
	esac
done 3<"$scratch/modules"
