#!/usr/bin/env bash
# Probes scripts/test's package selection in a throwaway git repo holding a copy
# of this module at the repository root. go test runs with -run=NONE, so only
# the selection is exercised.
set -uo pipefail
here=$(cd "$(dirname "$0")/.." && pwd)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
tar -C "$here" --exclude=.git -cf - . | tar -C "$tmp" -xf -
git -C "$tmp" init -q -b main
git -C "$tmp" -c user.name=t -c user.email=t@t add -A
git -C "$tmp" -c user.name=t -c user.email=t@t commit -qm base
fail=0
run() { (cd "$tmp" && BASE=${BASE:-HEAD} GOFLAGS=-run=NONE bash scripts/test 2>&1); }
expect() { # name, output, must-contain pkg suffix ("." for root package)...
  local name=$1 out=$2; shift 2
  local pat target
  for pkg in "$@"; do
    target=${pkg#!}
    if [ "$target" = "." ]; then
      pat="github.com/alepar/super[[:space:]]"
    else
      pat="github.com/alepar/super/$target[[:space:]]"
    fi
    case "$pkg" in
      !*) if grep -q "$pat" <<<"$out"; then echo "FAIL $name: ran $target"; fail=1; fi ;;
      *) if ! grep -q "$pat" <<<"$out" && ! grep -q "every package" <<<"$out"; then echo "FAIL $name: did not run $target"; fail=1; fi ;;
    esac
  done
}
reset() { git -C "$tmp" reset -q --hard HEAD; git -C "$tmp" clean -qfd; }

echo '// x' >> "$tmp/wf/types.go"
expect "go change reaches doc readers" "$(run)" wf tools/excerptcheck
reset

echo '// x' >> "$tmp/embed.go"
expect "root go change selects root and excerptcheck" "$(run)" . tools/excerptcheck !fsx
reset

git -C "$tmp" mv fsx fsx2
expect "directory rename seeds the old side" "$(run)" fsx2 wf
reset

git -C "$tmp" mv gh/runtime_test.go git/moved_gh_test.go 2>/dev/null \
  || git -C "$tmp" mv "$(cd "$tmp" && ls gh/*_test.go | head -1)" git/moved_gh_test.go
expect "file move seeds source and destination" "$(run)" gh git
reset

echo '// x' >> "$tmp/bd/bd.go"
git -C "$tmp" config diff.renames bogus
out=$(run; echo "rc=$?")
if grep -q 'rc=0' <<<"$out"; then echo "FAIL a failing git diff exited 0"; fail=1; fi
git -C "$tmp" config --unset diff.renames; reset

[ "$fail" = 0 ] && echo "selftest: ok"
exit "$fail"
