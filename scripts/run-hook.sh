#!/usr/bin/env bash
# Wrapper invoked by prek hooks (pre-commit / pre-push).
#
# Prints a clear START / END / result banner around the wrapped command and
# forwards the command's exit code unchanged. Call as:
#
#   run-hook.sh <hook-name> <command> [args...]
#
# e.g. run-hook.sh cargo-clippy cargo clippy --locked --all-targets --all-features -- -D warnings
#
# We deliberately avoid `set -e`: a non-zero exit from the wrapped command must
# be captured so the END banner can be printed before re-exiting with that code.
set -uo pipefail

name="$1"
shift

start=$(date +%s)
printf '\n'
printf '============================================================\n'
printf ' [%s] START  %s\n' "$name" "$(date '+%Y-%m-%d %H:%M:%S')"
printf ' cmd: %s\n' "$*"
printf '============================================================\n'

"$@"
rc=$?

end=$(date +%s)
elapsed=$((end - start))
if [ "$rc" -eq 0 ]; then
  result="PASS"
else
  result="FAIL (exit $rc)"
fi

printf '============================================================\n'
printf ' [%s] END    result=%s  elapsed=%ss\n' "$name" "$result" "$elapsed"
printf '============================================================\n'
printf '\n'
exit "$rc"
