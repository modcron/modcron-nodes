#!/bin/sh
# SPDX-License-Identifier: Apache-2.0
#
# The tests the default, quick test run leaves out (tagged "slow"), read from the test sources, one per
# line: "<module directory> <class>" for a tagged class, "<module directory> <class>#<method>" for a
# tagged method. A full run (-Dfull) must show each of them in that module's surefire reports; a check
# that reads this list fails a full run in which one is missing, so a run that left them out is never
# taken for a full one.
#
#   scripts/slow-tests.sh [repository directory]     (default: the one this script is in)
#
# The same script, word for word, is in each repository that tags tests.
set -eu
cd "${1:-$(dirname "$0")/..}"
grep -rlE '@(org\.junit\.jupiter\.api\.)?Tag\("slow"\)' --include='*.java' . 2>/dev/null | sort |
  while read -r f; do
    module=$(printf '%s\n' "$f" | sed -E 's|^\./||; s|/?src/test/java/.*||')
    [ -n "$module" ] || module=.
    pkg=$(sed -nE 's/^package ([a-zA-Z0-9_.]+);.*/\1/p' "$f" | head -n 1)
    cls=$(basename "$f" .java)
    # the declaration after each tag: the class itself, or one of its methods
    awk -v m="$module" -v c="${pkg:+$pkg.}$cls" '
      /@(org\.junit\.jupiter\.api\.)?Tag\("slow"\)/ { tagged = 1; next }
      tagged && /^[[:space:]]*@/ { next }
      tagged && /(^|[[:space:]])(class|record|enum|interface)[[:space:]]/ { print m " " c; tagged = 0; next }
      tagged && match($0, /[A-Za-z0-9_]+[[:space:]]*\(/) {
        name = substr($0, RSTART, RLENGTH); sub(/[[:space:]]*\($/, "", name)
        print m " " c "#" name; tagged = 0; next
      }
      tagged && NF { tagged = 0 }
    ' "$f"
  done
