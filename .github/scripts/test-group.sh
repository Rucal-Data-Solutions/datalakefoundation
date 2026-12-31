#!/usr/bin/env bash
# Runs one group of test suites. CI runs the groups next to each other (test.yml).
#
#   .github/scripts/test-group.sh <group> [--all]
#
# Without --all the cases tagged datalake.RepeatedVariant are left out.
set -euo pipefail
cd "$(dirname "$0")/../.."

# The named groups. "rest" is every other suite, so a new or renamed suite runs there.
declare -A named=(
  [historic-one-merge]="datalake.processing.HistoricOneMergeSpec"
  [moved-keys-partitions]="datalake.processing.MergeMovedKeysSpec datalake.processing.PartitionValuesSpec"
  [hash-migration]="datalake.processing.HashMigrationSpec"
)

usage() {
  echo "usage: $0 <group> [--all], group is one of: ${!named[*]} rest" >&2
  exit 2
}

[[ $# -ge 1 && $# -le 2 ]] || usage
group=$1
[[ $# -eq 1 || $2 == "--all" ]] || usage

# CI passes the size of its matrix, so a group that is missing there fails the build.
if [[ -n "${GROUP_COUNT:-}" && "$GROUP_COUNT" -ne $((${#named[@]} + 1)) ]]; then
  echo "error: the CI matrix has $GROUP_COUNT groups, $0 has $((${#named[@]} + 1))" >&2
  exit 2
fi

if [[ $group == "rest" ]]; then
  suites="*"
  for name in "${!named[@]}"; do
    for suite in ${named[$name]}; do
      suites+=" -$suite"
    done
  done
elif [[ $group =~ ^[a-z-]+$ && -n "${named[$group]:-}" ]]; then
  suites=${named[$group]}
  # sbt passes when nothing matches, so a renamed suite would leave its group empty.
  for suite in $suites; do
    if [[ ! -f "src/test/scala/${suite//.//}.scala" ]]; then
      echo "error: suite $suite of group $group does not exist" >&2
      exit 2
    fi
  done
else
  usage
fi

command="testOnly $suites"
[[ $# -eq 2 ]] || command+=" -- -l datalake.RepeatedVariant"

echo "sbt \"$command\""
exec sbt "$command"
