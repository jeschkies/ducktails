#!/usr/bin/env bash
# An allocation flamegraph for one query.
#
#   scripts/alloc-flamegraph.sh '{} | logfmt | duration>10ms'
#   scripts/alloc-flamegraph.sh 'count_over_time({}[5m])' 1m
#   UNIT=bytes scripts/alloc-flamegraph.sh 'count_over_time({}[5m])' 1m
#
# Width is the *number* of allocations by default, or their size with
# `UNIT=bytes`. Not time: the base of each flame is the allocator, so read
# upwards to see who asked. Open the SVG in a browser — frames are clickable.
#
# Needs: cargo install dhat-to-flamegraph inferno
set -euo pipefail

query=${1:?usage: alloc-flamegraph.sh <logql> [step]}
step=${2:-}
unit=${UNIT:-blocks}
out=${OUT:-dhat-$unit.svg}

# Counting allocations leaves far more frames above the default 0.1% threshold
# than weighing them does, and an SVG with every one of them is unopenable.
case $unit in
  blocks) minwidth=0.5 ;;
  *) minwidth=0.1 ;;
esac

# The `profiling` profile is `release` plus symbols, so dhat can name frames
# without slowing every other release build down.
cargo build --profile profiling --example profile
./target/profiling/examples/profile "$query" $step

# `total` counts everything allocated over the run; `heap-max` would count only
# what is resident at the high-water mark. The addresses in dhat's frame names
# are stripped so that identical functions merge into one frame.
dhat-to-flamegraph --metric total --unit "$unit" --format folded dhat-heap.json \
  | sed 's/0x[0-9a-f]*: //g' \
  | inferno-flamegraph \
      --title "ducktails: $unit allocated — $query" \
      --countname "$unit" \
      --minwidth "$minwidth" \
      --colors rust \
  > "$out"

echo "wrote $out"
