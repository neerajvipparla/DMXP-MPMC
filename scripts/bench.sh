#!/usr/bin/env bash
# Run the queue benchmark several times and save the median and range of each figure.
#
#   scripts/bench.sh [output-file]
#
# RUNS          number of runs (default 3)
# BENCH_COMMIT  commit to record, when measuring a tree without git metadata
# BENCH_NOTE    extra line for the header, e.g. what else the machine was doing
#
# The benchmark deletes the default DMXP shared memory; stop DMXP apps first.
set -euo pipefail
cd "$(dirname "$0")/.."

runs=${RUNS:-3}
commit=${BENCH_COMMIT:-$(git rev-parse --short HEAD)}
if [ -z "${BENCH_COMMIT:-}" ] && ! git diff --quiet HEAD -- src benches Cargo.toml; then
    commit="$commit-dirty"
fi
os="$(uname -s) $(uname -r) $(uname -m)"
if [ "$(uname -s)" = Darwin ]; then
    cpu="$(sysctl -n machdep.cpu.brand_string), $(sysctl -n hw.ncpu) cores"
else
    model=$(LC_ALL=C lscpu | sed -n 's/^Model name: *//p' | head -1)
    cpu="${model:-unknown}, $(nproc) cores"
fi
out=${1:-docs/benchmark/$(date +%F)-$(uname -s | tr '[:upper:]' '[:lower:]')-$(uname -m)-$commit.txt}

raw=$(mktemp)
log=$(mktemp)
trap 'rm -f "$raw" "$log"' EXIT
cargo bench --quiet --bench queue --no-run
for ((i = 1; i <= runs; i++)); do
    echo "run $i of $runs" >&2
    # Keep compiler warnings quiet, but show everything if a run fails.
    cargo bench --quiet --bench queue >>"$raw" 2>"$log" || { cat "$log" >&2; exit 1; }
done

mkdir -p "$(dirname "$out")"
{
    echo "commit: $commit"
    echo "os:     $os"
    echo "cpu:    $cpu"
    echo "runs:   $runs (each cell is: median (min-max))"
    [ -z "${BENCH_NOTE:-}" ] || echo "note:   $BENCH_NOTE"
    echo
    awk '
        function cell(key,    n, i, j, t, v, mid) {
            n = count[key]
            for (i = 1; i <= n; i++) v[i] = val[key, i]
            for (i = 2; i <= n; i++)
                for (j = i; j > 1 && v[j] + 0 < v[j - 1] + 0; j--) {
                    t = v[j]; v[j] = v[j - 1]; v[j - 1] = t
                }
            mid = n % 2 ? v[(n + 1) / 2] : (v[n / 2] + v[n / 2 + 1]) / 2
            return sprintf("%.2f (%.2f-%.2f)", mid, v[1], v[n])
        }
        function add(key, x) { val[key, ++count[key]] = x }
        $1 == "row" && $2 != "case" {
            if (!($2 in seen)) { seen[$2] = 1; order[++cases] = $2 }
            for (m = 3; m <= 6; m++) add($2 SUBSEP m, $m)
        }
        # criterion: send_receive_64B  time:  [low unit mid unit high unit]
        /time: +\[/ { gsub(/[][]/, " "); for (i = 1; i <= NF; i++) if ($i == "time:") { add("rtt", $(i + 3)); unit = $(i + 4) } }
        END {
            format = "%-18s %-22s %-22s %-24s %s\n"
            printf format, "case", "Mmsg/s", "p50 us", "p99 us", "p99.9 us"
            for (c = 1; c <= cases; c++) {
                k = order[c]
                printf format, k, cell(k SUBSEP 3), cell(k SUBSEP 4), cell(k SUBSEP 5), cell(k SUBSEP 6)
            }
            if (count["rtt"]) printf "\nuncontended send+receive, 64B, %s: %s\n", unit, cell("rtt")
        }
    ' "$raw"
} >"$out"
cat "$out"
echo "saved to $out" >&2
