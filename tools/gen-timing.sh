#!/usr/bin/env bash
# =============================================================================
# gen-timing.sh — regenerate evidence/version-matrix/timing-data.txt from the
# raw S1–S8 evidence files, so the timing table can never drift from them.
#
# Why this exists: the hand-maintained table kept the *first* KRaft pass
# numbers after all seven KRaft builds were re-run (see the "KRaft S6–S8 note"
# in evidence/version-matrix/README.md) — every KRaft row disagreed with its
# own evidence file. Generating it removes that failure mode.
#
# Usage:
#   ./tools/gen-timing.sh           # rewrite timing-data.txt
#   ./tools/gen-timing.sh --check   # exit 1 if timing-data.txt is stale
#
# Extracted per file (first match; ZK and KRaft harnesses word S4/S5 differently):
#   S1 = "新 leader=N 用时 Xms"                       (leader failover)
#   S4 = "晋升[+选举]后 Leader=3 ISR=3 用时 Xms"        (file edit → observer leads)
#   S5 = "observer [3 ]进入|追平进 ISR 用时 Xms"         (lagging observer admitted)
# A file missing any of the three fails loudly — a silent blank would look like data.
# =============================================================================
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
VM="$ROOT/evidence/version-matrix"; OLD="$ROOT/evidence/old-versions-real-machine"
OUT="$VM/timing-data.txt"

first_ms() { grep -oE "$1" "$2" | head -1 | grep -oE '[0-9]+ms' | tail -1 || true; }

row() {  # row <label> <file>
  local s1 s4 s5
  s1=$(first_ms '新 leader=[0-9]+ 用时 [0-9]+ms' "$2")
  s4=$(first_ms '晋升(\+选举)?后 Leader=[0-9]+ ISR=[0-9,]+ 用时 [0-9]+ms' "$2")
  s5=$(first_ms '(进入|追平进) ISR 用时 [0-9]+ms' "$2")
  if [ -z "$s1" ] || [ -z "$s4" ] || [ -z "$s5" ]; then
    echo "gen-timing: missing timing in $2 (S1='$s1' S4='$s4' S5='$s5')" >&2; exit 2
  fi
  echo "$1 S1=$s1 S4=$s4 S5=$s5"
}

gen() {
  echo "# 全版本 S1-S8 真机验证时间数据 —— 由 tools/gen-timing.sh 从原始证据生成，勿手改"
  echo "# 格式: 模式-版本 S1(leader failover) S4(晋升: 改文件→observer 当 leader) S5(滞后 observer 追平进 ISR)"
  for v in 2.7.2 2.8.1 2.8.2 3.3.2; do row "zk-$v" "$OLD/scenario-$v.txt"; done
  for f in $(ls "$VM"/zk-*.txt | sort -V); do b=$(basename "$f" .txt); row "$b" "$f"; done
  for f in $(ls "$VM"/kraft-*.txt | sort -V); do b=$(basename "$f" .txt); row "$b" "$f"; done
}

if [ "${1:-}" = "--check" ]; then
  if diff -u "$OUT" <(gen) >/dev/null; then echo "timing-data.txt is current"; else
    echo "timing-data.txt is STALE — run tools/gen-timing.sh" >&2; diff -u "$OUT" <(gen) >&2 || true; exit 1; fi
else
  gen > "$OUT.tmp" && mv "$OUT.tmp" "$OUT" && echo "wrote $OUT ($(grep -vc '^#' "$OUT") rows)"
fi
