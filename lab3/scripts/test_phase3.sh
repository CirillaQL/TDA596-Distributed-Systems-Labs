#!/usr/bin/env bash
set -euo pipefail

# Launches an 8-node Chord-Kademlia ring in tmux for Phase 3 demo & testing.
# Modes: demo (default) | manual | auto | bench | stop

SESSION="chord-phase3"
MODE="${1:-demo}"
BASE_PORT="${BASE_PORT:-4270}"
NODE_COUNT=8
TS_MS="${TS_MS:-500}"
TFF_MS="${TFF_MS:-200}"
TCP_MS="${TCP_MS:-500}"
R_SUCC="${R_SUCC:-4}"
K_BUCKET="${K_BUCKET:-8}"
ALPHA="${ALPHA:-3}"
OPT="${OPT:-0}"

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
TMP_DIR="/tmp/chord-phase3-test"
BIN_PATH="$TMP_DIR/chord-kademlia"
FILES_DIR="$TMP_DIR/files"

stop_session() {
  tmux kill-session -t "$SESSION" 2>/dev/null || true
  rm -rf "$TMP_DIR"
}

if [[ "$MODE" == "stop" ]]; then
  stop_session
  echo "Stopped tmux session '$SESSION' and cleaned $TMP_DIR."
  exit 0
fi

if [[ "$MODE" == "bench" ]]; then
  echo "Running Chord vs Chord-Kademlia comparative benchmarks..."
  (cd "$REPO_ROOT" && go test -v -count=1 ./lab3/bench)
  exit 0
fi

if ! command -v tmux >/dev/null 2>&1; then
  echo "Error: tmux is not installed." >&2
  exit 1
fi

stop_session
mkdir -p "$FILES_DIR"

echo "Building chord-kademlia binary to $BIN_PATH ..."
(cd "$REPO_ROOT" && go build -o "$BIN_PATH" ./lab3/cmd/chord-kademlia)

printf 'Hello from Chord-Kademlia Phase 3!\n' > "$FILES_DIR/Hello.txt"
printf 'Alpha kademlia payload\n' > "$FILES_DIR/Alpha.txt"
printf 'Beta kademlia payload\n'  > "$FILES_DIR/Beta.txt"
printf 'Gamma kademlia payload\n' > "$FILES_DIR/Gamma.txt"

OPT_FLAG=""
if [[ "$OPT" == "1" ]]; then
  OPT_FLAG="--opt"
fi

# Create 8 tiled panes tracked by stable pane_id (%N).
PANES=()
FIRST_PANE="$(tmux new-session -d -s "$SESSION" -x 220 -y 60 -P -F '#{pane_id}')"
PANES+=("$FIRST_PANE")

for ((i = 1; i < NODE_COUNT; i++)); do
  NEW_PANE="$(tmux split-window -t "$SESSION" -P -F '#{pane_id}')"
  PANES+=("$NEW_PANE")
  tmux select-layout -t "$SESSION" tiled >/dev/null
done

tmux set-option -t "$SESSION" mouse on >/dev/null
tmux set-option -t "$SESSION" pane-border-status top >/dev/null
tmux set-option -t "$SESSION" pane-border-format " #{pane_title} " >/dev/null
tmux select-layout -t "$SESSION" tiled >/dev/null

for ((i = 0; i < NODE_COUNT; i++)); do
  NODE_NUM=$((i + 1))
  NODE_NAME="chord-$NODE_NUM"
  PORT=$((BASE_PORT + i))
  PANE="${PANES[$i]}"
  tmux select-pane -t "$PANE" -T "$NODE_NAME [kademlia] (127.0.0.1:$PORT)"

  if ((i == 0)); then
    CMD="echo '=== $NODE_NAME [kademlia] (127.0.0.1:$PORT) ===' && $BIN_PATH -a 127.0.0.1 -p $PORT --ts $TS_MS --tff $TFF_MS --tcp $TCP_MS -r $R_SUCC -k $K_BUCKET --alpha $ALPHA $OPT_FLAG"
  else
    CMD="echo '=== $NODE_NAME [kademlia] (127.0.0.1:$PORT) ===' && $BIN_PATH -a 127.0.0.1 -p $PORT --ja 127.0.0.1 --jp $BASE_PORT --ts $TS_MS --tff $TFF_MS --tcp $TCP_MS -r $R_SUCC -k $K_BUCKET --alpha $ALPHA $OPT_FLAG"
  fi

  if [[ "$MODE" == "manual" ]]; then
    tmux send-keys -t "$PANE" "$CMD"
  else
    tmux send-keys -t "$PANE" "$CMD" C-m
    if ((i == 0)); then
      sleep 0.6
    else
      sleep 0.25
    fi
  fi
done

if [[ "$MODE" == "manual" ]]; then
  echo "8-node Chord-Kademlia panes ready in manual mode (press Enter in each pane to start)."
  echo "Sample files available in: $FILES_DIR"
  if [[ "${DETACH:-0}" != "1" && -t 0 && -t 1 && -z "${TMUX:-}" ]]; then
    exec tmux attach -t "$SESSION"
  elif [[ "${DETACH:-0}" != "1" && -t 0 && -t 1 && -n "${TMUX:-}" ]]; then
    exec tmux switch-client -t "$SESSION"
  else
    echo "Attach manually with: tmux attach -t $SESSION"
  fi
  exit 0
fi

echo "Waiting for 8-node Chord-Kademlia ring stabilization..."
sleep 2.5

if [[ "$MODE" == "auto" ]]; then
  echo "[1/4] Storing 4 files from different nodes..."
  tmux send-keys -t "${PANES[0]}" "StoreFile $FILES_DIR/Hello.txt" C-m
  tmux send-keys -t "${PANES[2]}" "StoreFile $FILES_DIR/Alpha.txt" C-m
  tmux send-keys -t "${PANES[4]}" "StoreFile $FILES_DIR/Beta.txt" C-m
  tmux send-keys -t "${PANES[6]}" "StoreFile $FILES_DIR/Gamma.txt" C-m
  sleep 1

  echo "[2/4] Looking up files across remote nodes & checking k-bucket PrintState..."
  tmux send-keys -t "${PANES[1]}" "Lookup Hello.txt" C-m
  tmux send-keys -t "${PANES[3]}" "Lookup Alpha.txt" C-m
  tmux send-keys -t "${PANES[5]}" "Lookup Beta.txt" C-m
  tmux send-keys -t "${PANES[7]}" "Lookup Gamma.txt" C-m
  tmux send-keys -t "${PANES[0]}" "PrintState" C-m
  sleep 1.2

  check_pane() {
    local idx="$1"
    local expected="$2"
    local out
    out="$(tmux capture-pane -t "${PANES[$idx]}" -p -S -80)"
    if ! grep -Fq "$expected" <<<"$out"; then
      echo "FAIL: kad-$idx output missing expected string: $expected" >&2
      echo "$out" >&2
      stop_session
      exit 1
    fi
  }

  check_pane 1 "Hello from Chord-Kademlia Phase 3!"
  check_pane 3 "Alpha kademlia payload"
  check_pane 5 "Beta kademlia payload"
  check_pane 7 "Gamma kademlia payload"
  check_pane 0 "Bucket["
  check_pane 0 "Successors ($R_SUCC):"
  echo "  -> All 4 cross-ring lookups and k-bucket PrintState verified."

  OUT1="$(tmux capture-pane -t "${PANES[1]}" -p -S -40)"
  OWNER_PORT="$(echo "$OUT1" | grep -Eo 'Port=[0-9]+' | tail -n 1 | cut -d= -f2)"
  OWNER_IDX=$((OWNER_PORT - BASE_PORT))
  OTHER_KILL_IDX=$(( (OWNER_IDX + 1) % NODE_COUNT ))
  QUERIER_IDX=$(( (OWNER_IDX + 4) % NODE_COUNT ))

  echo "[3/4] Killing Hello.txt owner kad-$OWNER_IDX (:$OWNER_PORT) and neighbor kad-$OTHER_KILL_IDX..."
  tmux send-keys -t "${PANES[$OWNER_IDX]}" C-c
  tmux send-keys -t "${PANES[$OTHER_KILL_IDX]}" C-c
  sleep 2.5

  echo "[4/4] Verifying Hello.txt survives via Phase 2 replicas & post-crash StoreFile/Lookup..."
  printf 'Post-crash kademlia payload\n' > "$FILES_DIR/AfterCrash.txt"
  tmux send-keys -t "${PANES[$QUERIER_IDX]}" "Lookup Hello.txt" C-m
  tmux send-keys -t "${PANES[$QUERIER_IDX]}" "StoreFile $FILES_DIR/AfterCrash.txt" C-m
  sleep 1
  SURVIVOR_2=$(( (OWNER_IDX + 5) % NODE_COUNT ))
  tmux send-keys -t "${PANES[$SURVIVOR_2]}" "Lookup AfterCrash.txt" C-m
  sleep 1

  check_pane "$QUERIER_IDX" "Hello from Chord-Kademlia Phase 3!"
  check_pane "$SURVIVOR_2" "Post-crash kademlia payload"
  echo "  -> Post-crash failover Lookup and new StoreFile/Lookup verified."

  stop_session
  echo "PASS: Phase 3 8-node Chord-Kademlia tmux verification succeeded."
  exit 0
fi

# Interactive demo mode: leave all 8 nodes clean and ready for manual commands.

echo "8-node Chord-Kademlia ring is running in tmux session '$SESSION' (k=$K_BUCKET alpha=$ALPHA opt=$OPT)."
echo "Sample files available in: $FILES_DIR"
echo "Tips: click any pane to run StoreFile/Lookup/PrintState; Ctrl+C kills a node; Up+Enter restarts it."
echo "Run comparative benchmarks: ./lab3/scripts/test_phase3.sh bench"
echo "Cleanup: ./lab3/scripts/test_phase3.sh stop"

if [[ "${DETACH:-0}" != "1" && -t 0 && -t 1 && -z "${TMUX:-}" ]]; then
  exec tmux attach -t "$SESSION"
elif [[ "${DETACH:-0}" != "1" && -t 0 && -t 1 && -n "${TMUX:-}" ]]; then
  exec tmux switch-client -t "$SESSION"
else
  echo "Attach manually with: tmux attach -t $SESSION"
fi
