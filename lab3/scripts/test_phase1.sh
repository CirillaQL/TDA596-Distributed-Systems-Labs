#!/usr/bin/env bash
set -euo pipefail

# Launches an 8-node Chord ring in tmux for Phase 1 testing (modes: demo | auto | stop).

SESSION="chord-phase1"
MODE="${1:-demo}"
BASE_PORT="${BASE_PORT:-4170}"
NODE_COUNT=8
TS_MS="${TS_MS:-500}"
TFF_MS="${TFF_MS:-200}"
TCP_MS="${TCP_MS:-500}"
R_SUCC="${R_SUCC:-4}"

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
TMP_DIR="/tmp/chord-phase1-test"
BIN_PATH="$TMP_DIR/chord"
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

if ! command -v tmux >/dev/null 2>&1; then
  echo "Error: tmux is not installed." >&2
  exit 1
fi

stop_session
mkdir -p "$FILES_DIR"

echo "Building chord binary to $BIN_PATH ..."
(cd "$REPO_ROOT" && go build -o "$BIN_PATH" ./lab3/cmd/chord)

printf 'Hello from Chord Phase 1!\n' > "$FILES_DIR/Hello.txt"
printf 'Alpha distributed payload\n' > "$FILES_DIR/Alpha.txt"
printf 'Beta distributed payload\n'  > "$FILES_DIR/Beta.txt"
printf 'Gamma distributed payload\n' > "$FILES_DIR/Gamma.txt"

# Create 8 tiled panes and track each pane by its stable pane_id (%N).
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

# Start chord-1 (create ring), then chord-2..chord-8 (join ring).
for ((i = 0; i < NODE_COUNT; i++)); do
  NODE_NUM=$((i + 1))
  NODE_NAME="chord-$NODE_NUM"
  PORT=$((BASE_PORT + i))
  PANE="${PANES[$i]}"
  tmux select-pane -t "$PANE" -T "$NODE_NAME (127.0.0.1:$PORT)"

  if ((i == 0)); then
    CMD="echo '=== $NODE_NAME (127.0.0.1:$PORT) ===' && $BIN_PATH -a 127.0.0.1 -p $PORT --ts $TS_MS --tff $TFF_MS --tcp $TCP_MS -r $R_SUCC"
  else
    CMD="echo '=== $NODE_NAME (127.0.0.1:$PORT) ===' && $BIN_PATH -a 127.0.0.1 -p $PORT --ja 127.0.0.1 --jp $BASE_PORT --ts $TS_MS --tff $TFF_MS --tcp $TCP_MS -r $R_SUCC"
  fi

  tmux send-keys -t "$PANE" "$CMD" C-m
  if ((i == 0)); then
    sleep 0.6
  else
    sleep 0.25
  fi
done

echo "Waiting for 8-node ring stabilization..."
sleep 2.5

if [[ "$MODE" == "auto" ]]; then
  echo "[1/3] Storing 4 files from different nodes..."
  tmux send-keys -t "${PANES[0]}" "StoreFile $FILES_DIR/Hello.txt" C-m
  tmux send-keys -t "${PANES[2]}" "StoreFile $FILES_DIR/Alpha.txt" C-m
  tmux send-keys -t "${PANES[4]}" "StoreFile $FILES_DIR/Beta.txt" C-m
  tmux send-keys -t "${PANES[6]}" "StoreFile $FILES_DIR/Gamma.txt" C-m
  sleep 1

  echo "[2/3] Looking up files across remote nodes..."
  tmux send-keys -t "${PANES[1]}" "Lookup Hello.txt" C-m
  tmux send-keys -t "${PANES[3]}" "Lookup Alpha.txt" C-m
  tmux send-keys -t "${PANES[5]}" "Lookup Beta.txt" C-m
  tmux send-keys -t "${PANES[7]}" "Lookup Gamma.txt" C-m
  sleep 1

  check_pane() {
    local idx="$1"
    local expected="$2"
    local out
    out="$(tmux capture-pane -t "${PANES[$idx]}" -p -S -50)"
    if ! grep -Fq "$expected" <<<"$out"; then
      echo "FAIL: node-$idx output missing expected string: $expected" >&2
      echo "$out" >&2
      stop_session
      exit 1
    fi
  }

  check_pane 1 "Hello from Chord Phase 1!"
  check_pane 3 "Alpha distributed payload"
  check_pane 5 "Beta distributed payload"
  check_pane 7 "Gamma distributed payload"
  echo "  -> All 4 cross-ring lookups matched."

  echo "[3/3] Killing node-2 & node-5, verifying ring self-healing and post-crash StoreFile/Lookup..."
  tmux send-keys -t "${PANES[2]}" C-c
  tmux send-keys -t "${PANES[5]}" C-c
  sleep 2.5

  printf 'Post-crash surviving payload\n' > "$FILES_DIR/AfterCrash.txt"
  tmux send-keys -t "${PANES[0]}" "StoreFile $FILES_DIR/AfterCrash.txt" C-m
  sleep 0.8
  tmux send-keys -t "${PANES[7]}" "Lookup AfterCrash.txt" C-m
  tmux send-keys -t "${PANES[0]}" "PrintState" C-m
  sleep 1

  check_pane 7 "Post-crash surviving payload"
  check_pane 0 "Successors ($R_SUCC):"
  echo "  -> Post-crash ring healing, StoreFile, Lookup, and PrintState verified."

  stop_session
  echo "PASS: Phase 1 8-node tmux verification succeeded."
  exit 0
fi

# Interactive demo mode: leave all 8 nodes clean and ready for manual commands.

echo "8-node Chord ring is running in tmux session '$SESSION'."
echo "Sample files available in: $FILES_DIR"
echo "Tips: click any pane to type commands; Ctrl+C kills a node; Up+Enter restarts it."
echo "Cleanup: ./lab3/scripts/test_phase1.sh stop"

if [[ "${DETACH:-0}" != "1" && -t 0 && -t 1 && -z "${TMUX:-}" ]]; then
  exec tmux attach -t "$SESSION"
elif [[ "${DETACH:-0}" != "1" && -t 0 && -t 1 && -n "${TMUX:-}" ]]; then
  exec tmux switch-client -t "$SESSION"
else
  echo "Attach manually with: tmux attach -t $SESSION"
fi
