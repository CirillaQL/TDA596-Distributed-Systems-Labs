#!/usr/bin/env bash
set -euo pipefail

# Opens a local tmux session connected via SSH to all Terraform-managed EC2 Chord nodes.
# Modes: demo (auto-start chord) | manual (pre-fill commands only) | kademlia (auto-start chord-kademlia) | stop

SESSION="chord-cloud"
MODE="${1:-demo}"
SSH_USER="${SSH_USER:-ec2-user}"
SSH_KEY="${SSH_KEY:-}"
CHORD_PORT="${CHORD_PORT:-4170}"
TS_MS="${TS_MS:-1000}"
TFF_MS="${TFF_MS:-300}"
TCP_MS="${TCP_MS:-1000}"
R_SUCC="${R_SUCC:-4}"
AUTO_REFRESH="${AUTO_REFRESH:-1}"

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
TF_DIR="$REPO_ROOT/lab3/deploy/terraform"

if [[ "$MODE" == "stop" ]]; then
  tmux kill-session -t "$SESSION" 2>/dev/null || true
  echo "Stopped local tmux session '$SESSION'."
  exit 0
fi

for cmd in tmux terraform python3 ssh; do
  if ! command -v "$cmd" >/dev/null 2>&1; then
    echo "Error: required command '$cmd' not found." >&2
    exit 1
  fi
done

if [[ "$AUTO_REFRESH" == "1" ]]; then
  echo "Refreshing Terraform state to sync latest EC2 public IPs..."
  terraform -chdir="$TF_DIR" apply -refresh-only -auto-approve >/dev/null
fi

TF_JSON="$(terraform -chdir="$TF_DIR" output -json)"
IMAGE="$(python3 -c 'import json,sys; print(json.load(sys.stdin)["chord_image"]["value"])' <<<"$TF_JSON")"
BOOT_IP="$(python3 -c 'import json,sys; print(json.load(sys.stdin)["bootstrap_private_ip"]["value"])' <<<"$TF_JSON")"

mapfile_compat() {
  python3 -c '
import json, sys
nodes = json.load(sys.stdin)["nodes"]["value"]
for n in nodes:
    print(n["index"], n["public_ip"], n["private_ip"], sep="|")
' <<<"$TF_JSON"
}

NODE_LINES=()
while IFS= read -r line; do
  [[ -n "$line" ]] && NODE_LINES+=("$line")
done < <(mapfile_compat)

if ((${#NODE_LINES[@]} == 0)); then
  echo "Error: no EC2 nodes found in terraform output. Run 'terraform apply' first." >&2
  exit 1
fi

SSH_OPTS="-o StrictHostKeyChecking=accept-new -o ServerAliveInterval=30"
if [[ -n "$SSH_KEY" ]]; then
  SSH_OPTS="$SSH_OPTS -i $SSH_KEY"
fi

ENTRYPOINT_FLAG=""
if [[ "$MODE" == "kademlia" ]]; then
  ENTRYPOINT_FLAG="--entrypoint /usr/local/bin/chord-kademlia"
fi

tmux kill-session -t "$SESSION" 2>/dev/null || true

PANES=()
FIRST_PANE="$(tmux new-session -d -s "$SESSION" -x 220 -y 60 -P -F '#{pane_id}')"
PANES+=("$FIRST_PANE")

for ((i = 1; i < ${#NODE_LINES[@]}; i++)); do
  NEW_PANE="$(tmux split-window -t "$SESSION" -P -F '#{pane_id}')"
  PANES+=("$NEW_PANE")
  tmux select-layout -t "$SESSION" tiled >/dev/null
done

tmux set-option -t "$SESSION" mouse on >/dev/null
tmux set-option -t "$SESSION" pane-border-status top >/dev/null
tmux set-option -t "$SESSION" pane-border-format " #{pane_title} " >/dev/null
tmux select-layout -t "$SESSION" tiled >/dev/null

for ((i = 0; i < ${#NODE_LINES[@]}; i++)); do
  IFS='|' read -r IDX PUB_IP PRIV_IP <<<"${NODE_LINES[$i]}"
  PANE="${PANES[$i]}"
  tmux select-pane -t "$PANE" -T "ec2-$IDX ($PRIV_IP | $PUB_IP)"

  tmux send-keys -t "$PANE" "ssh $SSH_OPTS $SSH_USER@$PUB_IP" C-m
  sleep 0.3

  if ((IDX == 0)); then
    RUN_CMD="docker run --rm -it --network host -v ~/chord-files:/data $ENTRYPOINT_FLAG $IMAGE -a $PRIV_IP -p $CHORD_PORT --ts $TS_MS --tff $TFF_MS --tcp $TCP_MS -r $R_SUCC"
  else
    RUN_CMD="docker run --rm -it --network host -v ~/chord-files:/data $ENTRYPOINT_FLAG $IMAGE -a $PRIV_IP -p $CHORD_PORT --ja $BOOT_IP --jp $CHORD_PORT --ts $TS_MS --tff $TFF_MS --tcp $TCP_MS -r $R_SUCC"
  fi

  if [[ "$MODE" == "manual" ]]; then
    tmux send-keys -t "$PANE" "$RUN_CMD"
  else
    if ((IDX == 0)); then
      sleep 2.0
    else
      sleep 0.5
    fi
    tmux send-keys -t "$PANE" "$RUN_CMD" C-m
  fi
done

echo "Cloud tmux session '$SESSION' ready (${#NODE_LINES[@]} EC2 nodes, mode=$MODE)."
if [[ "${DETACH:-0}" != "1" && -t 0 && -t 1 && -z "${TMUX:-}" ]]; then
  exec tmux attach -t "$SESSION"
elif [[ "${DETACH:-0}" != "1" && -t 0 && -t 1 && -n "${TMUX:-}" ]]; then
  exec tmux switch-client -t "$SESSION"
else
  echo "Attach manually with: tmux attach -t $SESSION"
fi
