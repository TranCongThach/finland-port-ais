#!/usr/bin/env bash
# PostToolUse (Edit|Write): sửa file .py của dự án thì chạy ruff và pytest cùng lúc; lỗi trả về cho Claude (exit 2).
f=$(jq -r '.tool_response.filePath // .tool_input.file_path // empty')
cd "$CLAUDE_PROJECT_DIR" || exit 0
case "$f" in "$PWD"/*.py) ;; *) exit 0 ;; esac
[ -x .venv/bin/ruff ] || { echo "Chưa có .venv, chạy: uv sync" >&2; exit 2; }
tmp=$(mktemp) || exit 0
trap 'rm -f "$tmp"' EXIT
.venv/bin/python -m pytest -q >"$tmp" 2>&1 & p=$!
lint=$(.venv/bin/ruff check . 2>&1); l=$?
wait "$p"; t=$?
[ $l -eq 0 ] || echo "$lint" >&2
[ $t -eq 0 ] || tail -40 "$tmp" >&2
[ $l -eq 0 ] && [ $t -eq 0 ] || exit 2
