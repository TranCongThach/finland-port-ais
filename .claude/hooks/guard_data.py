"""PreToolUse (Bash): hỏi lại trước khi lệnh có thể xóa hoặc sửa dữ liệu gốc trong data/.

Chỉ là lưới an toàn cho lệnh viết thẳng; không phát hiện được đường dẫn nằm trong biến.
"""
import json
import re
import sys

DATA = r"(?:^|[\s'\"=/])data(?:/|[\s'\"]|$)"
DANGER = r"(?:^|[\s;&|(])(?:rm|mv|shred|truncate|rsync|unlink)\s|\bsed\s+-\w*i|\s-delete\b|\bgit\s+clean\b"
REDIRECT = r">\s*['\"]?(?:\S*/)?data/"


def risky(cmd: str) -> bool:
    parts = re.split(r"&&|\|\||;|\n", cmd)
    return any((re.search(DANGER, p) and re.search(DATA, p)) or re.search(REDIRECT, p) for p in parts)


if __name__ == "__main__":
    if risky(json.load(sys.stdin).get("tool_input", {}).get("command", "")):
        print(json.dumps({"hookSpecificOutput": {
            "hookEventName": "PreToolUse", "permissionDecision": "ask",
            "permissionDecisionReason": "Lệnh này có thể xóa hoặc sửa dữ liệu AIS gốc trong data/, không thu lại được.",
        }}))
