"""Ops llm."""

from __future__ import annotations



def _history_messages(chat_history: list | None, limit: int = 10) -> list[dict]:
    out: list[dict] = []
    for msg in (chat_history or [])[-limit:]:
        role = str((msg or {}).get("role") or "user").strip().lower()
        content = str((msg or {}).get("content") or "").strip()
        if role not in {"user", "assistant"} or not content:
            continue
        out.append({"role": role, "content": content})
    return out


def _extract_text(response) -> str:
    parts: list[str] = []
    for block in getattr(response, "content", []) or []:
        text = getattr(block, "text", None)
        if text:
            parts.append(text)
    return "\n".join(part.strip() for part in parts if str(part).strip()).strip()
