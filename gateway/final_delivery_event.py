"""``gateway_platform_event`` ``final_delivered``: tell plugins which platform message IDs a
turn's final reply landed as (fork-only event; upstream has no delivered-IDs hook yet).

Best effort, like the delivery ledger: a plugin failure must never fail or delay a send."""

from __future__ import annotations

import logging
from typing import Any

logger = logging.getLogger(__name__)

EVENT_TYPE = "final_delivered"


def _sent_ids(result: Any) -> list[str]:
    """Every id a final landed as. Adapters disagree on the shape (v0.23.6 Telegram plain send:
    ``message_id`` = FIRST chunk, full list only in ``raw_response["message_ids"]``; rich send:
    ``continuation_message_ids`` = chunks[1:] and ``message_id`` = last), so the raw send-order
    list wins when present, then continuations, then ``message_id``."""
    raw = getattr(result, "raw_response", None)
    raw_ids = raw.get("message_ids") if isinstance(raw, dict) else None
    ids = [str(i) for i in raw_ids if i is not None] if isinstance(raw_ids, (list, tuple)) else []
    ids += [str(i) for i in (getattr(result, "continuation_message_ids", None) or ()) if i is not None]
    if getattr(result, "message_id", None) is not None:
        ids.append(str(result.message_id))
    return ids


def final_delivered_payload(event: Any, session_key: str, result: Any) -> dict[str, Any]:
    """Payload for one delivered final. ``message_ids`` lists every message the final landed as,
    in send order, without duplicates."""
    source = event.source
    ids: list[str] = []
    for i in _sent_ids(result):
        if i not in ids:
            ids.append(i)
    inbound = getattr(event, "ledger_message_id", None) or getattr(event, "message_id", None)
    thread_id = getattr(source, "thread_id", None)
    return {
        "chat_id": str(source.chat_id),
        "thread_id": str(thread_id) if thread_id else None,
        "session_key": session_key,
        "inbound_message_id": str(inbound) if inbound else None,
        "message_ids": ids,
        "success": bool(getattr(result, "success", False)),
    }


def emit_final_delivered(event: Any, session_key: str, result: Any) -> None:
    try:
        if not getattr(result, "success", False):
            return
        from hermes_cli.lifecycle import has_hook, invoke_hook
        if not has_hook("gateway_platform_event"):
            return
        platform = getattr(event.source.platform, "value", event.source.platform)
        invoke_hook("gateway_platform_event", platform=str(platform), event_type=EVENT_TYPE,
                    payload=final_delivered_payload(event, session_key, result))
    except Exception:
        logger.debug("final_delivered hook dispatch failed", exc_info=True)
