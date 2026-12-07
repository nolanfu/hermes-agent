"""Fork: ``gateway_platform_event`` ``final_delivered`` from ``send_final_ledgered``."""

from types import SimpleNamespace
from unittest.mock import patch

from gateway.final_delivery_event import emit_final_delivered, final_delivered_payload
from gateway.platforms.base import SendResult


def _event(message_id="4810", ledger_message_id=None, thread_id=None):
    source = SimpleNamespace(platform=SimpleNamespace(value="telegram"), chat_id=-100123, thread_id=thread_id)
    return SimpleNamespace(source=source, message_id=message_id, ledger_message_id=ledger_message_id)


def test_payload_lists_chunks_in_send_order():
    res = SendResult(success=True, message_id="503", continuation_message_ids=("501", "502"))
    p = final_delivered_payload(_event(), "sk", res)
    assert p == {"chat_id": "-100123", "thread_id": None, "session_key": "sk", "inbound_message_id": "4810",
                 "message_ids": ["501", "502", "503"], "success": True}


def test_payload_uses_raw_send_order_and_dedupes():
    rich = SendResult(success=True, message_id="3", continuation_message_ids=("2", "3"),
                      raw_response={"message_ids": ["1", "2", "3"]})
    assert final_delivered_payload(_event(), "sk", rich)["message_ids"] == ["1", "2", "3"]
    plain = SendResult(success=True, message_id="1", raw_response={"message_ids": ["1", "2"]})
    assert final_delivered_payload(_event(), "sk", plain)["message_ids"] == ["1", "2"]


def test_payload_prefers_ledger_id_and_keeps_thread():
    p = final_delivered_payload(_event(message_id="9", ledger_message_id="7", thread_id=42), "sk",
                                SendResult(success=True, message_id="1"))
    assert p["inbound_message_id"] == "7" and p["thread_id"] == "42"


def test_emit_invokes_hook_only_on_success():
    calls = []
    with patch("hermes_cli.lifecycle.has_hook", return_value=True), \
         patch("hermes_cli.lifecycle.invoke_hook", side_effect=lambda *a, **k: calls.append((a, k))):
        emit_final_delivered(_event(), "sk", SendResult(success=False, error="flood"))
        assert calls == []
        emit_final_delivered(_event(), "sk", SendResult(success=True, message_id="5"))
    (args, kwargs), = calls
    assert args == ("gateway_platform_event",)
    assert kwargs["platform"] == "telegram" and kwargs["event_type"] == "final_delivered"
    assert kwargs["payload"]["message_ids"] == ["5"]


def test_emit_swallows_hook_errors():
    with patch("hermes_cli.lifecycle.has_hook", return_value=True), \
         patch("hermes_cli.lifecycle.invoke_hook", side_effect=RuntimeError("plugin blew up")):
        emit_final_delivered(_event(), "sk", SendResult(success=True, message_id="5"))  # must not raise


def test_no_hook_no_call():
    with patch("hermes_cli.lifecycle.has_hook", return_value=False), \
         patch("hermes_cli.lifecycle.invoke_hook") as inv:
        emit_final_delivered(_event(), "sk", SendResult(success=True, message_id="5"))
    inv.assert_not_called()


# -- through the real Telegram adapter ----------------------------------------------------------

import pytest
from unittest.mock import AsyncMock, MagicMock

from gateway import rich_sent_store
from gateway.config import PlatformConfig
from gateway.platforms.base import MessageEvent
from gateway.session import SessionSource
from gateway.config import Platform


@pytest.fixture
def tg(tmp_path, monkeypatch):
    from plugins.platforms.telegram.adapter import TelegramAdapter
    monkeypatch.setattr(rich_sent_store, "_store_path", lambda: str(tmp_path / "sent.json"))
    monkeypatch.setattr("plugins.platforms.telegram.adapter.asyncio.sleep", AsyncMock())
    a = TelegramAdapter(PlatformConfig(enabled=True, token="fake-token"))
    a._bot = MagicMock()
    a._rich_messages_enabled = False
    a._bot.do_api_request = AsyncMock(side_effect=RuntimeError("rich unavailable"))
    return a


@pytest.mark.asyncio
async def test_split_final_through_send_final_ledgered_reports_every_chunk(tg):
    object.__setattr__(tg, "MAX_MESSAGE_LENGTH", 160)
    ids = iter(range(900, 950))
    tg._bot.send_message = AsyncMock(side_effect=lambda **kw: SimpleNamespace(message_id=next(ids)))
    source = SessionSource(platform=Platform.TELEGRAM, chat_id="-100123", chat_type="group")
    event = MessageEvent(text="q", source=source, message_id="4810")
    content = " ".join(f"word{i}" for i in range(120))
    calls = []
    with patch("hermes_cli.lifecycle.has_hook", return_value=True), \
         patch("hermes_cli.lifecycle.invoke_hook", side_effect=lambda *a, **k: calls.append(k)):
        result, _ = await tg.send_final_ledgered(event, "agent:main:telegram:group:-100123", content, {},
                                                 reply_to=None)
    assert result.success
    (kw,) = [c for c in calls if c.get("event_type") == "final_delivered"]
    payload = kw["payload"]
    assert kw["platform"] == "telegram"
    assert payload["chat_id"] == "-100123" and payload["inbound_message_id"] == "4810"
    # v0.23.6 plain Telegram send reports the first chunk as message_id and the rest only in raw_response.
    assert payload["message_ids"] == [str(i) for i in result.raw_response["message_ids"]]
    assert len(payload["message_ids"]) >= 2 and len(set(payload["message_ids"])) == len(payload["message_ids"])
