from datetime import UTC, datetime

import pytest
from nats.js.errors import NotFoundError

from src.domain.entities import Message, Source
from src.infrastructure.config import Settings
from src.publisher import ensure_topology, publish_message, to_message_create


def make_message(**overrides) -> Message:
    base = {
        "id": "tw-1",
        "author": "Viewer",
        "author_id": "12345",
        "text": "hello",
        "timestamp": datetime.now(UTC),
        "platform": "twitch",
        "stream_id": "98765",
    }
    base.update(overrides)
    return Message(**base)


class FakeStreamContext:
    def __init__(self, broker: "FakeBroker") -> None:
        self._broker = broker
        self.exists = False

    async def stream_info(self, name: str):
        if not self.exists:
            raise NotFoundError(description="not found")
        return {"config": {"name": name}}

    async def add_stream(self, config, subjects=None) -> None:
        self._broker.declared_streams.append((config, subjects))


class FakeConfig:
    def __init__(self, broker: "FakeBroker") -> None:
        self.connection_state = type(
            "_State", (), {"stream": FakeStreamContext(broker)}
        )()


class FakeBroker:
    """Duck-typed NatsBroker stand-in recording stream declare/publish calls."""

    def __init__(self) -> None:
        self.published: list[tuple] = []
        self.declared_streams: list[tuple] = []
        self.config = FakeConfig(self)

    async def connect(self) -> None:
        return None

    async def publish(self, message, subject="", **kwargs) -> None:
        self.published.append((message, subject, kwargs))


def test_to_message_create_maps_fields():
    create = to_message_create(make_message(), "98765")

    assert create.body == "hello"
    assert create.source == Source.TWITCH
    assert create.message_id == "tw-1"
    assert create.author_id == "12345"
    assert create.author == "Viewer"
    assert create.stream_id == "98765"
    assert create.channel_id == "98765"


def test_to_message_create_author_id_falls_back_to_author():
    create = to_message_create(make_message(author_id=""), "98765")
    assert create.author_id == "Viewer"


@pytest.mark.asyncio
async def test_ensure_topology_declares_stream():
    broker = FakeBroker()
    settings = Settings()

    await ensure_topology(broker, settings)

    assert len(broker.declared_streams) == 1
    config, subjects = broker.declared_streams[0]
    assert config.name == "CHAT_MESSAGES"
    assert "chat.messages.>" in (subjects or config.subjects)
    assert config.max_bytes == 1_073_741_824
    assert config.max_age == 7 * 24 * 3600
    assert config.duplicate_window == 120


@pytest.mark.asyncio
async def test_ensure_topology_skips_existing_stream():
    broker = FakeBroker()
    broker.config.connection_state.stream.exists = True

    await ensure_topology(broker, Settings())

    assert broker.declared_streams == []


@pytest.mark.asyncio
async def test_ensure_topology_honors_configured_stream():
    broker = FakeBroker()
    settings = Settings(nats_stream="S1")

    await ensure_topology(broker, settings)

    assert broker.declared_streams[0][0].name == "S1"


@pytest.mark.asyncio
async def test_publish_message_publishes_to_subject():
    broker = FakeBroker()
    settings = Settings()

    await publish_message(broker, make_message(), settings)

    assert len(broker.published) == 1
    _payload, subject, kwargs = broker.published[0]
    assert subject == "chat.messages.twitch"
    assert kwargs["stream"] == "CHAT_MESSAGES"
    assert kwargs["headers"]["Nats-Msg-Id"] == "TWITCH:tw-1"


@pytest.mark.asyncio
async def test_publish_message_payload_is_unchanged():
    broker = FakeBroker()
    settings = Settings()

    await publish_message(broker, make_message(), settings)

    payload, *_ = broker.published[0]
    assert payload == {
        "body": "hello",
        "source": 0,
        "message_id": "tw-1",
        "author_id": "12345",
        "author": "Viewer",
        "stream_id": "98765",
        "channel_id": "98765",
    }


@pytest.mark.asyncio
async def test_publish_message_uses_message_stream_id_as_channel():
    broker = FakeBroker()
    settings = Settings()

    await publish_message(broker, make_message(stream_id="11111"), settings)

    payload, *_ = broker.published[0]
    assert payload["stream_id"] == "11111"
    assert payload["channel_id"] == "11111"
