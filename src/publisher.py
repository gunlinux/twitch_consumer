"""FastStream (NATS JetStream) publisher for Twitch chat messages."""

import logging

from faststream.nats import (
    DiscardPolicy,
    NatsBroker,
    RetentionPolicy,
    StorageType,
    StreamConfig,
)
from nats.js.errors import NotFoundError

from src.application.schemas import MessageCreate
from src.domain.entities import Message, Source
from src.infrastructure.config import Settings

logger = logging.getLogger(__name__)

STREAM_SUBJECTS = ["chat.messages.>"]
STREAM_MAX_BYTES = 1_073_741_824
STREAM_MAX_AGE = 7 * 24 * 3600
STREAM_DUPLICATE_WINDOW = 120


def make_broker(settings: Settings) -> NatsBroker:
    """Build the NATS broker."""
    return NatsBroker(
        servers=settings.nats_url,
        logger=logger,
    )


async def ensure_topology(broker: NatsBroker, settings: Settings) -> None:
    """Ensure the durable chat stream exists before publishing."""
    await broker.connect()
    stream_manager = broker.config.connection_state.stream
    try:
        await stream_manager.stream_info(settings.nats_stream)
    except NotFoundError:
        await stream_manager.add_stream(
            config=StreamConfig(
                name=settings.nats_stream,
                subjects=STREAM_SUBJECTS,
                max_bytes=STREAM_MAX_BYTES,
                max_age=STREAM_MAX_AGE,
                duplicate_window=STREAM_DUPLICATE_WINDOW,
                retention=RetentionPolicy.LIMITS,
                discard=DiscardPolicy.OLD,
                storage=StorageType.FILE,
            )
        )


def to_message_create(message: Message, channel_id: str) -> MessageCreate:
    """Map a chat Message onto the stream_stats queue payload schema."""
    return MessageCreate(
        body=message.text,
        source=Source.TWITCH,
        message_id=message.id,
        author_id=message.author_id or message.author,
        author=message.author,
        stream_id=message.stream_id or channel_id,
        channel_id=channel_id,
    )


async def publish_message(
    broker: NatsBroker, message: Message, settings: Settings
) -> None:
    """Publish one chat message to the durable NATS stream as JSON."""
    payload = to_message_create(message, message.stream_id)
    await broker.publish(
        payload.model_dump(mode="json"),
        subject=settings.nats_subject,
        stream=settings.nats_stream,
        headers={"Nats-Msg-Id": f"{payload.source.name}:{payload.message_id}"},
    )
    logger.info("Published %s from %s", payload.message_id, payload.author_id)
