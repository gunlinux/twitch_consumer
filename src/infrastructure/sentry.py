"""Optional Sentry error reporting, enabled when sentry_dsn is configured."""

import logging

import sentry_sdk
from sentry_sdk.integrations import Integration
from sentry_sdk.integrations.fastapi import FastApiIntegration
from sentry_sdk.integrations.logging import LoggingIntegration

from src.infrastructure.config import Settings


def init_sentry(settings: Settings, *, fastapi: bool = False) -> None:
    if not settings.sentry_dsn:
        return
    integrations: list[Integration] = [
        LoggingIntegration(
            level=logging.INFO,
            event_level=logging.WARNING,
        ),
    ]
    if fastapi:
        integrations.append(FastApiIntegration())
    sentry_sdk.init(dsn=settings.sentry_dsn, integrations=integrations)
