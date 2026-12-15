"""Optional Sentry error reporting, enabled when sentry_dsn is configured."""

import sentry_sdk
from sentry_sdk.integrations.fastapi import FastApiIntegration

from src.infrastructure.config import Settings


def init_sentry(settings: Settings, *, fastapi: bool = False) -> None:
    if not settings.sentry_dsn:
        return
    integrations = [FastApiIntegration()] if fastapi else []
    sentry_sdk.init(dsn=settings.sentry_dsn, integrations=integrations)
