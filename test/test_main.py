import logging

from src.__main__ import _log_system_message


def test_system_message_logged_as_info(caplog):
    with caplog.at_level(logging.INFO):
        _log_system_message(
            "[twitch] connection closed by server, reconnecting in 16.0s"
        )

    assert caplog.records[-1].levelno == logging.INFO
