"""Logging configuration when the notebook runtime already owns the handlers."""

import io
import logging

from pyfabric_dev.functions import cf_create_logger


def test_create_logger_enables_info_with_existing_handler(monkeypatch):
    stream = io.StringIO()
    handler = logging.StreamHandler(stream)
    formatter = logging.Formatter("runtime: %(message)s")
    handler.setFormatter(formatter)
    root = logging.getLogger()
    monkeypatch.setattr(root, "handlers", [handler])
    monkeypatch.setattr(root, "level", logging.WARNING)

    logger = cf_create_logger("pyfabric-logging-test")
    logger.info("Notebook progress")

    assert stream.getvalue() == "runtime: Notebook progress\n"
    assert root.handlers == [handler]
    assert handler.formatter is formatter
