import json
import logging
import os
import socket
import sys
from datetime import datetime, timezone
from typing import Any


class StructuredJsonFormatter(logging.Formatter):
    """Formats log records as single-line JSON with Kafka and Kubernetes context."""

    STANDARD_FIELDS = {
        "name",
        "msg",
        "args",
        "levelname",
        "levelno",
        "pathname",
        "filename",
        "module",
        "exc_info",
        "exc_text",
        "stack_info",
        "lineno",
        "funcName",
        "created",
        "msecs",
        "relativeCreated",
        "thread",
        "threadName",
        "processName",
        "process",
        "message",
        "asctime",
    }

    def __init__(self, service_name: str, consumer_group: str | None = None) -> None:
        super().__init__()
        self.service_name = service_name
        self.consumer_group = consumer_group
        self.pod_name = os.getenv("POD_NAME", socket.gethostname())

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "level": record.levelname,
            "service": self.service_name,
            "pod_name": self.pod_name,
            "message": record.getMessage(),
        }
        if self.consumer_group:
            payload["consumer_group"] = self.consumer_group

        for key, value in record.__dict__.items():
            if key not in self.STANDARD_FIELDS and not key.startswith("_"):
                payload[key] = value

        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)

        return json.dumps(payload, default=str)


def get_logger(service_name: str, consumer_group: str | None = None) -> logging.Logger:
    """Create or retrieve a configured structured JSON logger."""
    logger = logging.getLogger(service_name)
    if logger.handlers:
        return logger

    level_name = os.getenv("LOG_LEVEL", "INFO").upper()
    logger.setLevel(getattr(logging, level_name, logging.INFO))
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(StructuredJsonFormatter(service_name, consumer_group))
    logger.addHandler(handler)
    logger.propagate = False
    return logger
