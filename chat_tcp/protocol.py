"""Mensajes JSON UTF-8, uno por línea del flujo TCP."""

import asyncio
import json

MAX_FRAME_BYTES = 4096
MAX_NAME_CHARS = 24
MAX_ROOM_CHARS = 24
MAX_TEXT_CHARS = 480


class InvalidMessage(ValueError):
    """El marco termina correctamente, pero su contenido no es válido."""


async def read_message(reader: asyncio.StreamReader) -> dict:
    frame = await reader.readuntil(b"\n")
    if len(frame) > MAX_FRAME_BYTES:
        raise asyncio.LimitOverrunError("Mensaje demasiado grande", len(frame))
    return decode_message(frame)


def decode_message(frame: bytes) -> dict:
    try:
        message = json.loads(frame.decode("utf-8"))
    except (UnicodeError, ValueError, RecursionError) as error:
        raise InvalidMessage("Se esperaba un objeto JSON en UTF-8.") from error
    if not isinstance(message, dict):
        raise InvalidMessage("El mensaje debe ser un objeto JSON.")
    return message


def encode_message(message: dict) -> bytes:
    frame = json.dumps(message, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    if len(frame) >= MAX_FRAME_BYTES:
        raise ValueError(f"El mensaje supera los {MAX_FRAME_BYTES} bytes.")
    return frame + b"\n"
