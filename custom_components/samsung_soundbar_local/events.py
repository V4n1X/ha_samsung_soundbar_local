"""Live updates from the local Samsung HTTP/XML API."""

import asyncio
import xml.etree.ElementTree as ET
from collections.abc import AsyncIterator, Callable
from typing import Any

CONNECT_TIMEOUT = 10
MAX_MESSAGE = 65536

# Method of a response -> key in the coordinator data, field and conversion.
FIELDS: dict[str, tuple[str, str, Callable[[str], Any]]] = {
    "PowerStatus": ("power", "powerStatus", {"0": False, "1": True}.__getitem__),
    "VolumeLevel": ("volume", "volume", lambda value: range(101).index(int(value))),
    "MuteStatus": ("mute", "mute", {"off": False, "on": True}.__getitem__),
    "CurrentFunc": ("source", "function", str),
    "SoundMode": ("sound_mode", "soundMode", str),
    "WooferLevel": ("woofer_level", "level", int),
    "EQBass": ("bass", "eqbass", int),
    "EQTreble": ("treble", "eqtreble", int),
    "CurrentEQMode": ("eq_mode", "presetindex", int),
}


def parse_event(document: bytes) -> tuple[str, Any] | None:
    """Return the coordinator key and value of a response, if it has one."""
    try:
        root = ET.fromstring(document)
        key, field, convert = FIELDS[(root.findtext("method") or "").strip()]
        response = root.find("response")
        if response is None or response.get("result") != "ok":
            return None
        value = (response.findtext(field) or "").strip()
        return (key, convert(value)) if value else None
    except (ET.ParseError, KeyError, ValueError):
        return None


async def async_events(
    host: str, port: int, idle_timeout: float
) -> AsyncIterator[tuple[str, Any]]:
    """Yield changes until the connection ends.

    The soundbar sends a copy of every response to all open connections, also
    for changes made from another app. No request is needed. Each
    copy is a complete HTTP response, and the connection stays open although
    its header says "close".
    """
    async with asyncio.timeout(CONNECT_TIMEOUT):
        reader, writer = await asyncio.open_connection(host, port, limit=MAX_MESSAGE)
    try:
        while True:
            async with asyncio.timeout(idle_timeout):
                data = await reader.readuntil((b"</UIC>", b"</CPM>"))
            start = max(data.rfind(b"<UIC>"), data.rfind(b"<CPM>"), 0)
            if event := parse_event(data[start:]):
                yield event
    except asyncio.IncompleteReadError:
        return
    except asyncio.LimitOverrunError as err:
        raise ConnectionError("Message too long") from err
    finally:
        writer.close()
