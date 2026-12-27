"""Coordinate core state and optional model-specific features."""

import asyncio
import logging
from contextlib import aclosing
from datetime import timedelta
from typing import Any

from homeassistant.config_entries import ConfigEntry
from homeassistant.const import CONF_HOST, CONF_PORT, CONF_SCAN_INTERVAL
from homeassistant.core import HomeAssistant
from homeassistant.helpers.aiohttp_client import async_get_clientsession
from homeassistant.helpers.device_registry import CONNECTION_NETWORK_MAC, DeviceInfo
from homeassistant.helpers.update_coordinator import DataUpdateCoordinator, UpdateFailed

from .api import SoundbarAPI, SoundbarAPIError, SoundbarUnsupportedError
from .const import CONF_EQ_PRESETS, DEFAULT_PORT, DEFAULT_SCAN_INTERVAL, DOMAIN
from .events import async_events

_LOGGER = logging.getLogger(__name__)
RECONNECT_DELAY = 30
type SoundbarConfigEntry = ConfigEntry[SoundbarCoordinator]


class SoundbarCoordinator(DataUpdateCoordinator[dict[str, Any]]):
    """Maintain state without making optional commands a setup dependency."""

    def __init__(self, hass: HomeAssistant, entry: SoundbarConfigEntry) -> None:
        settings = {**entry.data, **entry.options}
        self.api = SoundbarAPI(
            settings[CONF_HOST],
            async_get_clientsession(hass),
            settings.get(CONF_PORT, DEFAULT_PORT),
        )
        # JSON storage needs string keys; restore the last known preset list.
        self.eq_presets: dict[int, str] = {
            int(index): name
            for index, name in entry.data.get(CONF_EQ_PRESETS, {}).items()
        }
        self._unsupported: set[str] = set()
        self._optional_retry_at: dict[str, float] = {}
        # Changes received while a poll runs, None between polls.
        self._changed: dict[str, Any] | None = None
        self.device_info = DeviceInfo(
            identifiers={(DOMAIN, entry.unique_id)},
            connections={(CONNECTION_NETWORK_MAC, entry.unique_id)},
            name=entry.title,
            manufacturer="Samsung",
            model=entry.data.get("model", entry.title),
            sw_version=entry.data.get("version"),
        )
        super().__init__(
            hass,
            _LOGGER,
            config_entry=entry,
            name="Samsung Soundbar",
            update_interval=timedelta(
                seconds=settings.get(CONF_SCAN_INTERVAL, DEFAULT_SCAN_INTERVAL)
            ),
        )

    async def _async_setup(self) -> None:
        """Read the model's equalizer presets and keep them in the entry."""
        try:
            presets = await self.api.get_eq_presets()
        except SoundbarAPIError as err:
            _LOGGER.debug("Using stored equalizer presets: %s", err)
            return
        if presets != self.eq_presets:
            self.eq_presets = presets
            self.hass.config_entries.async_update_entry(
                self.config_entry,
                data={
                    **self.config_entry.data,
                    CONF_EQ_PRESETS: {str(i): name for i, name in presets.items()},
                },
            )

    async def async_listen(self) -> None:
        """Apply live updates; polling covers the time without a connection."""
        # Every poll is echoed on this connection, so silence means it is dead.
        idle_timeout = max(60, 3 * self.update_interval.total_seconds())
        while True:
            try:
                async with aclosing(
                    async_events(self.api.ip, self.api.port, idle_timeout)
                ) as events:
                    async for key, value in events:
                        self._apply_event(key, value)
                _LOGGER.debug("Live updates: connection closed")
            except TimeoutError:
                _LOGGER.debug("Live updates: no message, connecting again")
                continue
            except OSError as err:
                _LOGGER.debug("Live updates: %r", err)
            await asyncio.sleep(RECONNECT_DELAY)

    def _apply_event(self, key: str, value: Any) -> None:
        """Take over a change without asking the soundbar again.

        Responses to our own requests arrive here as well, so a refresh for
        each of them would never end.
        """
        if key in self._unsupported:
            return
        # The value is there again, so let the next poll read it.
        self._optional_retry_at.pop(key, None)
        if self._changed is not None:
            self._changed[key] = value
        if not self.data:
            return
        if key == "power" and value and not self.data["power"]:
            # Nothing but the power state is known while the soundbar is off.
            if self._changed is None:
                self.config_entry.async_create_task(
                    self.hass, self.async_request_refresh()
                )
            return
        if not self.data["power"] or self.data.get(key) == value:
            return
        off = key == "power"
        self.data = {"power": False} if off else {**self.data, key: value}
        self.async_update_listeners()

    async def _async_update_data(self) -> dict[str, Any]:
        self._changed = {}
        try:
            data = await self._async_poll()
            if not data["power"] and self._changed.get("power"):
                # Switched on after the poll had read the power state.
                data = await self._async_poll()
            # A change during the poll is newer than what the poll read before.
            if not data["power"] or self._changed.get("power") is False:
                return {"power": False}
            return {**data, **self._changed}
        finally:
            self._changed = None

    async def _async_poll(self) -> dict[str, Any]:
        try:
            power = await self.api.get_power() == "1"
            if not power:
                return {"power": False}
            data = {
                "power": True,
                "volume": await self.api.get_volume(),
                "mute": await self.api.get_mute() == "on",
            }
        except SoundbarAPIError as err:
            raise UpdateFailed(str(err)) from err
        try:
            data["source"] = await self.api.get_input()
        except SoundbarAPIError as err:
            _LOGGER.debug("Keeping last known input: %s", err)
            data["source"] = (self.data or {}).get("source")
        for key, getter in (
            ("sound_mode", self.api.get_sound_mode),
            ("woofer_level", self.api.get_woofer_level),
            ("eq_mode", self.api.get_eq_mode),
            ("bass", self.api.get_bass),
            ("treble", self.api.get_treble),
            ("rear_level", self.api.get_rear_level),
        ):
            data[key] = None
            if (
                key in self._unsupported
                or self.hass.loop.time() < self._optional_retry_at.get(key, 0)
            ):
                continue
            try:
                data[key] = await getter()
            except SoundbarUnsupportedError:
                self._unsupported.add(key)
            except SoundbarAPIError:
                self._optional_retry_at[key] = self.hass.loop.time() + 300
        return data
