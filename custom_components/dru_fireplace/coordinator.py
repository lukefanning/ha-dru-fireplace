"""DRU Fireplace data coordinator."""

import logging
from datetime import timedelta

from homeassistant.helpers.update_coordinator import DataUpdateCoordinator, UpdateFailed

from modbus_connection.exceptions import (
    AcknowledgeError,
    GatewayTargetError,
    ModbusConnectionError,
    ModbusTimeoutError,
)

from .const import DOMAIN, SCAN_INTERVAL
from .device import DruData, DruFireplaceDevice

_LOGGER = logging.getLogger(__name__)

RECONNECT_AFTER_FAILURES = 2
MAX_RETRY_INTERVAL = timedelta(minutes=5)

RECOVERABLE_ERRORS = (
    AcknowledgeError,
    GatewayTargetError,
    ModbusConnectionError,
    ModbusTimeoutError,
)

class DruCoordinator(DataUpdateCoordinator[DruData]):
    def __init__(self, hass, device: DruFireplaceDevice) -> None:
        super().__init__(hass, _LOGGER, name=DOMAIN, update_interval=SCAN_INTERVAL)
        self.device = device
        self._transient_failures = 0

    async def _async_update_data(self) -> DruData:
        try:
            data = await self.device.async_read()

        except RECOVERABLE_ERRORS as err:
            self._transient_failures += 1

            self.update_interval = min(
                SCAN_INTERVAL
                * (2 ** min(self._transient_failures - 1, 4)),
                MAX_RETRY_INTERVAL,
            )

            _LOGGER.warning(
                "DRU communication failure #%s: %s; "
                "next poll in %s",
                self._transient_failures,
                err,
                self.update_interval,
            )

            if self._transient_failures % RECONNECT_AFTER_FAILURES == 0:
                _LOGGER.warning(
                    "Recycling DRU Modbus connection"
                )

                try:
                    await self.device.async_disconnect()
                    _LOGGER.info(
                        "DRU Modbus connection disconnected; "
                        "will reconnect on next poll"
                    )

                except Exception:
                    _LOGGER.exception(
                        "Failed to disconnect DRU Modbus connection"
                    )

            raise UpdateFailed(
                f"Unable to read DRU fireplace: {err}"
            ) from err

        except Exception as err:
            self._transient_failures = 0
            self.update_interval = SCAN_INTERVAL

            raise UpdateFailed(f"Unable to read DRU fireplace: {err}") from err

        if self._transient_failures:
            _LOGGER.info(
                "DRU communication recovered after %s failure(s)",
                self._transient_failures,
            )

        self._transient_failures = 0
        self.update_interval = SCAN_INTERVAL
        return data
