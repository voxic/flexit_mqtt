"""Standalone MQTT bridge for Flexit Nordic (BACnet) devices.

This daemon polls a Flexit Nordic (BACnet) ventilation unit using the
`flexit_bacnet` library and exposes all data and controls over MQTT.

It has no runtime dependency on Home Assistant; it can be used with any
MQTT-capable system.

Configuration is provided via environment variables (and optionally from a
`.env` file in the current directory, loaded automatically):

- FLEXIT_IP (required): IP address of the Flexit device
- FLEXIT_DEVICE_ID (required): BACnet device id (integer)
- FLEXIT_POLL_INTERVAL: Poll interval in seconds (default: 60)

- MQTT_HOST: MQTT broker hostname (default: localhost)
- MQTT_PORT: MQTT broker port (default: 1883)
- MQTT_USERNAME: MQTT username (optional)
- MQTT_PASSWORD: MQTT password (optional)
- MQTT_BASE_TOPIC: Base topic for all messages (default: flexit)
- MQTT_CLIENT_ID: Explicit MQTT client id (optional)

MQTT topics
-----------

Assuming base topic "flexit" and device serial number "123456":

- State (JSON snapshot of all known values):
  - flexit/123456/state

- Single-value sub-topics (for home automation; payload is the value only):
  - flexit/123456/temperature/room       — current room temperature (°C)
  - flexit/123456/temperature/target    — target/setpoint temperature (°C)
  - flexit/123456/temperature/supply     — supply air temperature (°C)
  - flexit/123456/temperature/outside    — outside air temperature (°C)
  - flexit/123456/climate/preset_mode    — "off" | "away" | "home" | "high" | "fireplace"
  - flexit/123456/climate/hvac_mode     — "off" | "fan_only"
  - flexit/123456/fan/supply_rpm         — supply fan speed (RPM)
  - flexit/123456/fan/exhaust_rpm        — exhaust fan speed (RPM)
  - flexit/123456/fan/supply_percent     — supply fan control signal (0–100)
  - flexit/123456/fan/exhaust_percent    — exhaust fan control signal (0–100)
  - flexit/123456/filter/operating_hours — air filter operating time (hours)
  - flexit/123456/filter/polluted        — "true" | "false" (filter needs replacement)
  - flexit/123456/heater/power           — electric heater power (0–1 fraction)
  - flexit/123456/heater/active          — "true" | "false"
  - flexit/123456/heat_recovery/efficiency — heat exchanger efficiency (%)
  - flexit/123456/mode/cooker_hood       — "true" | "false"
  - flexit/123456/mode/fireplace         — "true" | "false"
  - flexit/123456/mode/fireplace_remaining_min — fireplace mode remaining (minutes)
  - flexit/123456/mode/rapid_remaining_min     — rapid ventilation remaining (minutes)

- Availability:
  - flexit/123456/availability  ("online" / "offline", retained)

- Commands (JSON):
  - flexit/123456/command

Command payloads
----------------

- Set target temperature:
  {"type": "set_target_temperature", "temperature": 21.5}

- Set preset mode (one of: "off", "away", "home", "high", "fireplace"):
  {"type": "set_preset_mode", "preset_mode": "home"}

- Set HVAC mode ("off" or "fan_only"):
  {"type": "set_hvac_mode", "hvac_mode": "off"}

- Set a numeric value (fan setpoints, runtime):
  {"type": "set_number", "key": "<number_key>", "value": 80}

  Supported number keys:
    - away_extract_fan_setpoint
    - away_supply_fan_setpoint
    - cooker_hood_extract_fan_setpoint
    - cooker_hood_supply_fan_setpoint
    - fireplace_extract_fan_setpoint
    - fireplace_supply_fan_setpoint
    - high_extract_fan_setpoint
    - high_supply_fan_setpoint
    - home_extract_fan_setpoint
    - home_supply_fan_setpoint
    - fireplace_mode_runtime

- Control a switch:
  {"type": "set_switch", "key": "<switch_key>", "state": "on" | "off"}

  Supported switch keys:
    - electric_heater
    - cooker_hood_mode
    - fireplace_mode
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
from dataclasses import dataclass

from dotenv import load_dotenv

load_dotenv()
from typing import Any, Callable, Awaitable

from flexit_bacnet import (
    FlexitBACnet,
    OPERATION_MODE_AWAY,
    OPERATION_MODE_FIREPLACE,
    OPERATION_MODE_HIGH,
    OPERATION_MODE_HOME,
    OPERATION_MODE_OFF,
    VENTILATION_MODE_AWAY,
    VENTILATION_MODE_HIGH,
    VENTILATION_MODE_HOME,
    VENTILATION_MODE_STOP,
)
from flexit_bacnet.bacnet import DecodingError
import asyncio_mqtt as aiomqtt


LOGGER = logging.getLogger("flexit_bacnet.mqtt_bridge")


@dataclass(slots=True)
class BridgeConfig:
    """Configuration for the Flexit MQTT bridge."""

    flexit_ip: str
    flexit_device_id: int
    mqtt_host: str = "localhost"
    mqtt_port: int = 1883
    mqtt_username: str | None = None
    mqtt_password: str | None = None
    mqtt_base_topic: str = "flexit"
    mqtt_client_id: str | None = None
    poll_interval: int = 60

    @classmethod
    def from_env(cls) -> "BridgeConfig":
        """Create configuration from environment variables."""

        try:
            flexit_ip = os.environ["FLEXIT_IP"]
        except KeyError as exc:  # pragma: no cover - defensive
            raise RuntimeError("FLEXIT_IP environment variable is required") from exc

        try:
            flexit_device_id = int(os.environ["FLEXIT_DEVICE_ID"])
        except KeyError as exc:  # pragma: no cover - defensive
            raise RuntimeError(
                "FLEXIT_DEVICE_ID environment variable is required"
            ) from exc
        except ValueError as exc:
            raise RuntimeError("FLEXIT_DEVICE_ID must be an integer") from exc

        mqtt_host = os.environ.get("MQTT_HOST", "localhost")
        mqtt_port_raw = os.environ.get("MQTT_PORT", "1883")
        try:
            mqtt_port = int(mqtt_port_raw)
        except ValueError as exc:
            raise RuntimeError("MQTT_PORT must be an integer") from exc

        mqtt_username = os.environ.get("MQTT_USERNAME")
        mqtt_password = os.environ.get("MQTT_PASSWORD")
        mqtt_base_topic = os.environ.get("MQTT_BASE_TOPIC", "flexit").strip("/")
        mqtt_client_id = os.environ.get("MQTT_CLIENT_ID") or None

        poll_interval_raw = os.environ.get("FLEXIT_POLL_INTERVAL", "60")
        try:
            poll_interval = int(poll_interval_raw)
        except ValueError as exc:
            raise RuntimeError("FLEXIT_POLL_INTERVAL must be an integer") from exc

        return cls(
            flexit_ip=flexit_ip,
            flexit_device_id=flexit_device_id,
            mqtt_host=mqtt_host,
            mqtt_port=mqtt_port,
            mqtt_username=mqtt_username,
            mqtt_password=mqtt_password,
            mqtt_base_topic=mqtt_base_topic,
            mqtt_client_id=mqtt_client_id,
            poll_interval=poll_interval,
        )


@dataclass(slots=True, frozen=True)
class SensorDescription:
    """Description for a read-only sensor attribute."""

    key: str
    value_fn: Callable[[FlexitBACnet], float | int | bool]


@dataclass(slots=True, frozen=True)
class NumberDescription:
    """Description for a writable numeric attribute."""

    key: str
    native_value_fn: Callable[[FlexitBACnet], float | int]
    set_native_value_fn: Callable[[FlexitBACnet, int], Awaitable[None]]


@dataclass(slots=True, frozen=True)
class SwitchDescription:
    """Description for a writable boolean attribute."""

    key: str
    is_on_fn: Callable[[FlexitBACnet], bool]
    turn_on_fn: Callable[[FlexitBACnet], Awaitable[None]]
    turn_off_fn: Callable[[FlexitBACnet], Awaitable[None]]


SENSOR_DESCRIPTIONS: tuple[SensorDescription, ...] = (
    SensorDescription(
        key="outside_air_temperature",
        value_fn=lambda device: device.outside_air_temperature,
    ),
    SensorDescription(
        key="supply_air_temperature",
        value_fn=lambda device: device.supply_air_temperature,
    ),
    SensorDescription(
        key="exhaust_air_temperature",
        value_fn=lambda device: device.exhaust_air_temperature,
    ),
    SensorDescription(
        key="extract_air_temperature",
        value_fn=lambda device: device.extract_air_temperature,
    ),
    SensorDescription(
        key="room_temperature",
        value_fn=lambda device: device.room_temperature,
    ),
    SensorDescription(
        key="fireplace_ventilation_remaining_duration",
        value_fn=lambda device: device.fireplace_ventilation_remaining_duration,
    ),
    SensorDescription(
        key="rapid_ventilation_remaining_duration",
        value_fn=lambda device: device.rapid_ventilation_remaining_duration,
    ),
    SensorDescription(
        key="supply_air_fan_control_signal",
        value_fn=lambda device: device.supply_air_fan_control_signal,
    ),
    SensorDescription(
        key="supply_air_fan_rpm",
        value_fn=lambda device: device.supply_air_fan_rpm,
    ),
    SensorDescription(
        key="exhaust_air_fan_control_signal",
        value_fn=lambda device: device.exhaust_air_fan_control_signal,
    ),
    SensorDescription(
        key="exhaust_air_fan_rpm",
        value_fn=lambda device: device.exhaust_air_fan_rpm,
    ),
    SensorDescription(
        key="electric_heater_power",
        value_fn=lambda device: device.electric_heater_power,
    ),
    SensorDescription(
        key="air_filter_operating_time",
        value_fn=lambda device: device.air_filter_operating_time,
    ),
    SensorDescription(
        key="heat_exchanger_efficiency",
        value_fn=lambda device: device.heat_exchanger_efficiency,
    ),
    SensorDescription(
        key="heat_exchanger_speed",
        value_fn=lambda device: device.heat_exchanger_speed,
    ),
    SensorDescription(
        key="air_filter_polluted",
        value_fn=lambda device: device.air_filter_polluted,
    ),
)


NUMBER_DESCRIPTIONS: dict[str, NumberDescription] = {
    desc.key: desc
    for desc in (
        NumberDescription(
            key="away_extract_fan_setpoint",
            native_value_fn=lambda device: device.fan_setpoint_extract_air_away,
            set_native_value_fn=lambda device, value: device.set_fan_setpoint_extract_air_away(
                value
            ),
        ),
        NumberDescription(
            key="away_supply_fan_setpoint",
            native_value_fn=lambda device: device.fan_setpoint_supply_air_away,
            set_native_value_fn=lambda device, value: device.set_fan_setpoint_supply_air_away(
                value
            ),
        ),
        NumberDescription(
            key="cooker_hood_extract_fan_setpoint",
            native_value_fn=lambda device: device.fan_setpoint_extract_air_cooker,
            set_native_value_fn=lambda device, value: device.set_fan_setpoint_extract_air_cooker(
                value
            ),
        ),
        NumberDescription(
            key="cooker_hood_supply_fan_setpoint",
            native_value_fn=lambda device: device.fan_setpoint_supply_air_cooker,
            set_native_value_fn=lambda device, value: device.set_fan_setpoint_supply_air_cooker(
                value
            ),
        ),
        NumberDescription(
            key="fireplace_extract_fan_setpoint",
            native_value_fn=lambda device: device.fan_setpoint_extract_air_fire,
            set_native_value_fn=lambda device, value: device.set_fan_setpoint_extract_air_fire(
                value
            ),
        ),
        NumberDescription(
            key="fireplace_supply_fan_setpoint",
            native_value_fn=lambda device: device.fan_setpoint_supply_air_fire,
            set_native_value_fn=lambda device, value: device.set_fan_setpoint_supply_air_fire(
                value
            ),
        ),
        NumberDescription(
            key="high_extract_fan_setpoint",
            native_value_fn=lambda device: device.fan_setpoint_extract_air_high,
            set_native_value_fn=lambda device, value: device.set_fan_setpoint_extract_air_high(
                value
            ),
        ),
        NumberDescription(
            key="high_supply_fan_setpoint",
            native_value_fn=lambda device: device.fan_setpoint_supply_air_high,
            set_native_value_fn=lambda device, value: device.set_fan_setpoint_supply_air_high(
                value
            ),
        ),
        NumberDescription(
            key="home_extract_fan_setpoint",
            native_value_fn=lambda device: device.fan_setpoint_extract_air_home,
            set_native_value_fn=lambda device, value: device.set_fan_setpoint_extract_air_home(
                value
            ),
        ),
        NumberDescription(
            key="home_supply_fan_setpoint",
            native_value_fn=lambda device: device.fan_setpoint_supply_air_home,
            set_native_value_fn=lambda device, value: device.set_fan_setpoint_supply_air_home(
                value
            ),
        ),
        NumberDescription(
            key="fireplace_mode_runtime",
            native_value_fn=lambda device: device.fireplace_mode_runtime,
            set_native_value_fn=lambda device, value: device.set_fireplace_mode_runtime(
                value
            ),
        ),
    )
}


SWITCH_DESCRIPTIONS: dict[str, SwitchDescription] = {
    desc.key: desc
    for desc in (
        SwitchDescription(
            key="electric_heater",
            is_on_fn=lambda device: device.electric_heater,
            turn_on_fn=lambda device: device.enable_electric_heater(),
            turn_off_fn=lambda device: device.disable_electric_heater(),
        ),
        SwitchDescription(
            key="cooker_hood_mode",
            is_on_fn=lambda device: device.cooker_hood_status,
            turn_on_fn=lambda device: device.activate_cooker_hood(),
            turn_off_fn=lambda device: device.deactivate_cooker_hood(),
        ),
        SwitchDescription(
            key="fireplace_mode",
            is_on_fn=lambda device: device.fireplace_ventilation_status,
            turn_on_fn=lambda device: device.trigger_fireplace_mode(),
            turn_off_fn=lambda device: device.trigger_fireplace_mode(),
        ),
    )
}


OPERATION_TO_PRESET_MODE_MAP: dict[int, str] = {
    OPERATION_MODE_OFF: "off",
    OPERATION_MODE_AWAY: "away",
    OPERATION_MODE_HOME: "home",
    OPERATION_MODE_HIGH: "high",
    OPERATION_MODE_FIREPLACE: "fireplace",
}

PRESET_TO_VENTILATION_MODE_MAP: dict[str, int] = {
    "off": VENTILATION_MODE_STOP,
    "away": VENTILATION_MODE_AWAY,
    "home": VENTILATION_MODE_HOME,
    "high": VENTILATION_MODE_HIGH,
    # Fireplace preset is handled as a special trigger, not a static ventilation value.
}


# Sub-topics for home automation: (topic_suffix, path into state payload as tuple of keys)
# Payload is published as a single value (number, or "true"/"false" for booleans).
HOME_AUTOMATION_SUBTOPICS: list[tuple[str, tuple[str, ...]]] = [
    ("temperature/room", ("sensors", "room_temperature")),
    ("temperature/target", ("climate", "target_temperature")),
    ("temperature/supply", ("sensors", "supply_air_temperature")),
    ("temperature/outside", ("sensors", "outside_air_temperature")),
    ("climate/preset_mode", ("climate", "preset_mode")),
    ("climate/hvac_mode", ("climate", "hvac_mode")),
    ("fan/supply_rpm", ("sensors", "supply_air_fan_rpm")),
    ("fan/exhaust_rpm", ("sensors", "exhaust_air_fan_rpm")),
    ("fan/supply_percent", ("sensors", "supply_air_fan_control_signal")),
    ("fan/exhaust_percent", ("sensors", "exhaust_air_fan_control_signal")),
    ("filter/operating_hours", ("sensors", "air_filter_operating_time")),
    ("filter/polluted", ("sensors", "air_filter_polluted")),
    ("heater/power", ("sensors", "electric_heater_power")),
    ("heater/active", ("switches", "electric_heater")),
    ("heat_recovery/efficiency", ("sensors", "heat_exchanger_efficiency")),
    ("mode/cooker_hood", ("switches", "cooker_hood_mode")),
    ("mode/fireplace", ("switches", "fireplace_mode")),
    ("mode/fireplace_remaining_min", ("sensors", "fireplace_ventilation_remaining_duration")),
    ("mode/rapid_remaining_min", ("sensors", "rapid_ventilation_remaining_duration")),
]


def _get_nested(payload: dict[str, Any], path: tuple[str, ...]) -> Any:
    """Get a value from payload by path, e.g. ('sensors', 'room_temperature')."""
    obj: Any = payload
    for key in path:
        obj = obj[key]
    return obj


def build_topics(base_topic: str, serial_number: str) -> dict[str, str]:
    """Return MQTT topics for the given device."""
    prefix = f"{base_topic}/{serial_number}"
    return {
        "state": f"{prefix}/state",
        "command": f"{prefix}/command",
        "availability": f"{prefix}/availability",
        "prefix": prefix,
    }


def hvac_mode_from_device(device: FlexitBACnet) -> str:
    """Return a simple hvac_mode string based on operation mode."""
    if device.operation_mode == OPERATION_MODE_OFF:
        return "off"
    return "fan_only"


def target_temperature_from_device(device: FlexitBACnet) -> float:
    """Return the current target temperature."""
    if device.ventilation_mode == VENTILATION_MODE_AWAY:
        return float(device.air_temp_setpoint_away)
    return float(device.air_temp_setpoint_home)


def build_state_payload(device: FlexitBACnet) -> dict[str, Any]:
    """Build a JSON-serializable snapshot of device state."""
    sensors: dict[str, Any] = {}
    for description in SENSOR_DESCRIPTIONS:
        try:
            sensors[description.key] = description.value_fn(device)
        except Exception:  # pragma: no cover - defensive
            LOGGER.exception("Error reading sensor %s", description.key)

    numbers: dict[str, Any] = {}
    for key, description in NUMBER_DESCRIPTIONS.items():
        try:
            numbers[key] = description.native_value_fn(device)
        except Exception:  # pragma: no cover - defensive
            LOGGER.exception("Error reading number %s", key)

    switches: dict[str, Any] = {}
    for key, description in SWITCH_DESCRIPTIONS.items():
        try:
            switches[key] = description.is_on_fn(device)
        except Exception:  # pragma: no cover - defensive
            LOGGER.exception("Error reading switch %s", key)

    operation_mode = device.operation_mode
    ventilation_mode = device.ventilation_mode

    preset_mode = OPERATION_TO_PRESET_MODE_MAP.get(operation_mode, "unknown")

    climate = {
        "hvac_mode": hvac_mode_from_device(device),
        "preset_mode": preset_mode,
        "current_temperature": float(device.room_temperature),
        "target_temperature": target_temperature_from_device(device),
        "operation_mode": operation_mode,
        "ventilation_mode": ventilation_mode,
    }

    payload: dict[str, Any] = {
        "device": {
            "serial_number": device.serial_number,
            "name": device.device_name,
            "model": device.model,
        },
        "climate": climate,
        "sensors": sensors,
        "numbers": numbers,
        "switches": switches,
    }
    return payload


class FlexitMqttBridge:
    """Bridge between a Flexit BACnet device and MQTT."""

    def __init__(self, config: BridgeConfig) -> None:
        """Initialize the bridge."""
        self._config = config
        self._device = FlexitBACnet(config.flexit_ip, config.flexit_device_id)
        self._mqtt_client: aiomqtt.Client | None = None
        self._topics: dict[str, str] | None = None

    @property
    def device(self) -> FlexitBACnet:
        """Return the underlying device."""
        return self._device

    async def run(self) -> None:
        """Run the bridge until cancelled."""
        LOGGER.info(
            "Starting Flexit MQTT bridge for %s (device id %s)",
            self._config.flexit_ip,
            self._config.flexit_device_id,
        )

        # Initial device update to discover identity information.
        await self._initial_device_update()

        assert self._device.serial_number  # for type checkers
        self._topics = build_topics(
            self._config.mqtt_base_topic, str(self._device.serial_number)
        )

        while True:
            try:
                await self._mqtt_main_loop()
            except asyncio.CancelledError:  # pragma: no cover - shutdown path
                raise
            except Exception as exc:  # pragma: no cover - reconnection loop
                LOGGER.error("MQTT connection error: %s", exc)
                await asyncio.sleep(5)

    async def _initial_device_update(self) -> None:
        """Perform an initial device update with retry on failure."""
        while True:
            try:
                LOGGER.info("Fetching initial data from Flexit device")
                await self._device.update()
            except (asyncio.TimeoutError, ConnectionError, DecodingError) as exc:
                LOGGER.warning("Failed to connect to Flexit device: %s", exc)
                await asyncio.sleep(5)
                continue
            else:
                LOGGER.info(
                    "Connected to Flexit device %s (%s, serial %s)",
                    self._device.device_name,
                    self._device.model,
                    self._device.serial_number,
                )
                break

    async def _mqtt_main_loop(self) -> None:
        """Connect to MQTT and run polling and command handling tasks."""
        assert self._topics is not None

        async with aiomqtt.Client(
            hostname=self._config.mqtt_host,
            port=self._config.mqtt_port,
            username=self._config.mqtt_username,
            password=self._config.mqtt_password,
            client_id=self._config.mqtt_client_id,
        ) as client:
            self._mqtt_client = client
            await client.publish(
                self._topics["availability"],
                payload="online",
                qos=1,
                retain=True,
            )

            async with client.unfiltered_messages() as messages:
                await client.subscribe(self._topics["command"])

                poll_task = asyncio.create_task(self._poll_loop(), name="poll_loop")
                command_task = asyncio.create_task(
                    self._command_loop(messages), name="command_loop"
                )

                try:
                    await asyncio.gather(poll_task, command_task)
                finally:
                    poll_task.cancel()
                    command_task.cancel()
                    await client.publish(
                        self._topics["availability"],
                        payload="offline",
                        qos=1,
                        retain=True,
                    )

    async def _poll_loop(self) -> None:
        """Regularly poll the device and publish state to MQTT."""
        assert self._topics is not None
        assert self._mqtt_client is not None

        while True:
            try:
                await self._device.update()
                payload = build_state_payload(self._device)
                await self._mqtt_client.publish(
                    self._topics["state"],
                    payload=json.dumps(payload),
                    qos=1,
                    retain=True,
                )
                # Publish single-value sub-topics for home automation
                prefix = self._topics["prefix"]
                for suffix, path in HOME_AUTOMATION_SUBTOPICS:
                    try:
                        value = _get_nested(payload, path)
                        if isinstance(value, bool):
                            sub_payload = "true" if value else "false"
                        else:
                            sub_payload = str(value)
                        await self._mqtt_client.publish(
                            f"{prefix}/{suffix}",
                            payload=sub_payload,
                            qos=1,
                            retain=True,
                        )
                    except (KeyError, TypeError):  # pragma: no cover - defensive
                        pass
            except (asyncio.TimeoutError, ConnectionError, DecodingError) as exc:
                LOGGER.warning("Error updating device: %s", exc)
            except Exception as exc:  # pragma: no cover - defensive
                LOGGER.exception("Unexpected error in poll loop: %s", exc)

            await asyncio.sleep(self._config.poll_interval)

    async def _command_loop(self, messages: aiomqtt.MessageStream) -> None:
        """Handle incoming MQTT commands."""
        async for message in messages:
            try:
                payload = message.payload.decode("utf-8")
                data = json.loads(payload)
            except Exception as exc:  # pragma: no cover - defensive
                LOGGER.warning("Invalid command payload: %s (%s)", message.payload, exc)
                continue

            await self._handle_command(data)

    async def _handle_command(self, data: dict[str, Any]) -> None:
        """Dispatch a single command."""
        command_type = data.get("type")
        if not command_type:
            LOGGER.warning("Received command without type: %s", data)
            return

        LOGGER.info("Handling command: %s", data)

        try:
            if command_type == "set_target_temperature":
                await self._handle_set_target_temperature(data)
            elif command_type == "set_preset_mode":
                await self._handle_set_preset_mode(data)
            elif command_type == "set_hvac_mode":
                await self._handle_set_hvac_mode(data)
            elif command_type == "set_number":
                await self._handle_set_number(data)
            elif command_type == "set_switch":
                await self._handle_set_switch(data)
            else:
                LOGGER.warning("Unknown command type: %s", command_type)
                return
        except (asyncio.TimeoutError, ConnectionError, DecodingError) as exc:
            LOGGER.warning("Error handling command %s: %s", command_type, exc)
        except Exception as exc:  # pragma: no cover - defensive
            LOGGER.exception("Unexpected error handling command %s: %s", command_type, exc)
        else:
            # Refresh state after any successful command
            await self._device.update()
            if self._mqtt_client and self._topics:
                payload = build_state_payload(self._device)
                await self._mqtt_client.publish(
                    self._topics["state"],
                    payload=json.dumps(payload),
                    qos=1,
                    retain=True,
                )

    async def _handle_set_target_temperature(self, data: dict[str, Any]) -> None:
        """Handle set_target_temperature command."""
        temperature_raw = data.get("temperature")
        if temperature_raw is None:
            LOGGER.warning("set_target_temperature missing 'temperature' field")
            return

        try:
            temperature = float(temperature_raw)
        except (TypeError, ValueError):
            LOGGER.warning("Invalid temperature value: %s", temperature_raw)
            return

        if self._device.ventilation_mode == VENTILATION_MODE_AWAY:
            await self._device.set_air_temp_setpoint_away(temperature)
        else:
            await self._device.set_air_temp_setpoint_home(temperature)

    async def _handle_set_preset_mode(self, data: dict[str, Any]) -> None:
        """Handle set_preset_mode command."""
        preset_mode = data.get("preset_mode")
        if preset_mode is None:
            LOGGER.warning("set_preset_mode missing 'preset_mode' field")
            return

        if preset_mode == "fireplace":
            # Use trigger method for fireplace mode (toggle)
            await self._device.trigger_fireplace_mode()
            return

        # If currently in fireplace mode, toggle it off first
        if self._device.operation_mode == OPERATION_MODE_FIREPLACE:
            await self._device.trigger_fireplace_mode()

        ventilation_mode = PRESET_TO_VENTILATION_MODE_MAP.get(preset_mode)
        if ventilation_mode is None:
            LOGGER.warning("Unknown preset_mode: %s", preset_mode)
            return

        await self._device.set_ventilation_mode(ventilation_mode)

    async def _handle_set_hvac_mode(self, data: dict[str, Any]) -> None:
        """Handle set_hvac_mode command."""
        hvac_mode = data.get("hvac_mode")
        if hvac_mode is None:
            LOGGER.warning("set_hvac_mode missing 'hvac_mode' field")
            return

        if hvac_mode == "off":
            await self._device.set_ventilation_mode(VENTILATION_MODE_STOP)
        elif hvac_mode == "fan_only":
            await self._device.set_ventilation_mode(VENTILATION_MODE_HOME)
        else:
            LOGGER.warning("Unknown hvac_mode: %s", hvac_mode)

    async def _handle_set_number(self, data: dict[str, Any]) -> None:
        """Handle set_number command."""
        key = data.get("key")
        if key is None:
            LOGGER.warning("set_number missing 'key' field")
            return

        description = NUMBER_DESCRIPTIONS.get(key)
        if description is None:
            LOGGER.warning("Unknown number key: %s", key)
            return

        value_raw = data.get("value")
        if value_raw is None:
            LOGGER.warning("set_number missing 'value' field for key %s", key)
            return

        try:
            value = int(value_raw)
        except (TypeError, ValueError):
            LOGGER.warning("Invalid numeric value for key %s: %s", key, value_raw)
            return

        await description.set_native_value_fn(self._device, value)

    async def _handle_set_switch(self, data: dict[str, Any]) -> None:
        """Handle set_switch command."""
        key = data.get("key")
        if key is None:
            LOGGER.warning("set_switch missing 'key' field")
            return

        description = SWITCH_DESCRIPTIONS.get(key)
        if description is None:
            LOGGER.warning("Unknown switch key: %s", key)
            return

        state = data.get("state")
        if state not in ("on", "off"):
            LOGGER.warning("set_switch invalid 'state' for key %s: %s", key, state)
            return

        if state == "on":
            await description.turn_on_fn(self._device)
        else:
            await description.turn_off_fn(self._device)


async def _async_main() -> None:
    """Entrypoint for asyncio.run."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )

    config = BridgeConfig.from_env()
    bridge = FlexitMqttBridge(config)
    await bridge.run()


def main() -> None:
    """Synchronous entrypoint."""
    try:
        asyncio.run(_async_main())
    except KeyboardInterrupt:  # pragma: no cover - manual interrupt
        LOGGER.info("Interrupted by user, shutting down")


if __name__ == "__main__":
    main()

