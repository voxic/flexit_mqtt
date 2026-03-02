# Flexit BACnet MQTT bridge

Standalone MQTT bridge for Flexit Nordic (BACnet) ventilation units using the
`flexit_bacnet` Python library. This bridge has **no runtime dependency on
Home Assistant** – it only talks to the device and to an MQTT broker.

It is designed so that *all* data and interactions go through MQTT, and any
MQTT-capable system (including, but not limited to, Home Assistant via its
generic MQTT integration) can consume the data or send commands.

## Installation

Create a virtual environment and install the requirements for the bridge:

```bash
cd homeassistant/components/flexit_bacnet/mqtt_bridge
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

## Configuration

The bridge is configured via environment variables. You can set them in your
shell or use a `.env` file in the project directory (see `.env.example`):

- `FLEXIT_IP` (required): IP address of the Flexit device
- `FLEXIT_DEVICE_ID` (required): BACnet device id (integer)
- `FLEXIT_POLL_INTERVAL`: Poll interval in seconds (default: `60`)

MQTT connection:

- `MQTT_HOST`: MQTT broker hostname (default: `localhost`)
- `MQTT_PORT`: MQTT broker port (default: `1883`)
- `MQTT_USERNAME`: MQTT username (optional)
- `MQTT_PASSWORD`: MQTT password (optional)
- `MQTT_BASE_TOPIC`: Base topic for all messages (default: `flexit`)
- `MQTT_CLIENT_ID`: Explicit MQTT client id (optional)

## Running the bridge (bare metal)

Copy `.env.example` to `.env`, fill in your values, then run:

```bash
python bridge.py
```

Or set environment variables manually:

```bash
export FLEXIT_IP=192.0.2.10
export FLEXIT_DEVICE_ID=2
export MQTT_HOST=localhost
export MQTT_PORT=1883

python bridge.py
```

## Running the bridge in Docker

Build the image from the project root:

```bash
docker build -t flexit-mqtt-bridge .
```

Then run the container, passing configuration via environment variables or an `.env` file:

```bash
docker run --rm \
  --name flexit-mqtt-bridge \
  --env-file .env \
  --network host \
  flexit-mqtt-bridge
```

Notes:

- `--network host` is often the simplest way to allow the container to reach both the Flexit device on your LAN and an MQTT broker running on the same host. On non-Linux platforms, or if you prefer explicit networking, omit `--network host` and instead:
  - Point `FLEXIT_IP` at the device's LAN address (unchanged)
  - Point `MQTT_HOST` at a reachable hostname/IP for your broker (for example, a Docker network alias or the host IP)


The bridge will:

- Connect to the Flexit device using the `flexit_bacnet` library
- Connect to the MQTT broker
- Periodically poll the device and publish a JSON snapshot of its state
- Listen for JSON command messages on a command topic and apply them to the device

## MQTT topics

Assuming:

- `MQTT_BASE_TOPIC=flexit`
- Device serial number: `123456`

The bridge will use the following topics:

- **State** (JSON snapshot of all known values):
  - `flexit/123456/state`

- **Availability**:
  - `flexit/123456/availability` (`"online"` / `"offline"`, retained)

- **Commands** (JSON):
  - `flexit/123456/command`

### State payload

The state payload is a single JSON object with this shape:

```json
{
  "device": {
    "serial_number": "123456",
    "name": "Flexit Nordic",
    "model": "XYZ"
  },
  "climate": {
    "hvac_mode": "off",
    "preset_mode": "home",
    "current_temperature": 21.5,
    "target_temperature": 22.0,
    "operation_mode": 2,
    "ventilation_mode": 3
  },
  "sensors": {
    "room_temperature": 21.5,
    "outside_air_temperature": 5.0,
    "...": "..."
  },
  "numbers": {
    "home_supply_fan_setpoint": 60,
    "...": "..."
  },
  "switches": {
    "electric_heater": true,
    "cooker_hood_mode": false,
    "fireplace_mode": false
  }
}
```

The exact keys in `sensors`, `numbers`, and `switches` match the attribute
names used by the underlying `flexit_bacnet` library and are intended to be
stable.

### Command payloads

All commands are sent as JSON objects to the command topic
`flexit/<serial_number>/command`.

- **Set target temperature**:

  ```json
  { "type": "set_target_temperature", "temperature": 21.5 }
  ```

- **Set preset mode**:

  ```json
  { "type": "set_preset_mode", "preset_mode": "home" }
  ```

  Supported preset modes:

  - `off`
  - `away`
  - `home`
  - `high`
  - `fireplace`

- **Set HVAC mode**:

  ```json
  { "type": "set_hvac_mode", "hvac_mode": "off" }
  ```

  Supported HVAC modes:

  - `off`
  - `fan_only`

- **Set a numeric value** (fan setpoints, runtime):

  ```json
  { "type": "set_number", "key": "home_supply_fan_setpoint", "value": 80 }
  ```

  Supported number keys:

  - `away_extract_fan_setpoint`
  - `away_supply_fan_setpoint`
  - `cooker_hood_extract_fan_setpoint`
  - `cooker_hood_supply_fan_setpoint`
  - `fireplace_extract_fan_setpoint`
  - `fireplace_supply_fan_setpoint`
  - `high_extract_fan_setpoint`
  - `high_supply_fan_setpoint`
  - `home_extract_fan_setpoint`
  - `home_supply_fan_setpoint`
  - `fireplace_mode_runtime`

- **Control a switch**:

  ```json
  { "type": "set_switch", "key": "electric_heater", "state": "on" }
  ```

  Supported switch keys:

  - `electric_heater`
  - `cooker_hood_mode`
  - `fireplace_mode`

## Notes

- The bridge automatically republishes the full state after any successful
  command so subscribers always see a consistent, up-to-date snapshot.
- All communication with the Flexit device and the MQTT broker is asynchronous
  to avoid blocking the event loop.

