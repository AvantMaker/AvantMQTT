# AvantMQTT

**A real MQTT broker that runs on a tiny, low-cost ESP32.**

AvantMQTT is a lightweight, high-performance MQTT broker, client, and bridge library for the ESP32. Built upon [PicoMQTT](https://github.com/mlesniew/PicoMQTT), it retains PicoMQTT's small footprint and streaming design while adding the broker features needed for real IoT projects.

Turn a small, affordable ESP32 board into a standalone MQTT broker:
connect sensors, controllers and dashboards on your local network, keep messages
flowing even when the internet is down, and optionally bridge selected clients
to a cloud broker. No single-board computer, no server rental, no cloud bill —
just one inexpensive microcontroller hosting the broker itself.

## Features

### Core broker features

* MQTT 3.1.1 compatible broker running entirely on the ESP32
* Wildcard subscriptions (`+` / `#`), topic validation
* Multiple simultaneous TCP clients
* Streaming message forwarding with bounded buffers

### Enhanced broker features

* **Hop-by-hop QoS 1** — independent PUBLISH headers per subscriber, per-client
  message ids, PUBACK tracking, DUP retransmission detection and graceful
  downgrade to QoS 0 when the pending-ack table is full
* **Will messages** — parsed from CONNECT, published on abnormal disconnect
  (suppressed for clean DISCONNECT)
* **Retained messages** — bounded fixed-capacity store, retained delivery on
  new subscriptions, zero-length payload deletes entries
* **Persistent sessions** — `clean session = 0` clients keep their
  subscriptions and an offline message queue (QoS 1 always, QoS 0 optional),
  with TTL expiry and LRU eviction
* **Built-in username/password authentication**
* **Client-id takeover** and a hard connection limit
* **Unified bounded routing** for local publishes, wills, bridge traffic and
  client messages; oversized messages keep the legacy streaming QoS 0 path

### Client features

* External MQTT client with automatic reconnect and resubscription
* QoS 0 / QoS 1 publishing, will messages, persistent-session switch
  (`client.clean_session = false`)
* Username/password authentication and connect / disconnect / failure callbacks

> QoS 2 is not routed end-to-end: legal QoS 2 PUBLISH and Will traffic is
> accepted and its PUBREC/PUBREL/PUBCOMP handshake completed with the peer,
> then downgraded to QoS 1 per hop (the same treatment as QoS 2 SUBSCRIBE
> requests, which are granted QoS 1). QoS 3 and other malformed values remain
> protocol violations and disconnect the client.

### Bridge mode features

* One-way bridge to an external broker under a configurable topic prefix:
  publishes from selected local clients are mirrored outward and matching
  external messages are fed back into the local broker (QoS 1 by default)
* Bridged-client model: only selected local clients are mirrored
* Per-device unique external client id (`avantmqtt-bridge-<mac-suffix>`)
  generated automatically, so bridges on a shared public broker never kick
  each other off; a custom id can be provided explicitly
* Reference-counted mirror subscriptions, surviving local client disconnects
* Bounded FIFO queue with per-loop drain quota
* Fingerprint-based loop prevention (echo suppression), exclude filters
  (`$SYS/#` excluded by default) and traffic statistics; the external
  client's will is never set automatically — configure it manually via
  `bridge.ext.will`

## Installation

Arduino IDE:

1. Install the **esp32** board package (Tools → Board → Boards Manager).
2. Copy the `AvantMQTT` folder into your Arduino `libraries` directory, or use
   Sketch → Include Library → Add .ZIP Library.
3. `#include <AvantMQTT.h>` in your sketch.

## Quick start

```cpp
#include <AvantMQTT.h>

AvantMQTT::Server mqtt_server(1883);

void setup() {
    mqtt_server.subscribe("board/output", [](char * topic, char * payload) {
        Serial.printf("%s -> %s\n", topic, payload);
    });
    mqtt_server.begin();
}

void loop() {
    mqtt_server.loop();
    mqtt_server.publish("board/uptime", String(millis() / 1000), 1, false);
}
```

More examples:

| Example | Demonstrates |
| --- | --- |
| `basic_broker` | Local broker, local subscriptions, QoS 1, retained |
| `basic_client` | External client, will message, reconnect |
| `broker_auth` | Built-in username/password authentication |
| `persistent_session` | Offline queue and session restore |
| `retained_message` | Publishing a single retained message to an external broker |
| `bridge_basic` | BridgedServer with one bridged client, auto unique external id, manual will |
| `bridge_multi_client` | Multiple bridged clients, custom external client id, excludes, stats |

## API overview

### Server

```cpp
AvantMQTT::Server server(1883);

server.begin();
server.loop();                                   // call on every loop()

server.set_credentials("user", "pass");          // enable auth
server.clear_credentials();                      // disable auth

server.subscribe("filter", callback);            // broker-local subscription
server.publish("topic", "payload", 1, true);     // QoS 1, retained
server.publish_P("topic", PSTR("..."), ...);     // PROGMEM payload

server.retained_store.count();
server.sessions.count();
```

Publish payloads accept `const char *`, `String` or `(const void *, size_t)`.
Always pass the length explicitly for binary payloads.

### Client

```cpp
AvantMQTT::Client client("broker.local", 1883, "esp32-01");

client.will.topic = "esp32-01/status";
client.will.payload = "offline";
client.will.qos = 1;
client.will.retain = true;
client.clean_session = false;                    // persistent session

client.connected_callback = []() { /* ... */ };
client.subscribe("cmd", [](char * t, char * p) { /* ... */ });

void loop() { client.loop(); }
```

### Bridge

```cpp
// The external client id may be omitted (or nullptr): a per-device unique
// id ("avantmqtt-bridge-<mac-suffix>") is generated automatically so that
// bridges of different users never kick each other off the broker.  Pass a
// custom id as the 4th argument if you need a fixed one.
AvantMQTT::BridgedServer mqtt(1883,                 // local port
                              "broker.example.com", // external broker
                              1883, nullptr,        // port, external client id
                              nullptr, nullptr,     // username, password
                              "avantmqtt");         // topic prefix

mqtt.add_bridged_client("sensor-01");
mqtt.add_exclude_filter("factory/debug/#");

// Optional manual will (never set by the library).  Deriving the topic from
// the actual external client id keeps it unique for every device.
mqtt.bridge.ext.will.topic = mqtt.bridge.ext.client_id + "/status";
mqtt.bridge.ext.will.payload = "offline";
mqtt.bridge.ext.will.qos = 0;
mqtt.bridge.ext.will.retain = true;
// mqtt.bridge.ext.connected_callback = []() { /* birth message */ };

mqtt.begin();

void loop() {
    mqtt.loop();
    const AvantMQTT::BridgeStats & s = mqtt.get_bridge_stats();
}
```

## Resource limits

All limits are compile-time constants in
`src/AvantMQTT/config.h` (overridable with `-D` flags):

| Constant | Default | Meaning |
| --- | --- | --- |
| `AVANTMQTT_MAX_TOPIC_SIZE` | 256 | Maximum topic length |
| `AVANTMQTT_MAX_MESSAGE_SIZE` | 1024 | Maximum size delivered to local callbacks |
| `AVANTMQTT_MAX_CLIENT_ID_SIZE` | 64 | Maximum client id length |
| `AVANTMQTT_MAX_CLIENTS` | 8 | Simultaneous local clients |
| `AVANTMQTT_MAX_PENDING_ACKS` | 8 | Unacked QoS 1 messages per client |
| `AVANTMQTT_PUBLISHER_DEDUP_SIZE` | 8 | Inbound QoS 1 dedup window per client |
| `AVANTMQTT_MAX_ROUTED_PAYLOAD` | 512 | Enhanced-path payload limit |
| `AVANTMQTT_MAX_WILL_PAYLOAD_SIZE` | 128 | Will payload limit |
| `AVANTMQTT_MAX_RETAINED_MESSAGES` | 16 | Retained store entries |
| `AVANTMQTT_MAX_RETAINED_PAYLOAD_SIZE` | 512 | Retained payload limit |
| `AVANTMQTT_MAX_PERSISTENT_SESSIONS` | 4 | Offline sessions |
| `AVANTMQTT_MAX_SESSION_QUEUE` | 8 | Queued messages per session |
| `AVANTMQTT_MAX_QUEUED_PAYLOAD` | 256 | Payload limit for offline-queued messages |
| `AVANTMQTT_SESSION_TTL_MILLIS` | 15 min | Expiry for offline sessions |
| `AVANTMQTT_QUEUE_QOS0` | 0 | Whether QoS 0 messages are queued offline |
| `AVANTMQTT_BRIDGE_QOS` | 1 | QoS on the external bridge hop |
| `AVANTMQTT_MAX_BRIDGE_PAYLOAD` | 512 | Payload limit for bridged messages |
| `AVANTMQTT_BRIDGE_QUEUE_SIZE` | 16 | Bridge outgoing queue |
| `AVANTMQTT_BRIDGE_DRAIN_PER_LOOP` | 4 | Queue items drained per `loop()` |
| `AVANTMQTT_BRIDGE_MAX_BRIDGED` | 8 | Bridged local clients |
| `AVANTMQTT_BRIDGE_MAX_EXCLUDES` | 8 | Exclude topic filters |
| `AVANTMQTT_BRIDGE_MAX_MIRROR_SUBS` | 16 | Reference-counted mirror subscriptions |
| `AVANTMQTT_DEDUP_WINDOW_SIZE` | 16 | Bridge echo-detection window |

Messages larger than `AVANTMQTT_MAX_ROUTED_PAYLOAD` use the legacy streaming
QoS 0 broadcast and bypass retain/session/bridge processing.

## Debug output

Define `AVANTMQTT_DEBUG` for diagnostics, or `AVANTMQTT_DEBUG_TRACE_FUNCTIONS`
for verbose function tracing.

## License

AvantMQTT is a modified derivative of [PicoMQTT](https://github.com/mlesniew/PicoMQTT),
© Michał Leśniewski, licensed under LGPL-3.0-or-later. It preserves PicoMQTT's
core streaming MQTT implementation (renamed to the `AvantMQTT` namespace) and
adds hop-by-hop QoS 1, Will messages, retained messages, persistent sessions,
authentication, and bridged-client mode.

Modifications copyright (C) 2026 AvantMQTT contributors. The AvantMQTT library
as a whole is licensed under **LGPL-3.0-or-later**, the same license as
PicoMQTT. See [LICENSE](LICENSE).
