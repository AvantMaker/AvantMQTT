// bridge_basic.ino
//
// Runs a local broker with a one-way bridge to an external broker.
//
//   - Local clients (e.g. "sensor-01") connect to this ESP32 as usual.
//   - Messages published by bridged clients are mirrored to the external
//     broker under the prefix "avantmqtt/<original-topic>".
//   - Their subscriptions are mirrored too, so replies flowing through the
//     external broker are fed back to the local clients.
//   - Echoes are suppressed automatically and "$SYS/#" is excluded by
//     default.
//
// Additionally this example demonstrates how to configure the external
// connection by hand (the library sets none of this automatically):
//
//   - External client id: omitted below, so a per-device unique default
//     ("avantmqtt-bridge-<mac-suffix>") is generated automatically.  Bridges
//     of different users on the same public broker therefore never kick
//     each other off.  A fixed id can still be set manually if preferred.
//   - Last-will / birth status messages on a device-unique topic.
//
// External broker connection details are configured in BridgedServer's
// constructor below.
//
// ---------------------------------------------------------------------------
// PURPOSE / WHAT THIS SKETCH DEMONSTRATES
//   This sketch runs a local AvantMQTT broker on port 1883 with a one-way
//   bridge to an external MQTT broker.  It demonstrates:
//     1. Selective bridging: only the local client registered with
//        add_bridged_client() ("sensor-01") has its publishes and
//        subscriptions mirrored to the external broker; all other local
//        clients stay local to the ESP32.
//     2. Topic prefix mapping ("avantmqtt"): a local topic "T" from a
//        bridged client is published to the external broker as
//        "avantmqtt/T", and inbound messages under that prefix are fed back
//        into the local broker and delivered to matching local subscribers.
//     3. Automatic echo suppression and exclusion of "$SYS/#" by default, so
//        bridged traffic is not looped back to its origin.
//     4. Manual configuration of the external connection (the library does
//        not set these automatically):
//          - External client id: nullptr is passed to BridgedServer, so the
//            library generates a per-device unique id
//            ("avantmqtt-bridge-<mac-suffix>") and prints it at startup.
//            A fixed id can be enabled by assigning
//            mqtt.bridge.ext.client_id before begin().
//          - A device-unique last-will message ("offline", retained) and a
//            matching birth message ("online", retained) published from the
//            connected_callback on every (re)connect.
//     5. A broker-local subscription ("sensors/#") that prints bridged
//        traffic on the Serial Monitor, plus periodic bridge statistics
//        (connected state and in/out/dropped counters) every 10 seconds.
//
// HOW TO USE
//   1. Install the AvantMQTT library and select an ESP32 board in Arduino IDE,
//      then open File > Examples > AvantMQTT > bridge_basic.
//   2. Replace WIFI_SSID and WIFI_PASSWORD with your own 2.4 GHz Wi-Fi
//      credentials.  By default this sketch points at the public broker
//      broker.emqx.io:1883; for private testing, change EXTERNAL_BROKER_HOST
//      and EXTERNAL_BROKER_PORT to your own broker, and fill in
//      EXTERNAL_BROKER_USERNAME / EXTERNAL_BROKER_PASSWORD if authentication
//      is required.  Adjust EXTERNAL_TOPIC_PREFIX if you want a different
//      namespace on the external broker.
//   3. Change BRIDGE_STATUS_TOPIC to a topic unique to your device before
//      using a shared public broker, so that your retained will/birth status
//      does not overwrite that of another user's bridge.
//   4. Upload the sketch and open the Serial Monitor at 115200 baud.  Wait for
//      Wi-Fi to connect, then note the address printed after
//      "Local broker ready at:" (for example, 192.168.1.50) and the line
//      "[bridge] external client id: ...".  If you prefer a fixed external
//      client id, uncomment the mqtt.bridge.ext.client_id assignment in
//      setup() before begin() -- only use an id that is exclusively yours,
//      otherwise bridges on the same public broker will kick each other off.
//   5. Verify the status messages on the external broker:
//        mosquitto_sub -h broker.emqx.io -p 1883 -t "esp32-bridge-01/status" -v
//      You should see "online" right after the bridge connects; "offline" is
//      published by the external broker if the ESP32 disconnects abruptly.
//   6. Connect a local MQTT client to <ESP32_IP>:1883 with the client id
//      "sensor-01" (the id in BRIDGED_CLIENT_ID), then publish, for example:
//        mosquitto_pub -h <ESP32_IP> -p 1883 -t "sensors/temp" -m "23.5"
//      The local broker delivers it to the "sensors/#" callback
//      ("[local] sensors/temp -> 23.5") and the bridge mirrors it to the
//      external broker as "avantmqtt/sensors/temp".  Subscribe on the
//      external broker to confirm:
//        mosquitto_sub -h broker.emqx.io -p 1883 -t "avantmqtt/#" -v
//      A local client with any other id publishing "sensors/temp" will NOT
//      be bridged.
//   7. Test the return path: subscribe "sensor-01" locally to "sensors/cmd";
//      the bridge mirrors that subscription to "avantmqtt/sensors/cmd" on the
//      external broker.  Publish there (or on the external broker CLI) and
//      the message is routed back into the local broker and delivered to
//      "sensor-01" and the local "sensors/#" callback.
//   8. Watch the periodic "[bridge] connected=... in=... out=... dropped=..."
//      line every 10 seconds.  connected=1 means the bridge link to the
//      external broker is up; "in" and "out" count bridged messages in each
//      direction and "dropped" counts messages lost due to a full queue or an
//      oversized payload.  connected=0 is normal while the external link is
//      down -- the bridge reconnects and resubscribes automatically.
//
//   Notes and limits:
//     - The bridge hop to the external broker uses QoS 1 by default
//       (AVANTMQTT_BRIDGE_QOS) and mirrored upstream subscriptions use
//       QoS 0.  Duplicate deliveries are still possible, so consumers
//       should be idempotent.
//     - The bridge output queue is bounded (AVANTMQTT_BRIDGE_QUEUE_SIZE,
//       default 16) and payloads are limited to AVANTMQTT_MAX_BRIDGE_PAYLOAD
//       (default 512 bytes); excess messages increment the "dropped" counter.
//     - The connection to the external broker is plain TCP without TLS, so
//       credentials and payloads are sent in clear text.  Use a private
//       broker on a trusted network when confidentiality matters.
//     - Keep calling mqtt.loop() on every loop() iteration: it drives both
//       the local broker and the bridge (reconnect, resubscribe, queue drain).
// ---------------------------------------------------------------------------

#include <Arduino.h>
#include <WiFi.h>
#include <AvantMQTT.h>

static const char * WIFI_SSID = "your-wifi-ssid";
static const char * WIFI_PASSWORD = "your-wifi-password";

static const char * EXTERNAL_BROKER_HOST = "broker.emqx.io";
static const uint16_t EXTERNAL_BROKER_PORT = 1883;
static const char * EXTERNAL_BROKER_USERNAME = "";
static const char * EXTERNAL_BROKER_PASSWORD = "";
static const char * EXTERNAL_TOPIC_PREFIX = "avantmqtt";

static const char * BRIDGED_CLIENT_ID = "sensor-01";

// Status topic of this bridge.  Choose one unique to your device so that
// bridges of other users on the same public broker never overwrite this
// retained state.
static const char * BRIDGE_STATUS_TOPIC = "esp32-bridge-01/status";

// The external client id is deliberately omitted (nullptr): the bridge then
// uses the per-device unique default ("avantmqtt-bridge-<mac-suffix>"), so
// multiple devices flashing this example cannot take over each other's
// session on the shared public broker.
AvantMQTT::BridgedServer mqtt(1883, EXTERNAL_BROKER_HOST,
                              EXTERNAL_BROKER_PORT, nullptr,
                              EXTERNAL_BROKER_USERNAME, EXTERNAL_BROKER_PASSWORD,
                              EXTERNAL_TOPIC_PREFIX);

void setup() {
    Serial.begin(115200);
    delay(200);

    WiFi.mode(WIFI_STA);
    WiFi.begin(WIFI_SSID, WIFI_PASSWORD);
    Serial.print("Connecting to WiFi");
    while (WiFi.status() != WL_CONNECTED) {
        delay(500);
        Serial.print(".");
    }
    Serial.println();
    Serial.print("Local broker ready at: ");
    Serial.println(WiFi.localIP());

    // Only the selected local client is mirrored onto the external broker.
    mqtt.add_bridged_client(BRIDGED_CLIENT_ID);

    // Observe bridged traffic locally as well.
    mqtt.subscribe("sensors/#", [](char * topic, char * payload) {
        Serial.printf("[local] %s -> %s\n", topic, payload);
    });

    // --- external client id (set manually if desired) ----------------------
    // With the nullptr above the id is already unique per device; the line
    // below shows how to pin a fixed name instead.  Only use a fixed id if
    // it is really yours alone -- shared ids get kicked on every reconnect.
    // mqtt.bridge.ext.client_id = "esp32-bridge-01";

    // Show which external client id the bridge actually uses.
    Serial.printf("[bridge] external client id: %s\n",
                  mqtt.bridge.ext.client_id.c_str());

    // --- manual last-will (the library never sets one) ----------------------
    // Published by the external broker when this bridge disconnects
    // unexpectedly.
    mqtt.bridge.ext.will.topic = BRIDGE_STATUS_TOPIC;
    mqtt.bridge.ext.will.payload = "offline";
    mqtt.bridge.ext.will.qos = 0;
    mqtt.bridge.ext.will.retain = true;

    // --- optional birth message ---------------------------------------------
    // The counterpart of the will: published on every (re)connect.  Remove
    // this callback if no birth message is wanted.
    mqtt.bridge.ext.connected_callback = []() {
        mqtt.bridge.ext.publish(BRIDGE_STATUS_TOPIC, "online", 0, true);
    };

    mqtt.begin();
}

void loop() {
    // Drives both the local broker and the bridge (reconnect, resubscribe,
    // queue drain).
    mqtt.loop();

    static unsigned long last_report = 0;
    if (millis() - last_report >= 10000) {
        last_report = millis();
        const AvantMQTT::BridgeStats & stats = mqtt.get_bridge_stats();
        Serial.printf("[bridge] connected=%d in=%u out=%u dropped=%u\n",
                      mqtt.bridge_connected() ? 1 : 0,
                      (unsigned)stats.in_count, (unsigned)stats.out_count,
                      (unsigned)stats.dropped_count);
    }
}
