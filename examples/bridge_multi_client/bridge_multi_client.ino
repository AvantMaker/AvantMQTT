// bridge_multi_client.ino
//
// Bridge setup with multiple bridged clients, a custom exclude filter and
// periodic bridge statistics.  Everything except the bridged traffic of the
// two bridged clients stays local to the ESP32 broker.
//
// ---------------------------------------------------------------------------
// PURPOSE / WHAT THIS SKETCH DEMONSTRATES
//   This sketch runs a local AvantMQTT broker on port 1883 with a one-way
//   bridge to an external MQTT broker.  It demonstrates:
//     1. Bridging multiple selected local clients: only clients registered
//        with add_bridged_client() ("line-01" and "line-02") have their
//        publishes and subscriptions mirrored to the external broker; all
//        other local clients stay local to the ESP32.
//     2. Customizing the client id used when the bridge connects to the
//        external broker, via the 4th argument of BridgedServer
//        (EXTERNAL_CLIENT_ID = "avantmqtt_bridge", stored in
//        mqtt.bridge.ext.client_id).
//     3. Topic mapping with a prefix ("factory-a"): a local topic "T" is
//        published to the external broker as "factory-a/T", and inbound
//        messages under that prefix are fed back into the local broker.
//     4. Custom exclude filters: "$SYS/#" is excluded by default and
//        "factory/debug/#" is excluded here, so matching topics are never
//        bridged in either direction.
//     5. Periodic bridge statistics (in/out/dropped counters and queue depth)
//        and a retained "$SYS/uptime" message for newly connected local
//        clients.
//
// HOW TO USE
//   1. Replace WIFI_SSID and WIFI_PASSWORD with your own 2.4 GHz Wi-Fi
//      credentials.
//   2. Set EXTERNAL_BROKER_HOST and EXTERNAL_BROKER_PORT to your external
//      broker (e.g. a LAN broker or a public test broker).
//   3. Set EXTERNAL_CLIENT_ID to a unique id for this device.  If more than
//      one ESP32 connects to the same external broker, give each one a
//      different id; otherwise they will kick each other off via MQTT
//      client-id takeover.  Passing nullptr instead lets the library
//      generate a per-device unique id ("avantmqtt-bridge-<mac-suffix>").
//      You may also assign mqtt.bridge.ext.client_id directly before begin().
//   4. Adjust the bridged client list (mqtt.add_bridged_client(...)) to match
//      the client ids of the local devices whose traffic should be mirrored,
//      and update add_exclude_filter(...) for topics that must remain local.
//   5. Upload the sketch and open the Serial Monitor at 115200 baud.  Check
//      the local broker IP, "[bridge] external client id: avantmqtt_bridge",
//      and the periodic "[bridge] connected=... queued=... in=... out=...
//      dropped=..." line every 10 seconds.  connected=1 means the bridge
//      link to the external broker is up.
//   6. Connect local MQTT clients to <ESP32_IP>:1883 using the client ids
//      "line-01" and "line-02".  Publish from "line-01", for example:
//        mosquitto_pub -h <ESP32_IP> -p 1883 -t "sensors/temp" -m "23.5"
//      On the external broker, subscribe to "factory-a/sensors/temp" to see
//      the bridged message.  A client with any other id publishing the same
//      topic will NOT be forwarded.
//   7. Test exclude filters: publish from "line-01" to "factory/debug/log".
//      The message is delivered locally but never appears on the external
//      broker under "factory-a/factory/debug/log".
//   8. For reverse traffic, subscribe "line-01" locally to "sensors/cmd";
//      the bridge mirrors that subscription to "factory-a/sensors/cmd" on
//      the external broker.  Publishing there is forwarded into the local
//      broker and delivered to "line-01".
//   9. Subscribe locally to "$SYS/uptime" to receive the retained uptime
//      value published every 10 seconds.  "$SYS/#" is excluded by default,
//      so that topic is not bridged to the external broker.
//
//   Notes and limits:
//     - The bridge hop to the external broker uses QoS 1 by default
//       (AVANTMQTT_BRIDGE_QOS) and mirrored upstream subscriptions use
//       QoS 0.  Duplicate deliveries are still possible, so consumers
//       should be idempotent.
//     - The bridge output queue is bounded (AVANTMQTT_BRIDGE_QUEUE_SIZE,
//       default 16) and payloads are limited to AVANTMQTT_MAX_BRIDGE_PAYLOAD
//       (default 512 bytes); excess messages increment the "dropped" counter
//       in the periodic statistics.
//     - "connected=0" simply means the external link is down; the bridge
//       reconnects and resubscribes automatically when the broker returns.
// ---------------------------------------------------------------------------

#include <Arduino.h>
#include <WiFi.h>
#include <AvantMQTT.h>

static const char * WIFI_SSID = "your-wifi-ssid";
static const char * WIFI_PASSWORD = "your-wifi-password";

static const char * EXTERNAL_BROKER_HOST = "192.168.1.100";
static const uint16_t EXTERNAL_BROKER_PORT = 1883;

// Client id used when connecting to the remote MQTT broker.  It is passed as
// the 4th (external_client_id) argument of BridgedServer, stored in
// mqtt.bridge.ext.client_id and sent in the CONNECT packet.  Passing nullptr
// instead generates a per-device unique id ("avantmqtt-bridge-<mac-suffix>").
static const char * EXTERNAL_CLIENT_ID = "avantmqtt_bridge";

AvantMQTT::BridgedServer mqtt(1883, EXTERNAL_BROKER_HOST,
                              EXTERNAL_BROKER_PORT, EXTERNAL_CLIENT_ID,
                              nullptr, nullptr, "factory-a");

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

    // Two bridged clients are mirrored; unknown clients stay local only.
    mqtt.add_bridged_client("line-01");
    mqtt.add_bridged_client("line-02");

    // "$SYS/#" is excluded by default; add another filter here.
    // The excluded topic will not be bridged to external broker.
    mqtt.add_exclude_filter("factory/debug/#");

    // The remote broker client id can also be customized directly via
    // mqtt.bridge.ext.client_id before begin().
    Serial.printf("[bridge] external client id: %s\n",
                  mqtt.bridge.ext.client_id.c_str());

    mqtt.begin();
}

void loop() {
    mqtt.loop();

    static unsigned long last_report = 0;
    if (millis() - last_report >= 10000) {
        last_report = millis();

        const AvantMQTT::BridgeStats & stats = mqtt.get_bridge_stats();
        Serial.printf(
            "[bridge] connected=%d queued=%u in=%u out=%u dropped=%u\n",
            mqtt.bridge_connected() ? 1 : 0,
            (unsigned)mqtt.bridge.outgoing_queue_count(),
            (unsigned)stats.in_count, (unsigned)stats.out_count,
            (unsigned)stats.dropped_count);

        // Retained broker state, visible to every newly connected client.
        mqtt.publish("$SYS/uptime", String(millis() / 1000), 1, true);
    }
}
