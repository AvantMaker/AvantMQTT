// persistent_session.ino
//
// Demonstrates persistent sessions (clean session = 0) entirely on one ESP32:
//
//   1. A local broker and a loopback client ("persistent-node") connect with
//      clean_session = false and subscribe to "sensor/cmd" at QoS 1.
//   2. After ~10 s the client is disconnected on purpose.  While it is
//      offline, the broker keeps publishing QoS 1 messages, which enter the
//      client's offline queue.
//   3. After ~25 s the client is allowed to reconnect.  The broker restores
//      its subscriptions and replays the queued messages automatically.
//
// ---------------------------------------------------------------------------
// PURPOSE / WHAT THIS SKETCH DEMONSTRATES
//   This sketch shows persistent sessions (clean session = 0) using a local
//   broker and a loopback client on the same ESP32, with no second device
//   required.  The timeline is driven by millis():
//     Phase 1 (0 - 10 s): the loopback client "persistent-node" connects to
//       the local broker at 127.0.0.1:1883 with clean_session = false and
//       subscribes to "sensor/cmd".
//     Phase 2 (10 - 25 s): the client is intentionally disconnected with a
//       clean DISCONNECT.  While it is offline, the broker publishes QoS 1
//       messages to "sensor/cmd" every 3 seconds; because the session is
//       persistent, those messages go into the client's offline queue.
//     Phase 3 (from 25 s onward): the client resumes its loop(), reconnects,
//       and the broker restores its subscriptions and replays the queued
//       messages automatically.
//   A QoS 0 "sensor/heartbeat" message is also published every 5 seconds so
//   you can see the broker is alive throughout the demo.
//
// HOW TO USE
//   1. Replace WIFI_SSID and WIFI_PASSWORD with your own 2.4 GHz Wi-Fi
//      credentials, then upload the sketch to the ESP32.
//   2. Open the Serial Monitor at 115200 baud before or right after upload;
//      the whole demo runs automatically in about 25 seconds, so watching
//      from the start is important.
//   3. Follow the log lines:
//        "[node] connected (session restored if present)"  -> phase 1
//        "[demo] pausing node, broker will queue messages"  -> phase 2 start
//        "[demo] published a message while node is offline" -> queued messages
//        "[demo] resuming node, expect queued messages"     -> phase 3 start
//        "[node] queued/live message sensor/cmd -> offline-<seconds>"
//          -> replayed messages after reconnect
//      Expect several "offline-<seconds>" messages to be delivered in order
//      once the node reconnects.
//   4. To adapt this to your own application:
//        - Set clean_session = false on the client before its first connect
//          and use a stable, unique client id across reconnects.
//        - Publish with QoS 1 (or higher) if you want messages to be queued
//          while the client is offline; by default QoS 0 messages are not
//          queued (AVANTMQTT_QUEUE_QOS0 = 0).
//        - Handle duplicate deliveries in your application: offline replay
//          is at-least-once, so payloads should carry a sequence number or
//          unique key if exactly-once processing matters.
//
//   Notes and limits:
//     - Queue capacity is bounded: AVANTMQTT_MAX_SESSION_QUEUE (default 8
//       messages per session), AVANTMQTT_MAX_QUEUED_PAYLOAD (default 256
//       bytes), AVANTMQTT_MAX_PERSISTENT_SESSIONS (default 4) and
//       AVANTMQTT_SESSION_TTL_MILLIS (default 15 minutes).  Oldest messages
//       are dropped when a session queue overflows.
//     - A clean DISCONNECT (as used here) suppresses the client's will
//       message but still saves the persistent session.
//     - Call mqtt_server.loop() on every loop() iteration; the client's
//       loop() must be called whenever the node is not paused.
// ---------------------------------------------------------------------------

#include <Arduino.h>
#include <WiFi.h>
#include <AvantMQTT.h>

static const char * WIFI_SSID = "your-wifi-ssid";
static const char * WIFI_PASSWORD = "your-wifi-password";

AvantMQTT::Server mqtt_server(1883);
AvantMQTT::Client mqtt_node("127.0.0.1", 1883, "persistent-node");

static bool node_paused = false;
static unsigned long offline_started = 0;
static unsigned long last_offline_publish = 0;
static unsigned long last_heartbeat = 0;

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

    // Request a persistent session on the broker.
    mqtt_node.clean_session = false;

    mqtt_node.connected_callback = []() {
        Serial.println("[node] connected (session restored if present)");
    };

    mqtt_node.subscribe(
        "sensor/cmd", [](char * topic, char * payload) {
            Serial.printf("[node] queued/live message %s -> %s\n", topic,
                          payload);
        });

    mqtt_server.begin();
}

void loop() {
    mqtt_server.loop();

    const unsigned long now = millis();

    if (!node_paused) {
        mqtt_node.loop();
    }

    // Phase 2: take the node offline for ~15 seconds.
    if (!node_paused && now >= 10000) {
        node_paused = true;
        offline_started = now;
        Serial.println("[demo] pausing node, broker will queue messages");
        mqtt_node.disconnect();
    }

    // While offline, publish QoS 1 messages into the persistent session.
    if (node_paused && now - offline_started < 15000) {
        if (now - last_offline_publish >= 3000) {
            last_offline_publish = now;
            mqtt_server.publish("sensor/cmd",
                                String("offline-") + String(now / 1000), 1,
                                false);
            Serial.println("[demo] published a message while node is offline");
        }
    }

    // Phase 3: resume the node; queued messages are replayed on reconnect.
    if (node_paused && now - offline_started >= 15000) {
        node_paused = false;
        Serial.println("[demo] resuming node, expect queued messages");
    }

    // Background traffic so the sketch stays observable.
    if (now - last_heartbeat >= 5000) {
        last_heartbeat = now;
        mqtt_server.publish("sensor/heartbeat", String(now / 1000), 0, false);
    }
}
