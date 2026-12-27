// basic_broker.ino
//
// Runs an AvantMQTT broker on the ESP32.  External MQTT clients can connect
// to the printed IP address on port 1883.  The sketch also demonstrates:
//   - broker-local subscriptions (callbacks inside the broker itself)
//   - periodic QoS 1 publishing
//   - a retained status message
//
// ---------------------------------------------------------------------------
// PURPOSE / WHAT THIS SKETCH DEMONSTRATES
//   This sketch turns the ESP32 into a standalone MQTT 3.1.1 broker listening
//   on TCP port 1883.  Any MQTT client on the same network can connect to it
//   without authentication.  It demonstrates four core broker features:
//     1. Hosting a local broker (AvantMQTT::Server) with begin()/loop().
//     2. Broker-local subscriptions: callbacks registered with subscribe()
//        run inside the broker whenever a matching message is published,
//        regardless of which client published it.
//     3. Periodic QoS 1 publishing from the broker itself (board/uptime).
//     4. A retained message (board/status = "ready") that is stored by the
//        broker and delivered immediately to clients that subscribe later.
//
// HOW TO USE
//   1. Install the AvantMQTT library and select an ESP32 board in Arduino IDE,
//      then open File > Examples > AvantMQTT > basic_broker.
//   2. Replace WIFI_SSID and WIFI_PASSWORD with your own 2.4 GHz Wi-Fi
//      credentials, then compile and upload the sketch to the ESP32.
//   3. Open the Serial Monitor at 115200 baud.  Wait for "Connecting to WiFi"
//      to finish and note the address printed after "Broker ready at:"
//      (for example, 192.168.1.50).
//   4. Point any MQTT client tool at <ESP32_IP>:1883 (no username/password).
//      For example, with mosquitto:
//        mosquitto_sub -h <ESP32_IP> -p 1883 -t "board/#" -v
//      You will receive the retained "board/status ready" message right away
//      and a new "board/uptime <seconds>" message every 5 seconds at QoS 1.
//   5. Publish a message to "board/output" from any client, for example:
//        mosquitto_pub -h <ESP32_IP> -p 1883 -t "board/output" -m "hello"
//      The broker-local callback printBoardOutput() prints
//      "[local] board/output -> hello" in the Serial Monitor.
//   6. Keep calling mqtt_server.loop() on every loop() iteration: it accepts
//      new connections, services existing clients and maintains sessions.
//
//   Notes and limits:
//     - By default at most 8 clients (AVANTMQTT_MAX_CLIENTS) can be connected
//       at the same time; additional TCP connections are closed immediately.
//     - Payloads larger than 512 bytes (AVANTMQTT_MAX_ROUTED_PAYLOAD) use the
//      legacy streaming QoS 0 path and bypass retained storage and offline
//      session queues.
//     - Publishing to "board/status" with a zero-length payload and the
//      retain flag set removes the retained entry.
// ---------------------------------------------------------------------------

#include <Arduino.h>
#include <WiFi.h>
#include <AvantMQTT.h>

static const char * WIFI_SSID = "your-wifi-ssid";
static const char * WIFI_PASSWORD = "your-wifi-password";

AvantMQTT::Server mqtt_server(1883);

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
    Serial.print("Broker ready at: ");
    Serial.println(WiFi.localIP());

    // Broker-local subscription: the callback runs inside the broker process
    // whenever a matching message is published by any client.
    mqtt_server.subscribe(
        "board/output", printBoardOutput);

    mqtt_server.begin();

    // Retained message: late subscribers immediately receive the last value.
    mqtt_server.publish("board/status", "ready", 1, true);
}

void loop() {
    mqtt_server.loop();

    static unsigned long last_publish = 0;
    if (millis() - last_publish >= 5000) {
        last_publish = millis();

        // QoS 1, non-retained.  String payloads are length-safe.
        mqtt_server.publish("board/uptime", String(millis() / 1000), 1, false);
    }
}

void printBoardOutput(char * topic, char * payload) {
    Serial.printf("[local] %s -> %s\n", topic, payload);
}
