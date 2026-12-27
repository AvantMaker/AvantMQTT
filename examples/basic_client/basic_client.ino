// basic_client.ino
//
// Connects as an MQTT client to an external broker, subscribes to a topic and
// publishes a telemetry message periodically.  A will message is registered
// so the broker can notify other clients when this device drops offline.
//
// ---------------------------------------------------------------------------
// PURPOSE / WHAT THIS SKETCH DEMONSTRATES
//   This sketch shows how the ESP32 acts as an MQTT client connecting to an
//   external broker (by default the public test broker broker.emqx.io:1883).
//   It demonstrates:
//     1. BasicClient/Client setup with a fixed client id (esp32-sensor-01),
//        automatic reconnect, keep-alive and automatic resubscription.
//     2. Registering a Last Will and Testament ("sensors/01/status" =
//        "offline", QoS 1, retained) that the broker publishes if this device
//        disconnects unexpectedly.
//     3. Connection callbacks: a retained "online" birth message on connect
//        and a log line on disconnect.
//     4. Subscribing to commands ("sensors/01/cmd") with a message callback.
//     5. Periodically publishing simulated telemetry ("sensors/01/temperature")
//        at QoS 1.
//
// HOW TO USE
//   1. Replace WIFI_SSID and WIFI_PASSWORD with your own 2.4 GHz Wi-Fi
//      credentials.  If you do not want to use the public test broker, change
//      BROKER_HOST and BROKER_PORT to your own broker (e.g. the IP printed by
//      basic_broker.ino).
//   2. Choose a unique CLIENT_ID.  On a shared broker, reusing another
//      device's client id causes MQTT client-id takeover, kicking the old
//      connection offline.  You may also want to add a unique prefix to the
//      "sensors/01/..." topics when using a public broker.
//   3. Upload the sketch and open the Serial Monitor at 115200 baud.  Wait
//      until "Connected to broker" appears.
//   4. Observe telemetry and status from another MQTT client, e.g.:
//        mosquitto_sub -h broker.emqx.io -p 1883 -t "sensors/01/#" -v
//      "sensors/01/status online" arrives immediately (retained), and
//      "sensors/01/temperature <value>" arrives every 5 seconds at QoS 1.
//   5. Send a command to the ESP32:
//        mosquitto_pub -h broker.emqx.io -p 1883 -t "sensors/01/cmd" -m "toggle"
//      The Serial Monitor prints "[cmd] sensors/01/cmd -> toggle".
//   6. To observe the will message, make the connection drop abnormally
//      (for example, power-cycle the ESP32 or turn off Wi-Fi).  After the
//      broker's keep-alive timeout (60 s by default here), subscribers to
//      "sensors/01/status" receive the retained "offline" message.  A clean
//      MQTT DISCONNECT suppresses the will, so an abrupt drop is required.
//
//   Notes and limits:
//     - Only QoS 0 and QoS 1 are used for publishing and subscribing; a
//       QoS 2 SUBSCRIBE request is granted at QoS 1 and QoS 2 PUBLISH is not
//       supported by this library.
//     - mqtt_client.loop() drives connection/reconnection and must be called
//       regularly; publishing is guarded by mqtt_client.connected().
//     - To request a persistent session, set mqtt_client.clean_session = false
//       before the first connection (see persistent_session.ino).
// ---------------------------------------------------------------------------

#include <Arduino.h>
#include <WiFi.h>
#include <AvantMQTT.h>

static const char * WIFI_SSID = "your-wifi-ssid";
static const char * WIFI_PASSWORD = "your-wifi-password";

static const char * BROKER_HOST = "broker.emqx.io";
static const uint16_t BROKER_PORT = 1883;
static const char * CLIENT_ID = "esp32-sensor-01";

AvantMQTT::Client mqtt_client(BROKER_HOST, BROKER_PORT, CLIENT_ID);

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

    // Will message published by the broker if we disconnect unexpectedly.
    mqtt_client.will.topic = "sensors/01/status";
    mqtt_client.will.payload = "offline";
    mqtt_client.will.qos = 1;
    mqtt_client.will.retain = true;

    mqtt_client.connected_callback = clientConnectedCallback;
    mqtt_client.disconnected_callback = clientDisconnectedCallback;

    mqtt_client.subscribe(
        "sensors/01/cmd", clientSubscribeCallback);
}

void loop() {
    // The client handles (re)connection, keep-alive and resubscription.
    mqtt_client.loop();

    static unsigned long last_publish = 0;
    if (millis() - last_publish >= 5000) {
        last_publish = millis();

        if (mqtt_client.connected()) {
            mqtt_client.publish("sensors/01/temperature",
                                String(25.0f + (millis() % 100) / 100.0f), 1,
                                false);
        }
    }
}

void clientConnectedCallback() {
    Serial.println("Connected to broker");
    mqtt_client.publish("sensors/01/status", "online", 1, true);
}

void clientDisconnectedCallback() {
    Serial.println("Disconnected from broker");
}

void clientSubscribeCallback(char * topic, char * payload) {
    Serial.printf("[cmd] %s -> %s\n", topic, payload);
}
