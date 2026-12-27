// broker_auth.ino
//
// Broker with built-in username/password authentication enabled.  
// Clients must provide the configured credentials or they are rejected with
// CONNACK return code 4 (bad username or password).
//
// ---------------------------------------------------------------------------
// PURPOSE / WHAT THIS SKETCH DEMONSTRATES
//   This sketch runs an AvantMQTT broker with built-in username/password
//   authentication enabled via set_credentials().  It demonstrates:
//     1. Rejecting clients that do not supply valid credentials (the broker
//        replies with CONNACK return code 4, "bad username or password", and
//        closes the connection).
//     2. A broker-local subscription on "secure/topic" that logs messages
//        arriving from authenticated clients.
//     3. Periodic QoS 1 publishing of "secure/heartbeat" from the broker.
//
// HOW TO USE
//   1. Replace WIFI_SSID and WIFI_PASSWORD with your own 2.4 GHz Wi-Fi
//      credentials.  Change MQTT_USERNAME and MQTT_PASSWORD to your own
//      values; the defaults ("iot-user" / "iot-secret") are for demonstration
//      only and should not be used on a real network.
//   2. Upload the sketch and open the Serial Monitor at 115200 baud.  Note
//      the IP address printed after "Authenticated broker ready at:".
//   3. Connect an MQTT client to <ESP32_IP>:1883 with the configured
//      username and password.  For example, with mosquitto:
//        mosquitto_sub -h <ESP32_IP> -p 1883 \
//          -u "iot-user" -P "iot-secret" -t "secure/heartbeat" -v
//      If you omit or mistype the credentials, the broker refuses the
//      connection with CONNACK code 4.
//   4. Send a message to "secure/topic" as an authenticated client:
//        mosquitto_pub -h <ESP32_IP> -p 1883 \
//          -u "iot-user" -P "iot-secret" -t "secure/topic" -m "hello"
//      The Serial Monitor prints "[secure] secure/topic -> hello".
//   5. Every 10 seconds the broker publishes "secure/heartbeat" at QoS 1,
//      which the subscribed client receives.
//   6. To turn authentication off again, call mqtt_server.clear_credentials()
//      before begin().
//
//   Notes and limits:
//     - This is plain MQTT 3.1.1 username/password authentication over TCP;
//       there is no TLS encryption in this sketch, so use it on a trusted
//       local network only.
//     - Authentication is enforced for all clients connecting to the local
//       broker, and applies regardless of client id or topic.
// ---------------------------------------------------------------------------

#include <Arduino.h>
#include <WiFi.h>
#include <AvantMQTT.h>

static const char * WIFI_SSID = "your-wifi-ssid";
static const char * WIFI_PASSWORD = "your-wifi-password";

static const char * MQTT_USERNAME = "iot-user";
static const char * MQTT_PASSWORD = "iot-secret";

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
    Serial.print("Authenticated broker ready at: ");
    Serial.println(WiFi.localIP());

    mqtt_server.set_credentials(MQTT_USERNAME, MQTT_PASSWORD);

    mqtt_server.subscribe(
        "secure/topic", [](char * topic, char * payload) {
            Serial.printf("[secure] %s -> %s\n", topic, payload);
        });

    mqtt_server.begin();
}

void loop() {
    mqtt_server.loop();

    static unsigned long last_publish = 0;
    if (millis() - last_publish >= 10000) {
        last_publish = millis();
        mqtt_server.publish("secure/heartbeat", String(millis() / 1000), 1,
                            false);
    }
}
