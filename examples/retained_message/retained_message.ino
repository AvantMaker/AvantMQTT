// retained_message.ino
//
// Minimal retained-message demo: connect to a broker and publish a single
// retained message to "test/retained".  Any client that subscribes to that
// topic afterwards (even much later) immediately receives this stored value,
// without the publisher needing to be present.
//
// ---------------------------------------------------------------------------
// PURPOSE / WHAT THIS SKETCH DEMONSTRATES
//   A minimal retained-message publisher.  On its first successful connection
//   to the external broker, the ESP32 publishes one message with the retain
//   flag set:
//       topic:   "test/retained"
//       payload: "hello-retained"
//       QoS:     0, retain: true
//   The broker stores this message for the topic and immediately delivers it
//   to any client that subscribes later, even if the ESP32 is powered off.
//   The "published" flag ensures the message is sent only once per boot.
//
// HOW TO USE
//   1. Replace WIFI_SSID and WIFI_PASSWORD with your own 2.4 GHz Wi-Fi
//      credentials.
//   2. Set BROKER_HOST and BROKER_PORT to your broker.  You can point this
//      sketch at a broker on your LAN (for example the ESP32 running
//      basic_broker.ino) or at a public test broker such as broker.emqx.io.
//   3. Change the client id ("esp32-retained-pub") if another device on the
//      same broker already uses it, to avoid client-id takeover.
//   4. Upload the sketch and open the Serial Monitor at 115200 baud.  Wait
//      for "Published retained message to 'test/retained'".
//   5. From another MQTT client, subscribe to the topic at any later time:
//        mosquitto_sub -h <BROKER_HOST> -p <BROKER_PORT> -t "test/retained" -v
//      The retained "hello-retained" value is delivered immediately, even
//      though the ESP32 is no longer publishing.  You can power off the ESP32
//      and repeat the subscription to verify the broker still holds it.
//   6. To clear (delete) the retained message, publish a zero-length payload
//      with the retain flag set to "test/retained", for example:
//        mosquitto_pub -h <BROKER_HOST> -p <BROKER_PORT> \
//          -t "test/retained" -n -r
//      Subsequent subscribers will no longer receive a retained value.
//
//   Notes and limits:
//     - The broker keeps only one retained message per exact topic name;
//       publishing a new retained message replaces the previous one.
//     - The AvantMQTT broker's retained store is bounded by
//       AVANTMQTT_MAX_RETAINED_MESSAGES (default 16) and
//       AVANTMQTT_MAX_RETAINED_PAYLOAD_SIZE (default 512 bytes).
//     - Because "published" is set once, reconnecting after a network drop
//       does not republish the retained message; the broker already has it.
//     - Keep calling mqtt_client.loop() in loop() to maintain the connection.
// ---------------------------------------------------------------------------

#include <Arduino.h>
#include <WiFi.h>
#include <AvantMQTT.h>

static const char * WIFI_SSID = "your-wifi-ssid";
static const char * WIFI_PASSWORD = "your-wifi-password";

static const char * BROKER_HOST = "192.168.1.100";
static const uint16_t BROKER_PORT = 1883;

AvantMQTT::Client mqtt_client(BROKER_HOST, BROKER_PORT, "esp32-retained-pub");

static bool published = false;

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

    mqtt_client.connected_callback = []() {
        if (published) {
            return;
        }
        published = true;

        // The trailing "true" is the retain flag: the broker stores this
        // message and replays it to every future subscriber of the topic.
        mqtt_client.publish("test/retained", "hello-retained", 0, true);
        Serial.println("Published retained message to 'test/retained'");
    };
}

void loop() {
    // Handles (re)connection and keep-alive.
    mqtt_client.loop();
}
