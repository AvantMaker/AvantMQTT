#pragma once

#include <Arduino.h>

#include "client.h"
#include "config.h"
#include "incoming_packet.h"
#include "server.h"

namespace AvantMQTT {

struct BridgeStats {
    size_t in_count;       // external broker -> local broker
    size_t out_count;      // local broker -> external broker
    size_t dropped_count;  // rejected due to limits / oversize / full queues

    BridgeStats() : in_count(0), out_count(0), dropped_count(0) {}
};

// One-way bridge: mirrors activity of bridged local clients onto an
// external broker under a configurable topic prefix, and feeds matching
// external messages back into the local broker.
class Bridge : public BridgeHook {
public:
    // external_client_id defaults to nullptr: a per-device unique id
    // ("avantmqtt-bridge-<mac-suffix>") is generated instead so that bridges
    // of different users never kick each other off the external broker.
    Bridge(Server & server, const char * external_host,
           uint16_t external_port = 1883,
           const char * external_client_id = nullptr,
           const char * external_username = nullptr,
           const char * external_password = nullptr,
           const char * prefix = "avantmqtt",
           unsigned long reconnect_interval_millis = 5 * 1000);

    ~Bridge();

    // Marks the bridge as started.  Call once before Server::begin()/loop().
    // No will is configured automatically: set ext.will (and optionally
    // ext.connected_callback for a birth message) manually if desired.
    void begin();

    // Drives the external connection (reconnect, resubscribe) and drains the
    // outgoing queue.
    void loop();

    // Bridged local clients: only their messages and subscriptions are
    // mirrored onto the external broker.
    bool add_bridged_client(const char * client_id);
    bool remove_bridged_client(const char * client_id);
    void clear_bridged_clients();
    bool is_bridged(const char * client_id) const;

    // Exclude topic filters (e.g. "$SYS/#", which is excluded by default).
    bool add_exclude_filter(const char * filter);
    bool remove_exclude_filter(const char * filter);
    void clear_exclude_filters();
    bool is_excluded(const char * topic) const;

    void set_prefix(const char * prefix);
    const String & get_prefix() const { return prefix; }

    const BridgeStats & get_stats() const { return stats; }
    void reset_stats();

    bool ext_connected() { return ext.connected(); }
    size_t outgoing_queue_count() const { return queue_count; }

    // External client connection.  The library never sets a will on its own:
    // configure ext.will / ext.connected_callback here manually so that
    // bridges of different users cannot share the same status topic.
    Client ext;

    // BridgeHook implementation
    virtual void hook_message(const char * source_client_id,
                              const char * topic, const uint8_t * payload,
                              size_t size, bool retain) override;
    virtual void hook_subscribe(const char * client_id, const char * topic,
                                uint8_t granted_qos) override;
    virtual void hook_unsubscribe(const char * client_id,
                                  const char * topic) override;
    virtual void hook_client_disconnected(const char * client_id,
                                          bool clean_session) override;

protected:
    Server & server;
    String prefix;

    String bridged[AVANTMQTT_BRIDGE_MAX_BRIDGED];
    size_t bridged_count;

    String excludes[AVANTMQTT_BRIDGE_MAX_EXCLUDES];
    size_t excludes_count;

    struct MirrorSubscription {
        String topic;  // full external topic (prefix + "/" + local filter)
        uint8_t ref_count;
        bool used;

        MirrorSubscription() : ref_count(0), used(false) {}
    } mirrors[AVANTMQTT_BRIDGE_MAX_MIRROR_SUBS];

    struct QueueEntry {
        String ext_topic;
        uint8_t * payload;
        size_t size;
        bool retain;
        bool used;

        QueueEntry()
            : payload(nullptr), size(0), retain(false), used(false) {}
    } queue[AVANTMQTT_BRIDGE_QUEUE_SIZE];
    size_t queue_head;
    size_t queue_count;

    struct Fingerprint {
        uint32_t topic_hash;
        uint16_t payload_len;
        uint16_t crc16_value;

        Fingerprint() : topic_hash(0), payload_len(0), crc16_value(0) {}
    } dedup_window[AVANTMQTT_DEDUP_WINDOW_SIZE];
    size_t dedup_pos;

    BridgeStats stats;
    bool started;

    bool build_external_topic(String & out, const char * local_topic) const;
    bool build_local_topic(String & out, const char * ext_topic) const;

    void enqueue_outgoing(const char * ext_topic, const uint8_t * payload,
                          size_t size, bool retain);
    void queue_pop();
    void drain_queue();
    void on_ext_message(char * topic, IncomingPacket & packet);

    int find_mirror(const char * ext_topic) const;
    int mirror_ref_up(const char * ext_topic);
    void mirror_ref_down(const char * ext_topic);

    bool fingerprint_seen(uint32_t topic_hash, uint16_t payload_len,
                          uint16_t crc16_value);
    void remember_fingerprint(uint32_t topic_hash, uint16_t payload_len,
                              uint16_t crc16_value);

    static uint16_t compute_crc16(const uint8_t * data, size_t len);
    static uint32_t compute_topic_hash(const char * topic);
};

// Convenience wrapper: a Server with an embedded Bridge.  All Server APIs are
// inherited unchanged; bridge configuration is exposed through the forwarding
// methods below.
class BridgedServer : public Server {
public:
    Bridge bridge;

    BridgedServer(uint16_t local_port, const char * external_host,
                  uint16_t external_port = 1883,
                  const char * external_client_id = nullptr,
                  const char * external_username = nullptr,
                  const char * external_password = nullptr,
                  const char * prefix = "avantmqtt",
                  unsigned long reconnect_interval_millis = 5 * 1000)
        : Server(local_port),
          bridge(*this, external_host, external_port, external_client_id,
                 external_username, external_password, prefix,
                 reconnect_interval_millis) {
        TRACE_FUNCTION;
    }

    virtual void begin() override {
        TRACE_FUNCTION;
        Server::begin();
        bridge.begin();
    }

    virtual void loop() override {
        TRACE_FUNCTION;
        Server::loop();
        bridge.loop();
    }

    bool add_bridged_client(const char * client_id) {
        return bridge.add_bridged_client(client_id);
    }
    bool remove_bridged_client(const char * client_id) {
        return bridge.remove_bridged_client(client_id);
    }
    void clear_bridged_clients() { bridge.clear_bridged_clients(); }

    bool add_exclude_filter(const char * filter) {
        return bridge.add_exclude_filter(filter);
    }
    bool remove_exclude_filter(const char * filter) {
        return bridge.remove_exclude_filter(filter);
    }
    void clear_exclude_filters() { bridge.clear_exclude_filters(); }

    void set_bridge_prefix(const char * prefix) {
        bridge.set_prefix(prefix);
    }
    const String & get_bridge_prefix() const { return bridge.get_prefix(); }

    bool bridge_connected() { return bridge.ext_connected(); }
    const BridgeStats & get_bridge_stats() const {
        return bridge.get_stats();
    }
    void reset_bridge_stats() { bridge.reset_stats(); }
};

}  // namespace AvantMQTT
