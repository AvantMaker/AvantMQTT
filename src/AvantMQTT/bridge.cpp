#include "bridge.h"

#include "debug.h"

namespace {

// External client id for the bridge: the requested one if given, otherwise a
// per-device unique default ("avantmqtt-bridge-<mac-suffix>") so that
// multiple bridges of different users on the same external broker cannot
// take over each other's session via MQTT client-id takeover.
String make_bridge_client_id(const char * requested) {
    if (requested && requested[0]) {
        return String(requested);
    }
    char suffix[9] = {0};
    snprintf(suffix, sizeof(suffix), "%06x",
             (uint32_t)(ESP.getEfuseMac() & 0xffffffu));
    return String("avantmqtt-bridge-") + suffix;
}

}  // namespace

namespace AvantMQTT {

Bridge::Bridge(Server & server, const char * external_host,
               uint16_t external_port, const char * external_client_id,
               const char * external_username, const char * external_password,
               const char * prefix,
               unsigned long reconnect_interval_millis)
    : ext(external_host, external_port,
          make_bridge_client_id(external_client_id).c_str(),
          external_username, external_password, reconnect_interval_millis),
      server(server),
      prefix(prefix),
      bridged_count(0),
      excludes_count(0),
      queue_head(0),
      queue_count(0),
      dedup_pos(0),
      started(false) {
    TRACE_FUNCTION;

    // System topics are excluded from bridging by default.
    add_exclude_filter("$SYS/#");
    server.set_bridge_hook(this);
}

Bridge::~Bridge() {
    while (queue_count) {
        queue_pop();
    }
}

void Bridge::begin() {
    TRACE_FUNCTION;
    if (started) {
        return;
    }
    started = true;

    // No automatic will or birth message here: each application must set
    // ext.will / ext.connected_callback itself so that bridges of different
    // users never share the same status topic on an external broker.
}

// --- configuration ---------------------------------------------------------

bool Bridge::add_bridged_client(const char * client_id) {
    TRACE_FUNCTION;
    if (!client_id || !client_id[0]) {
        return false;
    }
    for (size_t i = 0; i < bridged_count; ++i) {
        if (bridged[i] == client_id) {
            return true;
        }
    }
    if (bridged_count >= AVANTMQTT_BRIDGE_MAX_BRIDGED) {
        return false;
    }
    bridged[bridged_count++] = String(client_id);
    return true;
}

void Bridge::clear_bridged_clients() {
    TRACE_FUNCTION;
    bridged_count = 0;
}

bool Bridge::remove_bridged_client(const char * client_id) {
    TRACE_FUNCTION;
    for (size_t i = 0; i < bridged_count; ++i) {
        if (bridged[i] == client_id) {
            for (size_t j = i; j + 1 < bridged_count; ++j) {
                bridged[j] = bridged[j + 1];
            }
            --bridged_count;
            return true;
        }
    }
    return false;
}

bool Bridge::is_bridged(const char * client_id) const {
    TRACE_FUNCTION;
    for (size_t i = 0; i < bridged_count; ++i) {
        if (bridged[i] == client_id) {
            return true;
        }
    }
    return false;
}

bool Bridge::add_exclude_filter(const char * filter) {
    TRACE_FUNCTION;
    if (!filter || !filter[0] ||
        !Subscriber::is_valid_topic_filter(filter)) {
        return false;
    }
    for (size_t i = 0; i < excludes_count; ++i) {
        if (excludes[i] == filter) {
            return true;
        }
    }
    if (excludes_count >= AVANTMQTT_BRIDGE_MAX_EXCLUDES) {
        return false;
    }
    excludes[excludes_count++] = String(filter);
    return true;
}

void Bridge::clear_exclude_filters() {
    TRACE_FUNCTION;
    excludes_count = 0;
}

bool Bridge::remove_exclude_filter(const char * filter) {
    TRACE_FUNCTION;
    for (size_t i = 0; i < excludes_count; ++i) {
        if (excludes[i] == filter) {
            for (size_t j = i; j + 1 < excludes_count; ++j) {
                excludes[j] = excludes[j + 1];
            }
            --excludes_count;
            return true;
        }
    }
    return false;
}

bool Bridge::is_excluded(const char * topic) const {
    TRACE_FUNCTION;
    for (size_t i = 0; i < excludes_count; ++i) {
        if (Subscriber::topic_matches(excludes[i].c_str(), topic)) {
            return true;
        }
    }
    return false;
}

void Bridge::set_prefix(const char * new_prefix) {
    TRACE_FUNCTION;
    if (new_prefix && new_prefix[0] &&
        strlen(new_prefix) <= AVANTMQTT_MAX_PREFIX_SIZE) {
        prefix = String(new_prefix);
    }
}

void Bridge::reset_stats() {
    TRACE_FUNCTION;
    stats = BridgeStats();
}

// --- topic mapping ---------------------------------------------------------

bool Bridge::build_external_topic(String & out,
                                  const char * local_topic) const {
    TRACE_FUNCTION;
    out = prefix + "/" + String(local_topic);
    if (out.length() > AVANTMQTT_MAX_TOPIC_SIZE) {
        return false;
    }
    return true;
}

bool Bridge::build_local_topic(String & out, const char * ext_topic) const {
    TRACE_FUNCTION;
    const String expected = prefix + "/";
    if (strncmp(ext_topic, expected.c_str(), expected.length()) != 0) {
        return false;
    }
    out = String(ext_topic + expected.length());
    return out.length() > 0;
}

// --- outgoing queue --------------------------------------------------------

void Bridge::enqueue_outgoing(const char * ext_topic,
                              const uint8_t * payload, size_t size,
                              bool retain) {
    TRACE_FUNCTION;

    if (size > AVANTMQTT_MAX_BRIDGE_PAYLOAD) {
        ++stats.dropped_count;
        return;
    }

    if (queue_count >= AVANTMQTT_BRIDGE_QUEUE_SIZE) {
        // Bounded FIFO: reject the newest message and count the loss.
        ++stats.dropped_count;
        return;
    }

    uint8_t * buffer = (uint8_t *)malloc(size ? size : 1);
    if (!buffer) {
        ++stats.dropped_count;
        return;
    }
    if (size) {
        memcpy(buffer, payload, size);
    }

    const size_t tail =
        (queue_head + queue_count) % AVANTMQTT_BRIDGE_QUEUE_SIZE;
    QueueEntry & slot = queue[tail];
    slot.ext_topic = String(ext_topic);
    slot.payload = buffer;
    slot.size = size;
    slot.retain = retain;
    slot.used = true;
    ++queue_count;
}

void Bridge::queue_pop() {
    TRACE_FUNCTION;
    if (!queue_count) {
        return;
    }
    QueueEntry & slot = queue[queue_head];
    free(slot.payload);
    slot.payload = nullptr;
    slot.ext_topic = String();
    slot.used = false;
    queue_head = (queue_head + 1) % AVANTMQTT_BRIDGE_QUEUE_SIZE;
    --queue_count;
}

void Bridge::drain_queue() {
    TRACE_FUNCTION;

    if (!ext.connected()) {
        return;
    }

    for (size_t drained = 0;
         drained < AVANTMQTT_BRIDGE_DRAIN_PER_LOOP && queue_count;
         ++drained) {
        QueueEntry & slot = queue[queue_head];

        // Record the fingerprint before publishing so an echoed copy coming
        // back from the external broker is recognised and dropped.
        const uint32_t hash =
            compute_topic_hash(slot.ext_topic.c_str());
        const uint16_t crc = compute_crc16(slot.payload, slot.size);
        remember_fingerprint(hash, (uint16_t)slot.size, crc);

        const bool ok = ext.publish(slot.ext_topic.c_str(),
                                    (const void *)slot.payload, slot.size,
                                    AVANTMQTT_BRIDGE_QOS, slot.retain);
        if (!ok) {
            // External connection trouble: keep the message at the head and
            // retry on the next loop instead of blocking forever.
            return;
        }

        ++stats.out_count;
        queue_pop();
    }
}

// --- inbound messages ------------------------------------------------------

void Bridge::on_ext_message(char * topic, IncomingPacket & packet) {
    TRACE_FUNCTION;

    ++stats.in_count;

    const uint8_t qos = ((packet.get_flags() >> 1) & 0b11) > 0 ? 1 : 0;
    const bool retain = packet.get_flags() & 0b1;

    const size_t payload_size = packet.get_remaining_size();
    if (payload_size > AVANTMQTT_MAX_ROUTED_PAYLOAD) {
        ++stats.dropped_count;
        return;
    }

    uint8_t buffer[payload_size ? payload_size : 1];
    if (payload_size &&
        packet.read(buffer, payload_size) != (int)payload_size) {
        return;
    }

    String local_topic;
    if (!build_local_topic(local_topic, topic) ||
        is_excluded(local_topic.c_str())) {
        return;
    }

    // Loop prevention: an external message whose fingerprint was recorded
    // when we published it is an echo and must not re-enter the local broker.
    const uint32_t hash = compute_topic_hash(topic);
    const uint16_t crc = compute_crc16(buffer, payload_size);
    if (fingerprint_seen(hash, (uint16_t)payload_size, crc)) {
        return;
    }

    // source_client_id is null: broker-originated routing, so this message
    // will not be hooked back into the bridge (no forwarding loop).
    server.publish(local_topic.c_str(), (const void *)buffer, payload_size,
                   qos, retain);
}

// --- mirror subscriptions --------------------------------------------------

int Bridge::find_mirror(const char * ext_topic) const {
    TRACE_FUNCTION;
    for (size_t i = 0; i < AVANTMQTT_BRIDGE_MAX_MIRROR_SUBS; ++i) {
        if (mirrors[i].used && mirrors[i].topic == ext_topic) {
            return (int)i;
        }
    }
    return -1;
}

int Bridge::mirror_ref_up(const char * ext_topic) {
    TRACE_FUNCTION;
    int index = find_mirror(ext_topic);
    if (index >= 0) {
        ++mirrors[index].ref_count;
        return index;
    }

    for (size_t i = 0; i < AVANTMQTT_BRIDGE_MAX_MIRROR_SUBS; ++i) {
        if (!mirrors[i].used) {
            mirrors[i].used = true;
            mirrors[i].topic = String(ext_topic);
            mirrors[i].ref_count = 1;

            // Registering on the Client (not BasicClient) makes the
            // subscription part of the resubscribe set after reconnects.
            ext.subscribe(mirrors[i].topic,
                          [this](char * t, IncomingPacket & p) {
                              this->on_ext_message(t, p);
                          });
            return (int)i;
        }
    }

    ++stats.dropped_count;
    return -1;
}

void Bridge::mirror_ref_down(const char * ext_topic) {
    TRACE_FUNCTION;
    const int index = find_mirror(ext_topic);
    if (index < 0) {
        return;
    }

    if (mirrors[index].ref_count > 0) {
        --mirrors[index].ref_count;
    }
    if (mirrors[index].ref_count == 0) {
        ext.unsubscribe(mirrors[index].topic);
        mirrors[index].topic = String();
        mirrors[index].used = false;
    }
}

// --- BridgeHook implementation --------------------------------------------

void Bridge::hook_message(const char * source_client_id, const char * topic,
                          const uint8_t * payload, size_t size, bool retain) {
    TRACE_FUNCTION;

    if (!is_bridged(source_client_id) || is_excluded(topic)) {
        return;
    }

    String ext_topic;
    if (!build_external_topic(ext_topic, topic)) {
        ++stats.dropped_count;
        return;
    }

    enqueue_outgoing(ext_topic.c_str(), payload, size, retain);
}

void Bridge::hook_subscribe(const char * client_id, const char * topic,
                            uint8_t granted_qos) {
    TRACE_FUNCTION;
    (void)granted_qos;

    if (!is_bridged(client_id) || is_excluded(topic)) {
        return;
    }

    String ext_topic;
    if (build_external_topic(ext_topic, topic)) {
        mirror_ref_up(ext_topic.c_str());
    }
}

void Bridge::hook_unsubscribe(const char * client_id, const char * topic) {
    TRACE_FUNCTION;

    if (!is_bridged(client_id) || is_excluded(topic)) {
        return;
    }

    String ext_topic;
    if (build_external_topic(ext_topic, topic)) {
        mirror_ref_down(ext_topic.c_str());
    }
}

void Bridge::hook_client_disconnected(const char * client_id,
                                      bool clean_session) {
    TRACE_FUNCTION;
    (void)client_id;
    (void)clean_session;
    // Mirror subscriptions survive local client disconnects so that traffic
    // keeps flowing while the client is offline (design document, 12.5).
}

// --- loop ------------------------------------------------------------------

void Bridge::loop() {
    TRACE_FUNCTION;
    ext.loop();
    drain_queue();
}

// --- fingerprint helpers ---------------------------------------------------

bool Bridge::fingerprint_seen(uint32_t topic_hash, uint16_t payload_len,
                              uint16_t crc16_value) {
    TRACE_FUNCTION;
    for (size_t i = 0; i < AVANTMQTT_DEDUP_WINDOW_SIZE; ++i) {
        if (dedup_window[i].topic_hash == topic_hash &&
            dedup_window[i].payload_len == payload_len &&
            dedup_window[i].crc16_value == crc16_value) {
            return true;
        }
    }
    return false;
}

void Bridge::remember_fingerprint(uint32_t topic_hash, uint16_t payload_len,
                                  uint16_t crc16_value) {
    TRACE_FUNCTION;
    dedup_window[dedup_pos].topic_hash = topic_hash;
    dedup_window[dedup_pos].payload_len = payload_len;
    dedup_window[dedup_pos].crc16_value = crc16_value;
    dedup_pos = (dedup_pos + 1) % AVANTMQTT_DEDUP_WINDOW_SIZE;
}

uint16_t Bridge::compute_crc16(const uint8_t * data, size_t len) {
    TRACE_FUNCTION;
    uint16_t crc = 0xffff;
    for (size_t i = 0; i < len; ++i) {
        crc ^= (uint16_t)data[i] << 8;
        for (uint8_t bit = 0; bit < 8; ++bit) {
            if (crc & 0x8000) {
                crc = (crc << 1) ^ 0x1021;
            } else {
                crc <<= 1;
            }
        }
    }
    return crc;
}

uint32_t Bridge::compute_topic_hash(const char * topic) {
    TRACE_FUNCTION;
    uint32_t hash = 2166136261u;  // FNV-1a 32-bit offset basis
    for (const char * p = topic; *p; ++p) {
        hash ^= (uint8_t)*p;
        hash *= 16777619u;
    }
    return hash;
}

}  // namespace AvantMQTT
