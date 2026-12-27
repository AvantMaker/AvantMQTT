#include "retained_store.h"

#include "debug.h"

namespace AvantMQTT {

RetainedStore::RetainedStore() : used_count(0), dropped(0) {
    TRACE_FUNCTION;
}

RetainedStore::~RetainedStore() {
    TRACE_FUNCTION;
    clear();
}

void RetainedStore::release_entry(Entry & entry) {
    if (entry.payload) {
        free(entry.payload);
        entry.payload = nullptr;
    }
    entry.topic = String();
    entry.size = 0;
    if (entry.used) {
        entry.used = false;
        --used_count;
    }
}

void RetainedStore::clear() {
    TRACE_FUNCTION;
    for (Entry & entry : entries) {
        if (entry.used) {
            release_entry(entry);
        }
    }
}

int RetainedStore::find_entry(const char * topic) const {
    for (size_t i = 0; i < AVANTMQTT_MAX_RETAINED_MESSAGES; ++i) {
        if (entries[i].used && entries[i].topic == topic) {
            return (int)i;
        }
    }
    return -1;
}

int RetainedStore::alloc_entry() {
    for (size_t i = 0; i < AVANTMQTT_MAX_RETAINED_MESSAGES; ++i) {
        if (!entries[i].used) {
            return (int)i;
        }
    }
    return -1;
}

bool RetainedStore::store(const char * topic, const uint8_t * payload,
                          size_t size) {
    TRACE_FUNCTION;

    const int existing = find_entry(topic);

    // Zero-length retained payload removes the retained entry.
    if (size == 0) {
        if (existing >= 0) {
            release_entry(entries[existing]);
        }
        return true;
    }

    if (size > AVANTMQTT_MAX_RETAINED_PAYLOAD_SIZE) {
        // Too big to retain.  Count it as dropped; normal forwarding still
        // happens in the broker routing path.
        ++dropped;
        return false;
    }

    int index = existing;
    if (index < 0) {
        index = alloc_entry();
        if (index < 0) {
            ++dropped;
            return false;
        }
    }

    Entry & entry = entries[index];
    uint8_t * buffer = (uint8_t *)malloc(size);
    if (!buffer) {
        ++dropped;
        if (existing < 0) {
            return false;
        }
        return false;
    }
    memcpy(buffer, payload, size);

    if (existing >= 0) {
        // Replace the old payload in place.
        free(entry.payload);
    } else {
        entry.used = true;
        entry.topic = String(topic);
        ++used_count;
    }
    entry.payload = buffer;
    entry.size = size;
    return true;
}

void RetainedStore::deliver_matching(const char * topic_filter,
                                     RetainedReceiver & receiver) {
    TRACE_FUNCTION;
    for (Entry & entry : entries) {
        if (entry.used &&
            Subscriber::topic_matches(topic_filter, entry.topic.c_str())) {
            receiver.deliver_retained(entry.topic.c_str(), entry.payload,
                                      entry.size);
        }
    }
}

}  // namespace AvantMQTT
