#pragma once

#include <Arduino.h>

#include "config.h"
#include "subscriber.h"

namespace AvantMQTT {

// Implemented by Server::Client to receive retained messages matched against
// a newly accepted subscription filter.
class RetainedReceiver {
public:
    virtual ~RetainedReceiver() {}
    virtual void deliver_retained(const char * topic,
                                  const uint8_t * payload, size_t size) = 0;
};

// Bounded fixed-capacity store of retained MQTT messages.  Payload buffers
// are allocated on demand on the heap, but both the entry count and the
// per-message size are hard-limited, so the total memory stays bounded.
class RetainedStore {
public:
    struct Entry {
        String topic;
        uint8_t * payload;
        size_t size;
        bool used;

        Entry() : payload(nullptr), size(0), used(false) {}
    };

    RetainedStore();
    ~RetainedStore();

    // Process a retained PUBLISH.  A zero-length payload deletes the stored
    // entry for the topic (MQTT standard).  Returns false when the message
    // could not be stored because the table was full (the message is still
    // forwarded normally).
    bool store(const char * topic, const uint8_t * payload, size_t size);

    // Deliver every retained entry whose topic matches the given filter to
    // the receiver, with the retain flag set.
    void deliver_matching(const char * topic_filter,
                          RetainedReceiver & receiver);

    void clear();

    size_t count() const { return used_count; }
    size_t dropped_count() const { return dropped; }

private:
    Entry entries[AVANTMQTT_MAX_RETAINED_MESSAGES];
    size_t used_count;
    size_t dropped;

    int find_entry(const char * topic) const;
    int alloc_entry();
    void release_entry(Entry & entry);
};

}  // namespace AvantMQTT
