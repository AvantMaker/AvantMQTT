#pragma once

#include <Arduino.h>

#include "config.h"
#include "subscriber.h"

namespace AvantMQTT {

// Implemented by Server::Client to receive messages replayed from an offline
// queue after a clean_session=0 reconnect.
class SessionMessageReceiver {
public:
    virtual ~SessionMessageReceiver() {}

    // Deliver one queued message.  Returning false leaves the message at the
    // queue head so delivery is retried on the next loop().
    virtual bool deliver_queued(const char * topic, const uint8_t * payload,
                                size_t size, uint8_t qos, bool retain) = 0;
};

// Bounded registry of persistent MQTT sessions (clean_session=0 clients).
// Each session owns the client's subscription list and a ring buffer of
// messages published while the client was offline.
class SessionRegistry {
public:
    struct QueuedMessage {
        String topic;
        uint8_t * payload;
        size_t size;
        uint8_t qos;
        bool retain;
        bool used;

        QueuedMessage()
            : payload(nullptr), size(0), qos(0), retain(false), used(false) {}
    };

    struct Session {
        String client_id;
        Subscriber::Subscription * subscriptions;
        QueuedMessage queue[AVANTMQTT_MAX_SESSION_QUEUE];
        size_t queue_head;
        size_t queue_count;
        unsigned long last_seen;
        bool used;

        Session()
            : subscriptions(nullptr),
              queue_head(0),
              queue_count(0),
              last_seen(0),
              used(false) {}
    };

    SessionRegistry();
    ~SessionRegistry();

    // Persist the state of a disconnecting clean_session=0 client: its
    // subscription list ownership is moved into the session.
    void save(const char * client_id, Subscriber & from);

    bool has(const char * client_id) const;

    // Move a stored session's subscriptions back into the reconnecting
    // client.  Returns the session so the caller can flush the offline queue
    // and then call erase(); returns null when no session exists.
    Session * take(const char * client_id, Subscriber & to);

    // Destroy a session and everything it owns.
    void erase(const char * client_id);

    // Queue the message for every offline session whose subscriptions match
    // the topic, subject to the QoS rules and size limits.
    void enqueue(const char * topic, const uint8_t * payload, size_t size,
                 uint8_t qos, bool retain);

    // Replay the session's queued messages in order through the receiver.
    // Stops early when the receiver refuses a message.
    void flush(Session & session, SessionMessageReceiver & receiver);

    // Destroy sessions whose TTL expired.  Call periodically from the broker
    // loop.
    void sweep();

    size_t count() const { return used_count; }
    size_t dropped_count() const { return dropped; }

private:
    Session sessions[AVANTMQTT_MAX_PERSISTENT_SESSIONS];
    size_t used_count;
    size_t dropped;
    unsigned long last_sweep;

    int find_index(const char * client_id) const;
    int alloc_session();
    void destroy_session(Session & session);
    void queue_push(Session & session, const char * topic,
                    const uint8_t * payload, size_t size, uint8_t qos,
                    bool retain);
    void queue_pop(Session & session);
    void delete_subscriptions(Subscriber::Subscription * head);
};

}  // namespace AvantMQTT
