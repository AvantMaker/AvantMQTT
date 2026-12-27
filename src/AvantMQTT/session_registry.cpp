#include "session_registry.h"

#include "debug.h"

namespace AvantMQTT {

SessionRegistry::SessionRegistry()
    : used_count(0), dropped(0), last_sweep(millis()) {
    TRACE_FUNCTION;
}

SessionRegistry::~SessionRegistry() {
    TRACE_FUNCTION;
    for (Session & session : sessions) {
        if (session.used) {
            destroy_session(session);
        }
    }
}

void SessionRegistry::delete_subscriptions(
    Subscriber::Subscription * head) {
    while (head) {
        Subscriber::Subscription * next = head->next;
        delete head;
        head = next;
    }
}

void SessionRegistry::destroy_session(Session & session) {
    for (QueuedMessage & message : session.queue) {
        if (message.used) {
            free(message.payload);
            message.payload = nullptr;
            message.used = false;
        }
    }
    if (session.subscriptions) {
        delete_subscriptions(session.subscriptions);
        session.subscriptions = nullptr;
    }
    session.client_id = String();
    session.queue_head = 0;
    session.queue_count = 0;
    session.used = false;
    --used_count;
}

int SessionRegistry::find_index(const char * client_id) const {
    for (size_t i = 0; i < AVANTMQTT_MAX_PERSISTENT_SESSIONS; ++i) {
        if (sessions[i].used && sessions[i].client_id == client_id) {
            return (int)i;
        }
    }
    return -1;
}

int SessionRegistry::alloc_session() {
    for (size_t i = 0; i < AVANTMQTT_MAX_PERSISTENT_SESSIONS; ++i) {
        if (!sessions[i].used) {
            return (int)i;
        }
    }

    // Table full: evict the least recently used session (LRU).
    int oldest = 0;
    for (size_t i = 1; i < AVANTMQTT_MAX_PERSISTENT_SESSIONS; ++i) {
        if (sessions[i].last_seen < sessions[oldest].last_seen) {
            oldest = (int)i;
        }
    }
    destroy_session(sessions[oldest]);
    ++dropped;
    return oldest;
}

bool SessionRegistry::has(const char * client_id) const {
    TRACE_FUNCTION;
    return find_index(client_id) >= 0;
}

void SessionRegistry::save(const char * client_id, Subscriber & from) {
    TRACE_FUNCTION;

    int index = find_index(client_id);
    if (index >= 0) {
        // A stale session with the same id exists: replace it.
        destroy_session(sessions[index]);
    } else {
        index = alloc_session();
    }

    Session & session = sessions[index];
    session.used = true;
    session.client_id = String(client_id);
    session.subscriptions = from.take_subscriptions();
    session.queue_head = 0;
    session.queue_count = 0;
    session.last_seen = millis();
    ++used_count;
}

SessionRegistry::Session * SessionRegistry::take(const char * client_id,
                                                 Subscriber & to) {
    TRACE_FUNCTION;
    const int index = find_index(client_id);
    if (index < 0) {
        return nullptr;
    }

    Session & session = sessions[index];
    to.adopt_subscriptions(session.subscriptions);
    session.subscriptions = nullptr;
    session.last_seen = millis();
    return &session;
}

void SessionRegistry::erase(const char * client_id) {
    TRACE_FUNCTION;
    const int index = find_index(client_id);
    if (index >= 0) {
        destroy_session(sessions[index]);
    }
}

void SessionRegistry::queue_push(Session & session, const char * topic,
                                 const uint8_t * payload, size_t size,
                                 uint8_t qos, bool retain) {
    if (size > AVANTMQTT_MAX_QUEUED_PAYLOAD) {
        ++dropped;
        return;
    }

    uint8_t * buffer = (uint8_t *)malloc(size ? size : 1);
    if (!buffer) {
        ++dropped;
        return;
    }
    if (size) {
        memcpy(buffer, payload, size);
    }

    // Overflow policy: drop the oldest message to make room.
    if (session.queue_count >= AVANTMQTT_MAX_SESSION_QUEUE) {
        queue_pop(session);
        ++dropped;
    }

    const size_t tail =
        (session.queue_head + session.queue_count) %
        AVANTMQTT_MAX_SESSION_QUEUE;
    QueuedMessage & slot = session.queue[tail];
    slot.topic = String(topic);
    slot.payload = buffer;
    slot.size = size;
    slot.qos = qos;
    slot.retain = retain;
    slot.used = true;
    ++session.queue_count;
    session.last_seen = millis();
}

void SessionRegistry::queue_pop(Session & session) {
    QueuedMessage & slot = session.queue[session.queue_head];
    free(slot.payload);
    slot.payload = nullptr;
    slot.topic = String();
    slot.used = false;
    session.queue_head =
        (session.queue_head + 1) % AVANTMQTT_MAX_SESSION_QUEUE;
    --session.queue_count;
}

void SessionRegistry::enqueue(const char * topic, const uint8_t * payload,
                              size_t size, uint8_t qos, bool retain) {
    TRACE_FUNCTION;

#if !AVANTMQTT_QUEUE_QOS0
    if (qos == 0) {
        // QoS 0 offline queueing is disabled by default.
        return;
    }
#endif

    for (Session & session : sessions) {
        if (!session.used) {
            continue;
        }

        bool matches = false;
        for (const Subscriber::Subscription * s = session.subscriptions;
             s && !matches; s = s->next) {
            if (Subscriber::topic_matches(s->topic.c_str(), topic)) {
                matches = true;
            }
        }

        if (matches) {
            queue_push(session, topic, payload, size, qos, retain);
        }
    }
}

void SessionRegistry::flush(Session & session,
                            SessionMessageReceiver & receiver) {
    TRACE_FUNCTION;
    while (session.queue_count) {
        const QueuedMessage & head_message =
            session.queue[session.queue_head];
        if (!receiver.deliver_queued(head_message.topic.c_str(),
                                     head_message.payload, head_message.size,
                                     head_message.qos, head_message.retain)) {
            // The client could not accept the message; retry next loop.
            return;
        }
        queue_pop(session);
    }
}

void SessionRegistry::sweep() {
    TRACE_FUNCTION;

    const unsigned long now = millis();
    if (now - last_sweep < AVANTMQTT_SESSION_SWEEP_INTERVAL_MILLIS) {
        return;
    }
    last_sweep = now;

    for (Session & session : sessions) {
        if (session.used &&
            (now - session.last_seen >= AVANTMQTT_SESSION_TTL_MILLIS)) {
            destroy_session(session);
        }
    }
}

}  // namespace AvantMQTT
