#pragma once

#include <Arduino.h>

#include <functional>

#include "config.h"

namespace AvantMQTT {

class IncomingPacket;

class Subscriber {
public:
    // Public so the persistent session registry can move subscription lists
    // between disconnected and reconnecting clients.
    struct Subscription {
        Subscription(const String & topic) : topic(topic), next(nullptr) {}
        Subscription(const Subscription &) = delete;
        Subscription & operator=(const Subscription &) = delete;

        virtual ~Subscription() {}

        const String topic;
        Subscription * next;
    };

    typedef const Subscription * SubscriptionId;

    Subscriber();

    virtual ~Subscriber();

    static bool topic_matches(const char * topic_filter, const char * topic);
    static bool is_valid_topic_filter(const char * topic_filter);
    static String get_topic_element(const char * topic, size_t index);
    static String get_topic_element(const String & topic, size_t index);

    const char * get_subscription_pattern(SubscriptionId id) const;

    SubscriptionId get_subscription(const char * topic) const;

    virtual SubscriptionId subscribe(const String & topic_filter) = 0;

    virtual bool unsubscribe(const String & topic_filter);

    virtual bool unsubscribe(SubscriptionId id);

    // Detach the whole subscription list (ownership transferred to the
    // caller).  Used when handing sessions over to the SessionRegistry.
    Subscription * take_subscriptions() {
        Subscription * const head = subscriptions;
        subscriptions = nullptr;
        return head;
    }

    // Take ownership of a subscription list previously detached with
    // take_subscriptions().  Any current subscriptions are kept.
    void adopt_subscriptions(Subscription * head) {
        if (!head) {
            return;
        }
        Subscription * tail = head;
        while (tail->next) {
            tail = tail->next;
        }
        tail->next = subscriptions;
        subscriptions = head;
    }

    const Subscription * first_subscription() const { return subscriptions; }

protected:
    void insert_subscription(Subscription * subscription);

    Subscription * subscriptions;
};

class SubscribedMessageListener : public Subscriber {
public:
    // NOTE: None of the callback functions use const arguments for wider
    // compatibility.  It's still OK (and recommended) to use callbacks which
    // take const arguments.  Similarly with Strings.
    typedef std::function<void(char * topic, IncomingPacket & packet)>
        MessageCallback;

    virtual SubscriptionId subscribe(const String & topic_filter) override;
    virtual SubscriptionId subscribe(const String & topic_filter,
                                     MessageCallback callback);

    SubscriptionId subscribe(
        const String & topic_filter,
        std::function<void(char * topic, void *, size_t)> callback,
        size_t max_size = AVANTMQTT_MAX_MESSAGE_SIZE);

    SubscriptionId subscribe(const String & topic_filter,
                             std::function<void(char *, char *)> callback,
                             size_t max_size = AVANTMQTT_MAX_MESSAGE_SIZE);
    SubscriptionId subscribe(const String & topic_filter,
                             std::function<void(void *, size_t)> callback,
                             size_t max_size = AVANTMQTT_MAX_MESSAGE_SIZE);
    SubscriptionId subscribe(const String & topic_filter,
                             std::function<void(char *)> callback,
                             size_t max_size = AVANTMQTT_MAX_MESSAGE_SIZE);

    virtual void on_extra_message(const char * topic, IncomingPacket & packet) {
    }
    virtual void on_message_too_big(const char * topic,
                                    IncomingPacket & packet) {}

protected:
    void fire_message_callbacks(const char * topic, IncomingPacket & packet);

    class SubscriptionWithCallback : public Subscriber::Subscription {
    public:
        SubscriptionWithCallback(const String & topic, MessageCallback callback)
            : Subscription(topic), callback(std::move(callback)) {}

        const MessageCallback callback;
    };
};

}  // namespace AvantMQTT
