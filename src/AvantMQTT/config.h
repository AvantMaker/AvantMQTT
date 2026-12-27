#pragma once

#include <Arduino.h>

// ---------------------------------------------------------------------------
// AvantMQTT compile-time configuration.
//
// Every constant below can be overridden by passing a -D flag to the compiler
// or by defining the macro before including AvantMQTT.h.  All enhanced
// features use bounded, fixed-size storage so the steady-state RAM usage is
// predictable (see the design document, section 6).
// ---------------------------------------------------------------------------

// --- Protocol limits (inherited from PicoMQTT, renamed) -------------------

#ifndef AVANTMQTT_MAX_TOPIC_SIZE
#define AVANTMQTT_MAX_TOPIC_SIZE 256
#endif

#ifndef AVANTMQTT_MAX_MESSAGE_SIZE
#define AVANTMQTT_MAX_MESSAGE_SIZE 1024
#endif

#ifndef AVANTMQTT_MAX_CLIENT_ID_SIZE
// The MQTT standard requires brokers to accept client ids of 1-23 chars, but
// longer client IDs are allowed too.
#define AVANTMQTT_MAX_CLIENT_ID_SIZE 64
#endif

#ifndef AVANTMQTT_MAX_USERPASS_SIZE
#define AVANTMQTT_MAX_USERPASS_SIZE 256
#endif

#ifndef AVANTMQTT_MAX_SUBSCRIPTIONS_PER_PACKET
#define AVANTMQTT_MAX_SUBSCRIPTIONS_PER_PACKET 256
#endif

#ifndef AVANTMQTT_OUTGOING_BUFFER_SIZE
#define AVANTMQTT_OUTGOING_BUFFER_SIZE 128
#endif

#ifdef ESP32
// Uncomment this define to make AvantMQTT compatible with framework variants
// which have extra Client::connect methods which accept a timeout parameter.
// #define AVANTMQTT_EXTRA_CONNECT_METHODS
#endif

// #define AVANTMQTT_DEBUG
// #define AVANTMQTT_DEBUG_TRACE_FUNCTIONS

// --- Broker guards ---------------------------------------------------------

// Maximum number of simultaneously connected local clients.  New TCP
// connections are closed immediately once the limit is reached.
#ifndef AVANTMQTT_MAX_CLIENTS
#define AVANTMQTT_MAX_CLIENTS 8
#endif

// Per-connection table of unacknowledged QoS 1 message ids.  When full, QoS 1
// deliveries to that client degrade to QoS 0 (liveness over reliability).
#ifndef AVANTMQTT_MAX_PENDING_ACKS
#define AVANTMQTT_MAX_PENDING_ACKS 8
#endif

// Per-connection window of recently seen inbound QoS 1 message ids, used to
// answer retransmitted (DUP) PUBLISH packets with a duplicate PUBACK without
// forwarding the message twice.
#ifndef AVANTMQTT_PUBLISHER_DEDUP_SIZE
#define AVANTMQTT_PUBLISHER_DEDUP_SIZE 8
#endif

// Payloads larger than this bypass the enhanced buffered routing path and use
// the PicoMQTT-style streaming QoS 0 broadcast.  They are not retained, not
// queued for offline sessions and not bridged (design document, section 12.3).
#ifndef AVANTMQTT_MAX_ROUTED_PAYLOAD
#define AVANTMQTT_MAX_ROUTED_PAYLOAD 512
#endif

// --- Will messages ---------------------------------------------------------

#ifndef AVANTMQTT_MAX_WILL_PAYLOAD_SIZE
#define AVANTMQTT_MAX_WILL_PAYLOAD_SIZE 128
#endif

// --- Retained message store ------------------------------------------------

#ifndef AVANTMQTT_MAX_RETAINED_MESSAGES
#define AVANTMQTT_MAX_RETAINED_MESSAGES 16
#endif

#ifndef AVANTMQTT_MAX_RETAINED_PAYLOAD_SIZE
#define AVANTMQTT_MAX_RETAINED_PAYLOAD_SIZE 512
#endif

// --- Persistent sessions / offline queues ---------------------------------

#ifndef AVANTMQTT_MAX_PERSISTENT_SESSIONS
#define AVANTMQTT_MAX_PERSISTENT_SESSIONS 4
#endif

#ifndef AVANTMQTT_MAX_SESSION_QUEUE
#define AVANTMQTT_MAX_SESSION_QUEUE 8
#endif

#ifndef AVANTMQTT_MAX_QUEUED_PAYLOAD
#define AVANTMQTT_MAX_QUEUED_PAYLOAD 256
#endif

// Offline sessions older than this are destroyed.
#ifndef AVANTMQTT_SESSION_TTL_MILLIS
#define AVANTMQTT_SESSION_TTL_MILLIS (15UL * 60UL * 1000UL)
#endif

// How often the session TTL sweep runs from Server::loop().
#ifndef AVANTMQTT_SESSION_SWEEP_INTERVAL_MILLIS
#define AVANTMQTT_SESSION_SWEEP_INTERVAL_MILLIS (60UL * 1000UL)
#endif

// Whether QoS 0 messages are queued for offline sessions (QoS 1 always is).
#ifndef AVANTMQTT_QUEUE_QOS0
#define AVANTMQTT_QUEUE_QOS0 0
#endif

// --- Bridge ----------------------------------------------------------------

// QoS used on the local <-> external broker hop.
#ifndef AVANTMQTT_BRIDGE_QOS
#define AVANTMQTT_BRIDGE_QOS 1
#endif

#ifndef AVANTMQTT_MAX_PREFIX_SIZE
#define AVANTMQTT_MAX_PREFIX_SIZE 32
#endif

// Loop-prevention fingerprint ring buffer.
#ifndef AVANTMQTT_DEDUP_WINDOW_SIZE
#define AVANTMQTT_DEDUP_WINDOW_SIZE 16
#endif

// Bound FIFO queue of messages waiting to be published to the external
// broker.
#ifndef AVANTMQTT_BRIDGE_QUEUE_SIZE
#define AVANTMQTT_BRIDGE_QUEUE_SIZE 16
#endif

#ifndef AVANTMQTT_MAX_BRIDGE_PAYLOAD
#define AVANTMQTT_MAX_BRIDGE_PAYLOAD 512
#endif

// Maximum number of messages drained from the bridge queue per loop().
#ifndef AVANTMQTT_BRIDGE_DRAIN_PER_LOOP
#define AVANTMQTT_BRIDGE_DRAIN_PER_LOOP 4
#endif

#ifndef AVANTMQTT_BRIDGE_MAX_BRIDGED
#define AVANTMQTT_BRIDGE_MAX_BRIDGED 8
#endif

#ifndef AVANTMQTT_BRIDGE_MAX_EXCLUDES
#define AVANTMQTT_BRIDGE_MAX_EXCLUDES 8
#endif

// Maximum number of distinct mirrored topic filters (reference counted).
#ifndef AVANTMQTT_BRIDGE_MAX_MIRROR_SUBS
#define AVANTMQTT_BRIDGE_MAX_MIRROR_SUBS 16
#endif
