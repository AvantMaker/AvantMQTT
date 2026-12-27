#include "server.h"

#include <limits>

#include "config.h"
#include "debug.h"

namespace {

// Virtual ::Client fed from a memory buffer, used to dispatch broker-local
// message callbacks.
class BufferClient : public ::Client {
public:
    BufferClient(const void * ptr) : ptr((const char *)ptr) { TRACE_FUNCTION; }

    // these methods are nop dummies
    virtual int connect(IPAddress ip, uint16_t port) override final {
        TRACE_FUNCTION;
        return 0;
    }
    virtual int connect(const char * host, uint16_t port) override final {
        TRACE_FUNCTION;
        return 0;
    }
#ifdef AVANTMQTT_EXTRA_CONNECT_METHODS
    virtual int connect(IPAddress ip, uint16_t port,
                        int32_t timeout) override final {
        TRACE_FUNCTION;
        return 0;
    }
    virtual int connect(const char * host, uint16_t port,
                        int32_t timeout) override final {
        TRACE_FUNCTION;
        return 0;
    }
#endif
    virtual size_t write(const uint8_t * buffer, size_t size) override final {
        TRACE_FUNCTION;
        return 0;
    }
    virtual size_t write(uint8_t value) override final {
        TRACE_FUNCTION;
        return 0;
    }
    virtual void flush() override final { TRACE_FUNCTION; }
    virtual void stop() override final { TRACE_FUNCTION; }

    // these methods are in jasager mode
    virtual int available() override final {
        TRACE_FUNCTION;
        return std::numeric_limits<int>::max();
    }
    virtual operator bool() override final {
        TRACE_FUNCTION;
        return true;
    }
    virtual uint8_t connected() override final {
        TRACE_FUNCTION;
        return true;
    }

    // actual reads implemented here
    virtual int read(uint8_t * buf, size_t size) override {
        memcpy(buf, ptr, size);
        ptr += size;
        return size;
    }

    virtual int read() override final {
        TRACE_FUNCTION;
        uint8_t ret;
        read(&ret, 1);
        return ret;
    }

    virtual int peek() override final {
        TRACE_FUNCTION;
        const int ret = read();
        --ptr;
        return ret;
    }

protected:
    const char * ptr;
};

}  // namespace

namespace AvantMQTT {

// ---------------------------------------------------------------------------
// PrintMux -- legacy streaming broadcast path (oversized messages only)
// ---------------------------------------------------------------------------

Server::PrintMux::PrintMux(Server & server) : server(server) {}

size_t Server::PrintMux::write(uint8_t c) {
    TRACE_FUNCTION;
    for (Client * client = server.clients; client; client = client->next) {
        if (client->subscribed) {
            client->get_print().write(c);
        }
    }
    return 1;
}

size_t Server::PrintMux::write(const uint8_t * buf, size_t size) {
    TRACE_FUNCTION;
    for (Client * client = server.clients; client; client = client->next) {
        if (client->subscribed) {
            client->get_print().write(buf, size);
        }
    }
    return size;
}

void Server::PrintMux::flush() {
    TRACE_FUNCTION;
    for (Client * client = server.clients; client; client = client->next) {
        if (client->subscribed) {
            client->get_print().flush();
        }
    }
}

// ---------------------------------------------------------------------------
// Server::Client
// ---------------------------------------------------------------------------

Server::Client::Client(Server & server, ::Client * client)
    : SocketOwner(client),
      Connection(*socket, 0, server.socket_timeout_millis),
      next(nullptr),
      subscribed(false),
      clean_session(true),
      graceful_disconnect(false),
      connect_accepted(false),
      server(server),
      client_id("<unknown>"),
      incoming_seen_pos(0) {
    TRACE_FUNCTION;

    for (size_t i = 0; i < AVANTMQTT_MAX_PENDING_ACKS; ++i) {
        pending_acks[i] = 0;
    }
    for (size_t i = 0; i < AVANTMQTT_PUBLISHER_DEDUP_SIZE; ++i) {
        incoming_seen[i] = 0;
    }

    wait_for_reply(Packet::CONNECT, [this](IncomingPacket & packet) {
        TRACE_FUNCTION;

        auto connack = [this](bool session_present, ConnectReturnCode crc) {
            TRACE_FUNCTION;
            auto reply = build_packet(Packet::CONNACK, 0, 2);
            reply.write_u8(session_present ? 1 : 0);
            reply.write_u8(crc);
            reply.send();
            if (crc != CRC_ACCEPTED) {
                Connection::client.stop();
            }
        };

        {
            // MQTT protocol identifier
            char buf[4];

            if (packet.read_u16() != 4) {
                on_protocol_violation();
                return;
            }

            packet.read((uint8_t *)buf, 4);

            if (memcmp(buf, "MQTT", 4) != 0) {
                on_protocol_violation();
                return;
            }
        }

        const uint8_t protocol_level = packet.read_u8();
        if (protocol_level != 4) {
            on_protocol_violation();
            return;
        }

        const uint8_t connect_flags = packet.read_u8();
        const bool has_user = connect_flags & (1 << 7);
        const bool has_pass = connect_flags & (1 << 6);
        const bool will_retain = connect_flags & (1 << 5);
        const uint8_t will_qos = (connect_flags >> 3) & 0b11;
        const bool has_will = connect_flags & (1 << 2);
        clean_session = connect_flags & (1 << 1);

        // will_qos == 2 is legal MQTT 3.1.1: accepted and stored as QoS 1
        // (per-hop downgrade).  will_qos == 3 is a protocol violation, as
        // is any will QoS/retain flag without the will flag itself.
        if ((has_pass && !has_user) || (will_qos == 3) ||
            (!has_will && ((will_qos > 0) || will_retain))) {
            on_protocol_violation();
            return;
        }

        const unsigned long keep_alive_seconds = packet.read_u16();
        keep_alive_millis = keep_alive_seconds
                                ? (keep_alive_seconds * 1000 +
                                   this->server.keep_alive_tolerance_millis)
                                : 0;

        {
            const size_t client_id_size = packet.read_u16();
            if (client_id_size > AVANTMQTT_MAX_CLIENT_ID_SIZE) {
                connack(false, CRC_IDENTIFIER_REJECTED);
                return;
            }

            char client_id_buffer[client_id_size + 1];
            packet.read_string(client_id_buffer, client_id_size);
            client_id = client_id_buffer;
        }

        // MQTT 3.1.1: an empty client id is only legal with clean session.
        if (client_id.isEmpty() && !clean_session) {
            connack(false, CRC_IDENTIFIER_REJECTED);
            return;
        }

        if (client_id.isEmpty()) {
            client_id = String((unsigned int)(this), HEX);
        }

        if (has_will) {
            // MQTT 3.1.1 wire order (§3.1.3.3-3.1.3.4): Will Topic Length,
            // Will Topic, Will Payload Length, Will Payload.  The payload
            // length must be read only after consuming the topic string:
            // reading both u16s up front makes the first two bytes of the
            // topic be parsed as the payload length, rejecting the CONNECT.
            const size_t will_topic_size = packet.read_u16();
            if (will_topic_size > AVANTMQTT_MAX_TOPIC_SIZE) {
                connack(false, CRC_IDENTIFIER_REJECTED);
                return;
            }

            char will_topic[will_topic_size + 1];
            if (!packet.read_string(will_topic, will_topic_size)) {
                on_timeout();
                return;
            }

            // The Will Topic is a Topic Name: it must be non-empty and must
            // not contain '+' or '#' wildcards (MQTT 3.1.1 §4.7.1).
            if (will_topic[0] == '\0' || strchr(will_topic, '+') ||
                strchr(will_topic, '#')) {
                connack(false, CRC_IDENTIFIER_REJECTED);
                return;
            }

            const size_t will_payload_size = packet.read_u16();
            if (will_payload_size > AVANTMQTT_MAX_WILL_PAYLOAD_SIZE ||
                packet.get_remaining_size() < will_payload_size) {
                // Oversized payload, or a truncated CONNECT whose declared
                // payload length exceeds the bytes actually remaining.
                connack(false, CRC_IDENTIFIER_REJECTED);
                return;
            }

            uint8_t * will_payload =
                (uint8_t *)malloc(will_payload_size ? will_payload_size : 1);
            if (!will_payload) {
                connack(false, CRC_SERVER_UNAVAILABLE);
                return;
            }
            if (will_payload_size &&
                packet.read(will_payload, will_payload_size) !=
                    (int)will_payload_size) {
                free(will_payload);
                on_timeout();
                return;
            }

            will.present = true;
            will.topic = String(will_topic);
            will.payload = will_payload;
            will.size = will_payload_size;
            will.qos = (will_qos == 2) ? 1 : will_qos;  // QoS 2 downgraded
            will.retain = will_retain;
        }

        // read username
        const size_t user_size = has_user ? packet.read_u16() : 0;
        if (user_size > AVANTMQTT_MAX_USERPASS_SIZE) {
            connack(false, CRC_BAD_USERNAME_OR_PASSWORD);
            return;
        }
        char user[user_size + 1];
        if (user_size && !packet.read_string(user, user_size)) {
            on_timeout();
            return;
        }

        // read password
        const size_t pass_size = has_pass ? packet.read_u16() : 0;
        if (pass_size > AVANTMQTT_MAX_USERPASS_SIZE) {
            connack(false, CRC_BAD_USERNAME_OR_PASSWORD);
            return;
        }
        char pass[pass_size + 1];
        if (pass_size && !packet.read_string(pass, pass_size)) {
            on_timeout();
            return;
        }

        const ConnectReturnCode crc =
            this->server.auth(client_id.c_str(), has_user ? user : nullptr,
                              has_pass ? pass : nullptr);
        if (crc != CRC_ACCEPTED) {
            connack(false, crc);
            return;
        }

        // A client with the same id is already connected: take the old one
        // down first (MQTT takeover rule).  Its state is persisted as a
        // session before the new client's session lookup below.
        this->server.takeover(client_id.c_str());

        // Persistent session handling happens before CONNACK so the session
        // present flag reflects the state accurately.
        bool session_present = false;
        SessionRegistry::Session * restored = nullptr;
        if (clean_session) {
            this->server.sessions.erase(client_id.c_str());
        } else {
            session_present = this->server.sessions.has(client_id.c_str());
            if (session_present) {
                restored =
                    this->server.sessions.take(client_id.c_str(), *this);
            }
        }

        connack(session_present, CRC_ACCEPTED);
        connect_accepted = true;

        if (restored) {
            // Replay the offline queue immediately, then release the session
            // slot (subscriptions were already moved back into this client).
            this->server.sessions.flush(*restored, *this);
            this->server.sessions.erase(client_id.c_str());
        }
    });
}

Server::Client::~Client() {
    TRACE_FUNCTION;
    free_will();
}

void Server::Client::free_will() {
    if (will.payload) {
        free(will.payload);
        will.payload = nullptr;
    }
    will.present = false;
}

bool Server::Client::remember_incoming(uint16_t message_id) {
    TRACE_FUNCTION;
    for (size_t i = 0; i < AVANTMQTT_PUBLISHER_DEDUP_SIZE; ++i) {
        if (incoming_seen[i] == message_id) {
            return true;  // retransmission of a known message
        }
    }
    incoming_seen[incoming_seen_pos] = message_id;
    incoming_seen_pos =
        (incoming_seen_pos + 1) % AVANTMQTT_PUBLISHER_DEDUP_SIZE;
    return false;
}

void Server::Client::forget_incoming(uint16_t message_id) {
    TRACE_FUNCTION;
    // Called when an inbound QoS 2 flow completes (PUBREL received): the
    // message id is no longer expected as a retransmission, so its dedup
    // window slot can be released for future ids.
    for (size_t i = 0; i < AVANTMQTT_PUBLISHER_DEDUP_SIZE; ++i) {
        if (incoming_seen[i] == message_id) {
            incoming_seen[i] = 0;
        }
    }
}

bool Server::Client::add_pending_ack(uint16_t message_id) {
    TRACE_FUNCTION;
    for (size_t i = 0; i < AVANTMQTT_MAX_PENDING_ACKS; ++i) {
        if (pending_acks[i] == 0) {
            pending_acks[i] = message_id;
            return true;
        }
    }
    return false;  // table full: caller downgrades the delivery to QoS 0
}

void Server::Client::remove_pending_ack(uint16_t message_id) {
    TRACE_FUNCTION;
    for (size_t i = 0; i < AVANTMQTT_MAX_PENDING_ACKS; ++i) {
        if (pending_acks[i] == message_id) {
            pending_acks[i] = 0;
            return;
        }
    }
}

void Server::Client::handle_packet(IncomingPacket & packet) {
    TRACE_FUNCTION;

    switch (packet.get_type()) {
        case Packet::PINGREQ:
            build_packet(Packet::PINGRESP).send();
            return;

        case Packet::SUBSCRIBE:
            on_subscribe(packet);
            return;

        case Packet::UNSUBSCRIBE:
            on_unsubscribe(packet);
            return;

        case Packet::PUBLISH:
            handle_incoming_publish(packet);
            return;

        case Packet::PUBACK:
            remove_pending_ack(packet.read_u16());
            return;

        case Packet::DISCONNECT:
            graceful_disconnect = true;
            on_disconnect();
            return;

        case Packet::PUBREC:
            // The broker never initiates outbound QoS 2 transactions, so a
            // stray PUBREC (residual handshake) has no state to advance.
            // Ignored; the IncomingPacket destructor drains its message id.
            return;

        case Packet::PUBREL: {
            // Complete the peer's inbound QoS 2 flow: always answer PUBCOMP,
            // even without a matching transaction, otherwise the peer's
            // handshake stalls and it eventually disconnects itself.
            const uint16_t message_id = packet.read_u16();
            send_ack(Packet::PUBCOMP, message_id);
            if (message_id) {
                forget_incoming(message_id);
            }
            return;
        }

        case Packet::PUBCOMP:
            // Terminal acknowledgement of the inbound QoS 2 flow: no state
            // left to release (the PUBREL handler already did it).
            return;

        default:
            on_protocol_violation();
            return;
    }
}

void Server::Client::handle_incoming_publish(IncomingPacket & packet) {
    TRACE_FUNCTION;

    const uint16_t topic_size = packet.read_u16();
    const bool dup = (packet.get_flags() >> 3) & 0b1;
    const uint8_t qos = (packet.get_flags() >> 1) & 0b11;
    const bool retain = packet.get_flags() & 0b1;
    (void)dup;  // DUP is handled via the incoming message-id window

    if (qos == 3) {
        // Malformed QoS value: protocol violation per MQTT 3.1.1.
        on_protocol_violation();
        return;
    }

    // Legal QoS 2 is accepted but never routed as QoS 2: the handshake is
    // completed with the peer (PUBREC ... PUBREL/PUBCOMP) while the message
    // enters the unified routing as QoS 1, mirroring the external-broker
    // side of the library.
    const bool qos2 = (qos == 2);
    const uint8_t route_qos = qos2 ? 1 : qos;
    const Packet::Type ack_type = qos2 ? Packet::PUBREC : Packet::PUBACK;

    uint16_t message_id = 0;

    if (topic_size > AVANTMQTT_MAX_TOPIC_SIZE) {
        packet.ignore(topic_size);
        if (qos) {
            message_id = packet.read_u16();
        }
        on_topic_too_long(packet);
    } else {
        char topic[topic_size + 1];
        if (!packet.read_string(topic, topic_size)) {
            // connection error
            return;
        }

        if (qos) {
            message_id = packet.read_u16();
            if (message_id && remember_incoming(message_id)) {
                // Duplicate DUP retransmission: drain the payload and answer
                // again without forwarding the message twice.
                packet.ignore(packet.get_remaining_size());
                send_ack(ack_type, message_id);
                return;
            }
        }

        const size_t payload_size = packet.get_remaining_size();
        if (payload_size <= AVANTMQTT_MAX_ROUTED_PAYLOAD) {
            uint8_t buffer[payload_size ? payload_size : 1];
            if (payload_size &&
                packet.read(buffer, payload_size) != (int)payload_size) {
                return;
            }
            server.route_message(topic, buffer, payload_size, route_qos,
                                 retain, client_id.c_str());
        } else {
            // Oversized message: legacy streaming QoS 0 broadcast.
            server.route_streaming(topic, packet, payload_size);
        }
    }

    if (message_id) {
        send_ack(ack_type, message_id);
    }
}

void Server::Client::on_subscribe(IncomingPacket & subscribe) {
    TRACE_FUNCTION;
    const uint16_t message_id = subscribe.read_u16();

    if ((subscribe.get_flags() != 0b0010) || !message_id) {
        on_protocol_violation();
        return;
    }

    uint8_t granted_codes[AVANTMQTT_MAX_SUBSCRIPTIONS_PER_PACKET];
    for (size_t i = 0; i < AVANTMQTT_MAX_SUBSCRIPTIONS_PER_PACKET; ++i) {
        granted_codes[i] = 0x80;
    }
    size_t subscriptions_count = 0;

    for (; subscribe.get_remaining_size(); ++subscriptions_count) {
        const size_t topic_size = subscribe.read_u16();

        if (subscriptions_count >= AVANTMQTT_MAX_SUBSCRIPTIONS_PER_PACKET) {
            subscribe.ignore(topic_size);
            subscribe.read_u8();  // qos
            continue;
        } else if (topic_size > AVANTMQTT_MAX_TOPIC_SIZE) {
            subscribe.ignore(topic_size);
            subscribe.read_u8();
            continue;
        }

        char topic[topic_size + 1];
        if (!subscribe.read_string(topic, topic_size)) {
            // connection error
            return;
        }

        uint8_t requested_qos = subscribe.read_u8();
        if (requested_qos > 2) {
            on_protocol_violation();
            return;
        }

        // QoS 2 requests are downgraded to QoS 1 instead of being rejected.
        const uint8_t granted_qos = requested_qos >= 1 ? 1 : 0;

        if (this->subscribe(String(topic), granted_qos)) {
            granted_codes[subscriptions_count] = granted_qos;
            server.on_subscribe(client_id.c_str(), topic);
            if (server.bridge_hook) {
                server.bridge_hook->hook_subscribe(client_id.c_str(), topic,
                                                   granted_qos);
            }
            // Retained messages matching the new filter are delivered inline,
            // before the SUBACK (design document, section 12.2).
            server.retained_store.deliver_matching(topic, *this);
        }
    }

    auto suback =
        build_packet(Packet::SUBACK, 0, 2 + subscriptions_count);
    suback.write_u16(message_id);
    for (size_t i = 0; i < subscriptions_count; ++i) {
        suback.write_u8(granted_codes[i]);
    }
    suback.send();
}

void Server::Client::on_unsubscribe(IncomingPacket & unsubscribe) {
    TRACE_FUNCTION;
    const uint16_t message_id = unsubscribe.read_u16();

    if ((unsubscribe.get_flags() != 0b0010) || !message_id) {
        on_protocol_violation();
        return;
    }

    while (unsubscribe.get_remaining_size()) {
        const size_t topic_size = unsubscribe.read_u16();
        if (topic_size > AVANTMQTT_MAX_TOPIC_SIZE) {
            unsubscribe.ignore(topic_size);
        } else {
            char topic[topic_size + 1];
            if (!unsubscribe.read_string(topic, topic_size)) {
                // connection error
                return;
            }
            if (server.bridge_hook) {
                server.bridge_hook->hook_unsubscribe(client_id.c_str(),
                                                      topic);
            }
            server.on_unsubscribe(client_id.c_str(), topic);
            this->unsubscribe(String(topic));
        }
    }

    auto unsuback = build_packet(Packet::UNSUBACK, 0, 2);
    unsuback.write_u16(message_id);
    unsuback.send();
}

Server::Client::SubscriptionId Server::Client::subscribe(
    const String & topic_filter, uint8_t granted_qos) {
    TRACE_FUNCTION;
    if (!is_valid_topic_filter(topic_filter.c_str())) {
        return nullptr;
    }
    unsubscribe(topic_filter);
    auto * node = new ServerSubscription(topic_filter, granted_qos);
    insert_subscription(node);
    return node;
}

bool Server::Client::deliver(const char * topic, const uint8_t * payload,
                             size_t size, bool retain, bool dup) {
    TRACE_FUNCTION;

    const SubscriptionId id = get_subscription(topic);
    if (!id) {
        return false;
    }

    const uint8_t granted_qos =
        static_cast<const ServerSubscription *>(id)->granted_qos;

    uint8_t out_qos = 0;
    uint16_t message_id = 0;
    if (granted_qos >= 1) {
        message_id = message_id_generator.generate();
        if (add_pending_ack(message_id)) {
            out_qos = 1;
        } else {
            // Pending acknowledgement table full: degrade to QoS 0 to keep
            // the flow alive.
            message_id = 0;
            out_qos = 0;
        }
    }

    const size_t topic_size = strlen(topic);
    const uint8_t flags = (dup ? 0b1000 : 0) | (out_qos << 1) |
                          (retain ? 0b1 : 0);
    auto packet = build_packet(Packet::PUBLISH, flags,
                               2 + topic_size + (out_qos ? 2 : 0) + size);
    packet.write_string(topic, topic_size);
    if (out_qos) {
        packet.write_u16(message_id);
    }
    packet.write(payload, size);
    return packet.send();
}

void Server::Client::deliver_retained(const char * topic,
                                      const uint8_t * payload, size_t size) {
    TRACE_FUNCTION;
    deliver(topic, payload, size, /*retain=*/true, /*dup=*/false);
}

bool Server::Client::deliver_queued(const char * topic,
                                    const uint8_t * payload, size_t size,
                                    uint8_t qos, bool retain) {
    TRACE_FUNCTION;
    (void)qos;  // delivery QoS is negotiated per subscription, not stored
    return deliver(topic, payload, size, retain, /*dup=*/false);
}

void Server::Client::loop() {
    TRACE_FUNCTION;
    if (keep_alive_millis &&
        (get_millis_since_last_read() > keep_alive_millis)) {
        // ping timeout
        on_timeout();
        return;
    }

    Connection::loop();
}

// ---------------------------------------------------------------------------
// Server::IncomingPublish (legacy streaming path)
// ---------------------------------------------------------------------------

Server::IncomingPublish::IncomingPublish(IncomingPacket & packet,
                                         Publish & publish)
    : IncomingPacket(std::move(packet)), publish(publish) {
    TRACE_FUNCTION;
}

Server::IncomingPublish::~IncomingPublish() {
    TRACE_FUNCTION;
    pos += publish.write_from_client(client, get_remaining_size());
}

int Server::IncomingPublish::read(uint8_t * buf, size_t size) {
    TRACE_FUNCTION;
    const int ret = IncomingPacket::read(buf, size);
    if (ret > 0) {
        publish.write(buf, ret);
    }
    return ret;
}

int Server::IncomingPublish::read() {
    TRACE_FUNCTION;
    const int ret = IncomingPacket::read();
    if (ret >= 0) {
        publish.write(ret);
    }
    return ret;
}

// ---------------------------------------------------------------------------
// Server
// ---------------------------------------------------------------------------

Server::Server(std::unique_ptr<ServerSocketInterface> server)
    : keep_alive_tolerance_millis(10 * 1000),
      socket_timeout_millis(5 * 1000),
      server(std::move(server)),
      clients(nullptr),
      print_mux(*this),
      auth_enabled(false),
      bridge_hook(nullptr) {
    TRACE_FUNCTION;
}

Server::~Server() {
    Client * current = clients;
    while (current) {
        Client * next = current->next;
        delete current;
        current = next;
    }
}

void Server::begin() {
    TRACE_FUNCTION;
    server->begin();
}

size_t Server::count_clients() const {
    size_t count = 0;
    for (const Client * client = clients; client; client = client->next) {
        ++count;
    }
    return count;
}

void Server::loop() {
    TRACE_FUNCTION;

    ::Client * client_ptr = server->accept_client();
    if (client_ptr) {
        if (count_clients() >= AVANTMQTT_MAX_CLIENTS) {
            // Connection limit reached: refuse the new TCP connection.
            client_ptr->stop();
            delete client_ptr;
        } else {
            Client * client = new Client(*this, client_ptr);
            client->next = clients;
            clients = client;
            if (client->connect_accepted) {
                on_connected(client->get_client_id());
            }
        }
    }

    Client ** current = &clients;
    while (*current) {
        Client * client = *current;
        client->loop();

        if (!client->connected()) {
            *current = client->next;
            finalize_disconnect(client);
        } else {
            current = &client->next;
        }
    }

    sessions.sweep();
}

void Server::finalize_disconnect(Client * client) {
    TRACE_FUNCTION;

    if (client->connect_accepted) {
        // Publish the will only when the client did not disconnect cleanly.
        if (client->will.present && !client->graceful_disconnect) {
            route_message(client->will.topic.c_str(), client->will.payload,
                          client->will.size, client->will.qos,
                          client->will.retain, client->client_id.c_str());
        }

        if (!client->clean_session) {
            sessions.save(client->client_id.c_str(), *client);
        }

        if (bridge_hook) {
            bridge_hook->hook_client_disconnected(
                client->client_id.c_str(), client->clean_session);
        }

        on_disconnected(client->client_id.c_str());
    }

    delete client;
}

void Server::takeover(const char * client_id) {
    TRACE_FUNCTION;
    Client ** current = &clients;
    while (*current) {
        if ((*current)->client_id == client_id) {
            Client * old = *current;
            *current = old->next;
            finalize_disconnect(old);
            return;
        }
        current = &(*current)->next;
    }
}

bool Server::set_subscribed(const char * topic) {
    TRACE_FUNCTION;
    bool any_subscribed = false;
    for (Client * client = clients; client; client = client->next) {
        client->subscribed = (client->get_subscription(topic) != nullptr);
        any_subscribed |= client->subscribed;
    }
    return any_subscribed;
}

Publisher::Publish Server::begin_publish(const char * topic,
                                         const size_t payload_size, uint8_t,
                                         bool, uint16_t) {
    TRACE_FUNCTION;
    // Legacy streaming path.  Always QoS 0; the enhanced bounded path is
    // reached through Server::publish / route_message.
    set_subscribed(topic);
    return Publish(*this, print_mux, topic, payload_size);
}

bool Server::publish(const char * topic, const void * payload,
                     const size_t payload_size, uint8_t qos, bool retain,
                     uint16_t message_id) {
    TRACE_FUNCTION;
    (void)message_id;

    if (payload_size <= AVANTMQTT_MAX_ROUTED_PAYLOAD) {
        route_message(topic, (const uint8_t *)payload, payload_size, qos,
                      retain, nullptr);
        return true;
    }

    // Oversized local publish: stream through the legacy QoS 0 path.
    auto packet = begin_publish(topic, payload_size);
    packet.write((const uint8_t *)payload, payload_size);
    return packet.send();
}

bool Server::publish_P(const char * topic, PGM_P payload,
                       const size_t payload_size, uint8_t qos, bool retain,
                       uint16_t message_id) {
    TRACE_FUNCTION;

    if (payload_size <= AVANTMQTT_MAX_ROUTED_PAYLOAD) {
        uint8_t buffer[payload_size ? payload_size : 1];
        if (payload_size) {
            memcpy_P(buffer, payload, payload_size);
        }
        route_message(topic, buffer, payload_size, qos, retain, nullptr);
        return true;
    }

    auto packet = begin_publish(topic, payload_size, qos, retain, message_id);
    packet.write_P(payload, payload_size);
    return packet.send();
}

void Server::route_message(const char * topic, const uint8_t * payload,
                           size_t size, uint8_t qos, bool retain,
                           const char * source_client_id) {
    TRACE_FUNCTION;

    // 1. Broker-local subscriptions (callbacks registered on Server itself).
    {
        BufferClient buffer(payload);
        IncomingPacket local_packet(IncomingPacket::PUBLISH, 0, size, buffer);
        fire_message_callbacks(topic, local_packet);
    }

    // 2. Bridge mirroring (bridged clients only).
    if (bridge_hook && source_client_id) {
        bridge_hook->hook_message(source_client_id, topic, payload, size,
                                  retain);
    }

    // 3. Retained store.  A zero-length retained publish deletes the entry.
    if (retain) {
        if (!retained_store.store(topic, payload, size)) {
            on_retained_store_full();
        }
    }

    // 4. Online subscribers.  The retain flag is not propagated on normal
    // deliveries (MQTT 3.1.1); it is only set for retained-match deliveries.
    for (Client * client = clients; client; client = client->next) {
        if (client->connect_accepted && client->get_subscription(topic)) {
            client->deliver(topic, payload, size, /*retain=*/false,
                            /*dup=*/false);
        }
    }

    // 5. Offline persistent sessions.  Queued copies are delivered with the
    // retain flag cleared as they are regular (non-retained-match) deliveries.
    sessions.enqueue(topic, payload, size, qos, /*retain=*/false);
}

void Server::route_streaming(const char * topic, IncomingPacket & packet,
                             size_t payload_size) {
    TRACE_FUNCTION;
    (void)payload_size;

    set_subscribed(topic);
    auto publish = begin_publish(topic, packet.get_remaining_size());

    {
        IncomingPublish incoming_publish(packet, publish);
        on_message(topic, incoming_publish);
    }

    publish.send();
}

void Server::on_message(const char * topic, IncomingPacket & packet) {
    TRACE_FUNCTION;
    fire_message_callbacks(topic, packet);
}

ConnectReturnCode Server::auth(const char * client_id, const char * username,
                               const char * password) {
    TRACE_FUNCTION;
    (void)client_id;

    if (!auth_enabled) {
        return CRC_ACCEPTED;
    }

    if (username && password && auth_username == username &&
        auth_password == password) {
        return CRC_ACCEPTED;
    }

    return CRC_BAD_USERNAME_OR_PASSWORD;
}

void Server::set_credentials(const char * username, const char * password) {
    TRACE_FUNCTION;
    auth_username = username ? String(username) : String();
    auth_password = password ? String(password) : String();
    auth_enabled = true;
}

void Server::clear_credentials() {
    TRACE_FUNCTION;
    auth_username = String();
    auth_password = String();
    auth_enabled = false;
}

}  // namespace AvantMQTT
