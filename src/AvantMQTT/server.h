#pragma once

#include <Arduino.h>

#if defined(ESP32)
#include <WiFi.h>
#elif defined(ESP8266)
#include <ESP8266WiFi.h>
#else
#error "This board is not supported."
#endif

#include <vector>

#include "connection.h"
#include "debug.h"
#include "incoming_packet.h"
#include "interface.h"
#include "publisher.h"
#include "retained_store.h"
#include "session_registry.h"
#include "subscriber.h"
#include "utils.h"

namespace AvantMQTT {

// Implemented by Bridge.  The server calls these hooks so the bridge can
// observe bridged clients and mirror their activity onto an external
// broker, without the server depending on the bridge implementation.
class BridgeHook {
public:
    virtual ~BridgeHook() {}

    virtual void hook_message(const char * source_client_id,
                              const char * topic, const uint8_t * payload,
                              size_t size, bool retain) = 0;
    virtual void hook_subscribe(const char * client_id, const char * topic,
                                uint8_t granted_qos) = 0;
    virtual void hook_unsubscribe(const char * client_id,
                                  const char * topic) = 0;
    virtual void hook_client_disconnected(const char * client_id,
                                          bool clean_session) = 0;
};

class ServerSocketInterface {
public:
    ServerSocketInterface() {}
    virtual ~ServerSocketInterface() {}

    ServerSocketInterface(const ServerSocketInterface &) = delete;
    const ServerSocketInterface & operator=(const ServerSocketInterface &) =
        delete;

    virtual void begin() = 0;
    virtual ::Client * accept_client() = 0;
};

template <typename ServerType>
class ServerSocket : public ServerSocketInterface, public ServerType {
public:
    using ServerType::ServerType;

    virtual ::Client * accept_client() override {
        TRACE_FUNCTION;
        auto client = ServerType::accept();
        if (!client) {
            // no connection
            return nullptr;
        }

        return new decltype(client)(client);
    };

    virtual void begin() override {
        TRACE_FUNCTION;
        ServerType::begin();
    }
};

template <typename ServerType>
class ServerSocketProxy : public ServerSocketInterface {
public:
    ServerType & server;

    ServerSocketProxy(ServerType & server) : server(server) {}

    virtual ::Client * accept_client() override {
        TRACE_FUNCTION;
        auto client = server.accept();
        if (!client) {
            // no connection
            return nullptr;
        }

        return new decltype(client)(client);
    };

    virtual void begin() override {
        TRACE_FUNCTION;
        server.begin();
    }
};

class ServerSocketMux : public ServerSocketInterface {
public:
    template <typename... Targs>
    ServerSocketMux(Targs &... Fargs) {
        add(Fargs...);
    }

    virtual ::Client * accept_client() override {
        TRACE_FUNCTION;
        for (auto & server : servers) {
            auto client = server->accept_client();
            if (client) {
                // no connection
                return client;
            }
        }
        return nullptr;
    };

    virtual void begin() override {
        TRACE_FUNCTION;
        for (auto & server : servers) {
            server->begin();
        }
    }

protected:
    template <typename ServerType>
    void add(ServerType & server) {
        servers.push_back(std::unique_ptr<ServerSocketInterface>(
            new ServerSocketProxy<ServerType>(server)));
    }

    template <typename ServerType, typename... Targs>
    void add(ServerType & server, Targs &... Fargs) {
        add(server);
        add(Fargs...);
    }

    std::vector<std::unique_ptr<ServerSocketInterface>> servers;
};

class Server : public AvantMQTTInterface,
               public Publisher,
               public SubscribedMessageListener {
public:
    class Client : public SocketOwner<std::unique_ptr<::Client>>,
                   public Connection,
                   public Subscriber,
                   public RetainedReceiver,
                   public SessionMessageReceiver {
    public:
        // Broker-side subscription node; remembers the QoS granted in
        // SUBACK so downstream delivery can use hop-by-hop QoS 1.
        class ServerSubscription : public Subscriber::Subscription {
        public:
            ServerSubscription(const String & topic, uint8_t granted_qos)
                : Subscription(topic), granted_qos(granted_qos) {}

            const uint8_t granted_qos;
        };

        struct WillData {
            String topic;
            uint8_t * payload;
            size_t size;
            uint8_t qos;
            bool retain;
            bool present;

            WillData()
                : payload(nullptr),
                  size(0),
                  qos(0),
                  retain(false),
                  present(false) {}
        };

        Client(Server & server, ::Client * client);
        ~Client();

        Print & get_print() { return Connection::client; }
        const char * get_client_id() const { return client_id.c_str(); }

        virtual void loop() override;

        // Subscriber interface.
        virtual SubscriptionId subscribe(
            const String & topic_filter) override {
            return subscribe(topic_filter, 0);
        }
        SubscriptionId subscribe(const String & topic_filter,
                                 uint8_t granted_qos);

        // RetainedReceiver / SessionMessageReceiver interfaces.
        virtual void deliver_retained(const char * topic,
                                      const uint8_t * payload,
                                      size_t size) override;
        virtual bool deliver_queued(const char * topic,
                                    const uint8_t * payload, size_t size,
                                    uint8_t qos, bool retain) override;

        // Enhanced per-client delivery.  Builds an independent PUBLISH
        // header (with a per-client QoS 1 message id) and tracks pending
        // acknowledgements.
        bool deliver(const char * topic, const uint8_t * payload, size_t size,
                     bool retain, bool dup);

        Client * next;
        bool subscribed;
        bool clean_session;
        bool graceful_disconnect;
        bool connect_accepted;
        WillData will;

    protected:
        Server & server;
        String client_id;

        uint16_t pending_acks[AVANTMQTT_MAX_PENDING_ACKS];
        uint16_t incoming_seen[AVANTMQTT_PUBLISHER_DEDUP_SIZE];
        size_t incoming_seen_pos;

        virtual void on_subscribe(IncomingPacket & packet);
        virtual void on_unsubscribe(IncomingPacket & packet);
        virtual void handle_packet(IncomingPacket & packet) override;

        void handle_incoming_publish(IncomingPacket & packet);
        bool remember_incoming(uint16_t message_id);
        void forget_incoming(uint16_t message_id);
        bool add_pending_ack(uint16_t message_id);
        void remove_pending_ack(uint16_t message_id);
        void free_will();

        friend class Server;
    };

    class IncomingPublish : public IncomingPacket {
    public:
        IncomingPublish(IncomingPacket & packet, Publish & publish);
        IncomingPublish(const IncomingPublish &) = delete;
        ~IncomingPublish();

        virtual int read(uint8_t * buf, size_t size) override;
        virtual int read() override;

    protected:
        Publish & publish;
    };

    Server(std::unique_ptr<ServerSocketInterface> socket);

    virtual ~Server();

    Server(uint16_t port = 1883)
        : Server(new ServerSocket<::WiFiServer>(port)) {
        TRACE_FUNCTION;
    }

    template <typename ServerType>
    Server(ServerType & server)
        : Server(new ServerSocketProxy<ServerType>(server)) {
        TRACE_FUNCTION;
    }

    template <typename ServerType, typename... Targs>
    Server(ServerType & server, Targs &... Fargs)
        : Server(new ServerSocketMux(server, Fargs...)) {
        TRACE_FUNCTION;
    }

    void begin() override;
    void loop() override;

    using Publisher::begin_publish;
    using Publisher::publish;
    using Publisher::publish_P;
    virtual Publish begin_publish(const char * topic, const size_t payload_size,
                                  uint8_t qos = 0, bool retain = false,
                                  uint16_t message_id = 0) override;

    // Bounded messages go through the enhanced routing path (QoS 1, retain,
    // sessions, bridge); oversized ones fall back to streaming QoS 0.
    virtual bool publish(const char * topic, const void * payload,
                         const size_t payload_size, uint8_t qos = 0,
                         bool retain = false,
                         uint16_t message_id = 0) override;
    virtual bool publish_P(const char * topic, PGM_P payload,
                           const size_t payload_size, uint8_t qos = 0,
                           bool retain = false,
                           uint16_t message_id = 0) override;

    // Enable the built-in username/password authentication.  Without
    // credentials every connection is accepted, as in PicoMQTT.
    void set_credentials(const char * username, const char * password);
    void clear_credentials();

    void set_bridge_hook(BridgeHook * hook) { bridge_hook = hook; }

    // Unified routing entry shared by client publishes, will messages,
    // bridge inbound messages and broker-local publishes.
    void route_message(const char * topic, const uint8_t * payload,
                       size_t size, uint8_t qos, bool retain,
                       const char * source_client_id);

    unsigned long keep_alive_tolerance_millis;
    unsigned long socket_timeout_millis;

    RetainedStore retained_store;
    SessionRegistry sessions;

protected:
    class PrintMux : public ::Print {
    public:
        PrintMux(Server & server);

        virtual size_t write(uint8_t c) override final;

        virtual size_t write(const uint8_t * buf, size_t size) override final;

        virtual void flush() override final;

        Server & server;
    };

    Server(ServerSocketInterface * socket)
        : Server(std::unique_ptr<ServerSocketInterface>(socket)) {
        TRACE_FUNCTION;
    }

    virtual ConnectReturnCode auth(const char * client_id,
                                   const char * username,
                                   const char * password);

    virtual void on_connected(const char * client_id) {}
    virtual void on_disconnected(const char * client_id) {}

    virtual void on_subscribe(const char * client_id, const char * topic) {}
    virtual void on_unsubscribe(const char * client_id,
                                 const char * topic) {}

    virtual void on_message(const char * topic, IncomingPacket & packet);
    virtual void on_retained_store_full() {}

    bool set_subscribed(const char * topic);
    void finalize_disconnect(Client * client);
    void takeover(const char * client_id);
    void route_streaming(const char * topic, IncomingPacket & packet,
                         size_t payload_size);
    size_t count_clients() const;

    std::unique_ptr<ServerSocketInterface> server;
    Client * clients;
    PrintMux print_mux;

    String auth_username;
    String auth_password;
    bool auth_enabled;
    BridgeHook * bridge_hook;
};

}  // namespace AvantMQTT
