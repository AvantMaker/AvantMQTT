#pragma once

#include <utility>

namespace AvantMQTT {

template <typename T>
struct SocketOwner {
    SocketOwner() {}
    template <typename... Args>
    SocketOwner(Args &&... args) : socket(std::forward<Args>(args)...) {}
    virtual ~SocketOwner() {}
    T socket;
};

}  // namespace AvantMQTT
