#pragma once

namespace AvantMQTT {

class AvantMQTTInterface {
public:
    virtual ~AvantMQTTInterface() {}
    virtual void begin() {}
    virtual void stop() {}
    virtual void loop() {}
};

}  // namespace AvantMQTT
