#pragma once

#include <functional>
#include <string>

namespace ucp {

class health_result {
public:
    static health_result healthy() {
        return health_result(true, {});
    }

    static health_result broken(std::string reason) {
        return health_result(false, std::move(reason));
    }

    [[nodiscard]] bool ok() const noexcept {
        return ok_;
    }

    [[nodiscard]] const std::string& reason() const noexcept {
        return reason_;
    }

private:
    health_result(bool ok, std::string reason)
        : ok_(ok), reason_(std::move(reason)) {}

    bool ok_ = true;
    std::string reason_;
};

template <class T>
struct health_checker {
    std::function<health_result(T&)> check;
};

} // namespace ucp
