#pragma once

#include <stdexcept>
#include <string>

namespace ucp {

class connection_pool_error : public std::runtime_error {
public:
    explicit connection_pool_error(const std::string& message)
        : std::runtime_error(message) {}
};

class pool_closed : public connection_pool_error {
public:
    pool_closed() : connection_pool_error("connection pool is closed") {}
};

class borrow_timeout : public connection_pool_error {
public:
    borrow_timeout() : connection_pool_error("timed out while waiting for a connection") {}
};

class borrow_cancelled : public connection_pool_error {
public:
    borrow_cancelled() : connection_pool_error("cancelled while waiting for a connection") {}
};

class connection_create_error : public connection_pool_error {
public:
    explicit connection_create_error(const std::string& message)
        : connection_pool_error("connection creation failed: " + message) {}
};

class invalid_pool_options : public connection_pool_error {
public:
    explicit invalid_pool_options(const std::string& message)
        : connection_pool_error("invalid pool options: " + message) {}
};

} // namespace ucp
