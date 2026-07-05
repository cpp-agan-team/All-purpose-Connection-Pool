#pragma once

#include <exception>
#include <functional>
#include <iostream>
#include <sstream>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

namespace ucp_tests {

using test_function = void (*)();

struct test_case {
    std::string name;
    test_function run;
};

inline std::vector<test_case>& registry() {
    static std::vector<test_case> tests;
    return tests;
}

struct registrar {
    registrar(std::string name, test_function run) {
        registry().push_back(test_case{std::move(name), run});
    }
};

inline void fail(const char* expr, const char* file, int line) {
    std::ostringstream out;
    out << file << ":" << line << ": expectation failed: " << expr;
    throw std::runtime_error(out.str());
}

template <class L, class R>
void expect_eq(const L& left, const R& right, const char* expr, const char* file, int line) {
    if (!(left == right)) {
        std::ostringstream out;
        out << file << ":" << line << ": expectation failed: " << expr
            << " (" << left << " != " << right << ")";
        throw std::runtime_error(out.str());
    }
}

} // namespace ucp_tests

#define UCP_TEST(name)                                      \
    void name();                                            \
    static ::ucp_tests::registrar name##_registrar(#name, &name); \
    void name()

#define UCP_EXPECT_TRUE(expr)                  \
    do {                                       \
        if (!(expr)) {                         \
            ::ucp_tests::fail(#expr, __FILE__, __LINE__); \
        }                                      \
    } while (false)

#define UCP_EXPECT_FALSE(expr) UCP_EXPECT_TRUE(!(expr))

#define UCP_EXPECT_EQ(left, right) \
    ::ucp_tests::expect_eq((left), (right), #left " == " #right, __FILE__, __LINE__)
