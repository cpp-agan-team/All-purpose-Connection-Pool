#include "test_utils.hpp"

int main() {
    int failed = 0;
    for (const auto& test : ucp_tests::registry()) {
        try {
            test.run();
            std::cout << "[PASS] " << test.name << "\n";
        } catch (const std::exception& ex) {
            ++failed;
            std::cerr << "[FAIL] " << test.name << ": " << ex.what() << "\n";
        } catch (...) {
            ++failed;
            std::cerr << "[FAIL] " << test.name << ": unknown exception\n";
        }
    }
    std::cout << ucp_tests::registry().size() << " tests, " << failed << " failed\n";
    return failed == 0 ? 0 : 1;
}
