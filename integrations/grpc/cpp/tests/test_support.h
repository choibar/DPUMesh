#ifndef DPUMESH_GRPC_TESTS_TEST_SUPPORT_H
#define DPUMESH_GRPC_TESTS_TEST_SUPPORT_H

#include <chrono>
#include <cstdlib>
#include <initializer_list>
#include <iostream>
#include <string>
#include <thread>

namespace dpumesh::grpc::testing {

struct TestFailure {
  std::string message;
};

#define CHECK_TRUE(condition)                                                  \
  do {                                                                         \
    if (!(condition)) {                                                        \
      throw ::dpumesh::grpc::testing::TestFailure{                             \
          std::string("check failed: ") + #condition + " at " __FILE__ + ":" + \
          std::to_string(__LINE__)};                                           \
    }                                                                          \
  } while (false)

#define CHECK_EQ(left, right) CHECK_TRUE((left) == (right))

// For what another thread is about to do.
#define CHECK_EVENTUALLY(condition) \
  CHECK_TRUE(                       \
      ::dpumesh::grpc::testing::WaitFor([&]() -> bool { return condition; }))

template <typename Predicate>
bool WaitFor(Predicate predicate,
             std::chrono::milliseconds timeout = std::chrono::seconds(5)) {
  const auto deadline = std::chrono::steady_clock::now() + timeout;
  while (!predicate()) {
    if (std::chrono::steady_clock::now() >= deadline) return false;
    std::this_thread::sleep_for(std::chrono::microseconds(100));
  }
  return true;
}

struct TestCase {
  const char* name;
  void (*run)();
};

// Runs every test and returns the process's exit status.
inline int RunTests(std::initializer_list<TestCase> tests) {
  int failures = 0;
  for (const TestCase& test : tests) {
    try {
      test.run();
      std::cout << "PASS: " << test.name << std::endl;
    } catch (const TestFailure& failure) {
      ++failures;
      std::cout << "FAIL: " << test.name << ": " << failure.message
                << std::endl;
    }
  }
  return failures == 0 ? EXIT_SUCCESS : EXIT_FAILURE;
}

}  // namespace dpumesh::grpc::testing

#endif  // DPUMESH_GRPC_TESTS_TEST_SUPPORT_H
