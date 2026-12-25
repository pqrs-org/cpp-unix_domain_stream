#include <atomic>
#include <chrono>
#include <cstdlib>
#include <future>
#include <pqrs/unix_domain_stream.hpp>
#include <string_view>
#include <thread>

using namespace std::chrono_literals;
using namespace pqrs::unix_domain_stream;
namespace pqrs::unix_domain_stream::impl {
class runtime_test_access final {
public:
  static std::weak_ptr<runtime> observe() { return runtime::get_shared_instance(); }
};
} // namespace pqrs::unix_domain_stream::impl
namespace {
// Constructed before all owners; verifies teardown after all of them and after
// the function-local static runtime owner have been destroyed.
struct exit_observer final {
  std::weak_ptr<impl::runtime> runtime;
  std::thread::id main_thread;
  ~exit_observer() {
    if (!runtime.expired() || std::this_thread::get_id() != main_thread) {
      std::abort();
    }
  }
} observer;
std::shared_ptr<pqrs::dispatcher::hardware_time_source> clock_source;
std::shared_ptr<pqrs::dispatcher::dispatcher> dispatcher;
std::unique_ptr<server> listener;
std::unique_ptr<client> connection;
std::atomic_bool bound{false}, ready{false}, request_received{false};
class task final : public pqrs::dispatcher::dispatcher_client {
public:
  explicit task() : dispatcher_client(dispatcher) {}
  ~task() override { detach_from_dispatcher(); }
};
std::unique_ptr<task> teardown_task;
bool destroy_on_dispatcher{false}, destroy_on_caller{false}, create_during_exit{false};
std::filesystem::path late_socket_path;
struct final_cleanup final {
  ~final_cleanup() {
    // The function-local static owner was initialized later and must already
    // be gone. Neither pending I/O nor peers may retain runtime ownership.
    const long owners = (connection ? 1 : 0) + (listener ? 1 : 0);
    if (observer.runtime.use_count() != owners) {
      std::abort();
    }
    if (create_during_exit) {
      auto client_result = client::make({.dispatcher = dispatcher, .socket_file_path = late_socket_path});
      auto server_result = server::make({.dispatcher = dispatcher, .socket_file_path = late_socket_path});
      if (client_result || client_result.error() != make_error::runtime_shutting_down ||
          server_result || server_result.error() != make_error::runtime_shutting_down) {
        std::abort();
      }
    }
    if (destroy_on_dispatcher) {
      std::promise<void> done;
      auto finished = done.get_future();
      teardown_task->enqueue_to_dispatcher([&] {
        connection.reset();
        listener.reset();
        done.set_value();
      });
      finished.get();
      teardown_task.reset();
    } else if (destroy_on_caller) {
      connection.reset();
      listener.reset();
    }
  }
} cleanup;
template <class Predicate>
void wait_for(Predicate predicate) {
  auto end = std::chrono::steady_clock::now() + 3s;
  while (!predicate()) {
    if (std::chrono::steady_clock::now() > end) {
      std::abort();
    }
    std::this_thread::sleep_for(1ms);
  }
}
} // namespace
int main(int argc, char** argv) {
  if (argc != 3) {
    return 2;
  }
  observer.main_thread = std::this_thread::get_id();
  clock_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
  dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(clock_source);
  const std::string_view mode = argv[1];
  if (mode != "client") {
    auto result = server::make({.dispatcher = dispatcher, .socket_file_path = argv[2], .handlers = {.bound = [] {
                                                                                                      bound = true;
                                                                                                    },
                                                                                                    .request_received = [](auto, auto, auto) {
                                                                                                      request_received = true;
                                                                                                    }}});
    if (!result) {
      return 3;
    }
    listener = std::move(*result);
    wait_for([] {
      return bound.load();
    });
  }
  if (mode != "server") {
    auto result = client::make({.dispatcher = dispatcher, .socket_file_path = argv[2], .handlers = {.session_started = [](const auto&, const auto&) {
                                                                                         ready = true;
                                                                                       }}});
    if (!result) {
      return 4;
    }
    connection = std::move(*result);
    if (listener) {
      wait_for([] {
        return ready.load();
      });
      if (connection->async_request({42}, 1h, [](auto) {}) != submission_result::accepted) {
        return 5;
      }
      wait_for([] {
        return request_received.load();
      });
    }
  }
  observer.runtime = impl::runtime_test_access::observe();
  destroy_on_dispatcher = mode == "dispatcher";
  if (destroy_on_dispatcher) {
    teardown_task = std::make_unique<task>();
  }
  destroy_on_caller = mode == "caller";
  create_during_exit = mode == "late-create" || mode == "late-create-live";
  if (create_during_exit) {
    late_socket_path = argv[2];
    if (mode == "late-create") {
      // Reproduce a late factory after all transports and the static owner
      // have released the runtime. The dispatcher still outlives cleanup.
      connection.reset();
      listener.reset();
    }
  }
  // Global modes deliberately leave live transports, accepts, timers and an
  // unanswered request for static destruction. No early dispatcher termination.
}
