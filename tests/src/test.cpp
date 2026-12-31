#include "test_expectations.hpp"
#include <array>
#include <asio/local/connect_pair.hpp>
#include <atomic>
#include <boost/ut.hpp>
#include <cstdlib>
#include <fstream>
#include <functional>
#include <future>
#include <iostream>
#include <limits>
#include <pqrs/unix_domain_stream.hpp>
#include <pqrs/unix_domain_stream/impl/operation_deadline.hpp>
#include <pqrs/unix_domain_stream/impl/protocol.hpp>
#include <signal.h>
#include <spawn.h>
#include <stdexcept>
#include <sys/wait.h>
#include <thread>
#include <type_traits>
#include <unistd.h>
#include <unordered_set>
#include <utility>

// Test tasks detach their dispatcher registration on scope exit.
class test_dispatcher_client final : public pqrs::dispatcher::dispatcher_client {
public:
  explicit test_dispatcher_client(std::weak_ptr<pqrs::dispatcher::dispatcher> dispatcher)
      : dispatcher_client(std::move(dispatcher)) {
  }

  ~test_dispatcher_client() override {
    detach_from_dispatcher();
  }
};

namespace pqrs::unix_domain_stream::impl {

class state_test_access final {
public:
  template <typename State>
  static std::unique_ptr<State> make(
      std::weak_ptr<pqrs::dispatcher::dispatcher> dispatcher,
      const std::filesystem::path& path,
      const std::conditional_t<std::is_same_v<State, client_state>, client_options, server_options>& options,
      std::function<bool(const peer_credentials&)> verifier,
      typename State::handlers callbacks = {}) {
    return std::make_unique<State>(validated_arguments{},
                                   not_null_shared_ptr_t<runtime>{runtime::get_shared_instance()},
                                   dispatcher,
                                   path,
                                   options,
                                   std::move(verifier),
                                   std::move(callbacks));
  }
};

class runtime_test_access final {
public:
  [[nodiscard]] static asio::io_context& get_io_context() {
    return runtime::get_io_context();
  }

  // Call on the I/O runtime thread.
  [[nodiscard]] static size_t socket_file_path_owner_count() {
    return runtime::get_instance().socket_file_path_owners_.size();
  }
};

class peer_test_access final {
public:
  [[nodiscard]] static size_t pending_receive_count(const peer& p) {
    return p.pending_receive_count_->load();
  }

  static void mark_health_check_peer(peer& p) {
    p.close_after_write_ = true;
  }

  static void handle_error(peer& p, const asio::error_code& error) {
    p.handle_error(error);
  }

  // Call on the peer's socket executor, or while that executor is idle.
  struct buffers final {
    size_t read_capacity;
    bool read_in_progress;
    size_t queued_writes;
    bool write_in_progress;
  };

  [[nodiscard]] static buffers inspect_buffers(const peer& p) {
    return {p.read_body_.capacity(),
            p.reading_body_,
            p.write_queue_.size(),
            p.writing_frame_.has_value()};
  }

  template <typename Handler, typename... Args>
  static void emit(peer& p, Handler peer::handlers::* member, const Args&... args) {
    p.notify(member,
             args...);
  }
};

class client_test_access final {
public:
  // Call on the I/O runtime thread.
  static std::shared_ptr<peer> get_peer(client_state& client) {
    return client.peer_;
  }

  // Call on the I/O runtime thread.
  static void close_peer(client_state& client) {
    client.close_peer(asio::error::operation_aborted);
  }
};

class server_test_access final {
public:
  static void bind(server_state& server) { server.bind(); }

  // Model the probe taking the last slot before the current accept completes.
  // No listener is bound, so this controls the accept ordering deterministically.
  static std::array<bool, 3> exercise_probe_contention(
      server_state& server, bool resume, bool finishing_probe, std::vector<asio::local::stream_protocol::socket>& remote_sockets) {
    auto& io = runtime_test_access::get_io_context();
    auto accept_pair = [&] {
      asio::local::stream_protocol::socket accepted(io);
      remote_sockets.emplace_back(io);
      asio::local::connect_pair(accepted,
                                remote_sockets.back());
      server.handle_accepted_socket(std::move(accepted),
                                    server.notification_scope_.capture());
    };
    accept_pair();
    const auto first = server.peers_.begin()->first;
    if (finishing_probe) {
      peer_test_access::mark_health_check_peer(*server.peers_.at(first));
    } else {
      server.socket_path_health_check_timeout_ = std::make_shared<asio::steady_timer>(io);
    }
    accept_pair();
    const bool deferred = server.pending_accept_.has_value() && server.peers_.size() == 1;
    bool resumed = true;
    if (resume) {
      server.close_peer(first);
      resumed = !server.pending_accept_ && server.peers_.size() == 1 && !server.peers_.contains(first);
      accept_pair();
    }
    // Once a finishing probe has been removed, an ordinary full peer slot
    // rejects the next socket instead of deferring it.
    const bool still_probing = !resume || !finishing_probe;
    return {deferred,
            resumed,
            server.pending_accept_.has_value() == still_probing};
  }

  static void start_notifications(server_state& server) {
    server.notification_scope_.start();
  }

  // Call on the I/O runtime thread.
  static std::weak_ptr<peer> get_peer(server_state& server, peer_id id) {
    return make_weak(server.peers_.at(id));
  }

  // Call on the I/O runtime thread.
  static std::weak_ptr<peer> get_first_peer(server_state& server) {
    if (server.peers_.empty()) {
      return {};
    }
    return make_weak(server.peers_.begin()->second);
  }

  // Call on the I/O runtime thread.
  static void close_peer(server_state& server, peer_id id) {
    server.close_peer(id);
  }

  // Call on the I/O runtime thread.
  static void close_all_peers(server_state& server) {
    server.close_all_peers();
  }

  // Call on the dispatcher thread, just like the periodic health-check timer.
  static void start_socket_path_health_check(server_state& server) {
    server.socket_path_health_check();
  }

  // Call on the I/O runtime thread.
  [[nodiscard]] static std::shared_ptr<peer> get_socket_path_health_check_peer(server_state& server) {
    return server.socket_path_health_check_peer_;
  }

  // Call on the I/O runtime thread.
  [[nodiscard]] static bool socket_path_health_check_in_progress(server_state& server) {
    return server.socket_path_health_check_timeout_ != nullptr;
  }

  // Call on the I/O runtime thread.
  [[nodiscard]] static bool acceptor_is_open(server_state& server) {
    return server.acceptor_ && server.acceptor_->is_open();
  }

  // Call on the I/O runtime thread.
  static auto make_accept_completion(server_state& server) {
    auto token = server.notification_scope_.capture();
    auto generation = server.acceptor_generation_;
    return [&server, token, generation](const asio::error_code& error,
                                        asio::local::stream_protocol::socket socket) {
      server.handle_accept(error,
                           std::move(socket),
                           token,
                           generation);
    };
  }

  // Call on the I/O runtime thread.
  static void close_acceptor(server_state& server) {
    server.close_acceptor();
  }

  // Capture the timeout handler's session and probe, then invoke on the I/O
  // thread after the next probe starts without depending on timer ordering.
  static std::function<void()> make_socket_path_health_check_timeout(server_state& server) {
    auto token = server.notification_scope_.capture();
    auto timeout = server.socket_path_health_check_timeout_;
    return [&server, token, timeout] {
      server.handle_socket_path_health_check_failed(token,
                                                    timeout);
    };
  }

  // Call on the I/O runtime thread.
  static std::optional<peer_id> first_peer_id(const server_state& server) {
    if (server.peers_.empty()) {
      return std::nullopt;
    }
    return server.peers_.begin()->first;
  }

  static bool has_submission_target(server_state& server, peer_id id) {
    return !server.find_submission_target(id).expired();
  }

  // Call on the dispatcher thread.
  static bool has_exposed_peer(server_state& server, peer_id id) {
    return server.has_exposed_peer(id);
  }
};

} // namespace pqrs::unix_domain_stream::impl

namespace {
template <typename Function>
void run_on_dispatcher(const std::shared_ptr<pqrs::dispatcher::dispatcher>& dispatcher, Function&& function) {
  if (dispatcher->dispatcher_thread()) {
    function();
    return;
  }
  auto work = std::make_shared<std::packaged_task<void()>>(std::forward<Function>(function));
  auto result = work->get_future();
  test_dispatcher_client task(dispatcher);
  if (!task.enqueue_to_dispatcher([work] {
        (*work)();
      })) {
    throw std::runtime_error("dispatcher rejected setup");
  }
  result.get();
}

template <typename T>
std::unique_ptr<T> make_transport(typename T::make_parameters parameters) {
  auto result = T::make(std::move(parameters));
  if (!result) {
    std::abort();
  }
  return std::move(*result);
}

const std::filesystem::path server_socket_file_path =
    std::filesystem::path("tmp") /
    ("server-" + std::to_string(::getpid()) + ".sock");

static_assert(std::is_same_v<pqrs::unix_domain_stream::request_result::value_type,
                             pqrs::not_null_shared_ptr_t<const std::vector<uint8_t>>>);

using async_request_test_result = std::pair<asio::error_code, std::shared_ptr<const std::vector<uint8_t>>>;

async_request_test_result split_request_result(pqrs::unix_domain_stream::request_result result) {
  if (!result) {
    return {result.error(),
            nullptr};
  }
  return {{},
          result->get()};
}

struct test_options final {
  struct parameters final {
    pqrs::unix_domain_stream::common_options::parameters common;
    pqrs::unix_domain_stream::client_options::parameters client;
    pqrs::unix_domain_stream::server_options::parameters server;
  };

  test_options() = default;

  explicit test_options(const parameters& parameters)
      : client(parameters.common,
               parameters.client),
        server(parameters.common,
               parameters.server) {
  }

  static parameters make_parameters(
      const pqrs::unix_domain_stream::common_options::parameters& common,
      const pqrs::unix_domain_stream::client_options::parameters& client,
      const pqrs::unix_domain_stream::server_options::parameters& server) {
    return {
        .common = common,
        .client = client,
        .server = server,
    };
  }

  operator const pqrs::unix_domain_stream::client_options&() const {
    return client;
  }

  operator const pqrs::unix_domain_stream::server_options&() const {
    return server;
  }

  pqrs::unix_domain_stream::client_options client;
  pqrs::unix_domain_stream::server_options server;
};

test_options make_options() {
  return test_options(
      test_options::make_parameters(
          {
              .write_timeout = std::chrono::milliseconds(1000),
              .max_send_queue_size = 128,
          },
          {
              .reconnect_interval = std::chrono::milliseconds(100),
          },
          {
              .bind_retry_interval = std::chrono::milliseconds(100),
          }));
}

template <typename T>
bool wait_until(T predicate,
                std::chrono::milliseconds timeout = std::chrono::milliseconds(3000)) {
  auto deadline = std::chrono::steady_clock::now() + timeout;

  while (std::chrono::steady_clock::now() < deadline) {
    if (predicate()) {
      return true;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }

  return predicate();
}

void prepare_socket_file_path(const std::filesystem::path& path) {
  std::error_code error_code;
  std::filesystem::create_directories(path.parent_path(),
                                      error_code);
  std::filesystem::remove(path,
                          error_code);
}

bool wait_dispatcher_barrier(pqrs::not_null_shared_ptr_t<pqrs::dispatcher::dispatcher> dispatcher,
                             std::chrono::milliseconds timeout = std::chrono::milliseconds(3000)) {
  test_dispatcher_client barrier(dispatcher.get());
  auto promise = std::make_shared<std::promise<void>>();
  auto future = promise->get_future();

  if (!barrier.enqueue_to_dispatcher([promise] {
        promise->set_value();
      })) {
    return false;
  }

  return future.wait_for(timeout) == std::future_status::ready;
}

template <typename Function>
auto invoke_on_io_context(Function function) {
  using result_type = std::invoke_result_t<Function>;
  auto task = std::make_shared<std::packaged_task<result_type()>>(std::move(function));
  auto result = task->get_future();
  asio::post(pqrs::unix_domain_stream::impl::runtime_test_access::get_io_context(), [task] {
    (*task)();
  });
  return result.get();
}

} // namespace

template <typename T>
concept has_public_connect = requires(T& value) { value.connect(typename T::handlers{}); };
static_assert(!has_public_connect<pqrs::unix_domain_stream::client> &&
              !has_public_connect<pqrs::unix_domain_stream::server>);

template <typename T>
concept has_public_start = requires(T& value) { value.async_start(); };
template <typename T>
concept has_public_stop = requires(T& value) { value.async_stop(); };
static_assert(!has_public_start<pqrs::unix_domain_stream::client> &&
              !has_public_start<pqrs::unix_domain_stream::server>);
static_assert(!has_public_stop<pqrs::unix_domain_stream::client> &&
              !has_public_stop<pqrs::unix_domain_stream::server>);

// Keep the facade's existing const-qualified asynchronous API.
static_assert(requires(const pqrs::unix_domain_stream::client& value) {
  value.async_send(std::vector<uint8_t>{});
  value.async_invalidate_connection();
});
static_assert(requires(const pqrs::unix_domain_stream::server& value) {
  value.async_send(1,
                   std::vector<uint8_t>{});
  value.async_close_peer(1,
                         2);
});

template <typename T>
concept has_unguarded_close_peer = requires(T& value) { value.async_close_peer(1); };
static_assert(!has_unguarded_close_peer<pqrs::unix_domain_stream::server>);

extern char** environ;

int main(int, char** argv) {
  static_assert(!std::is_constructible_v<pqrs::unix_domain_stream::client,
                                         std::weak_ptr<pqrs::dispatcher::dispatcher>,
                                         const std::filesystem::path&,
                                         const pqrs::unix_domain_stream::client_options&>);
  static_assert(!std::is_constructible_v<pqrs::unix_domain_stream::server,
                                         std::weak_ptr<pqrs::dispatcher::dispatcher>,
                                         const std::filesystem::path&,
                                         const pqrs::unix_domain_stream::server_options&>);
  static_assert(!std::is_default_constructible_v<pqrs::unix_domain_stream::impl::validated_arguments>);
  static_assert(!std::is_constructible_v<pqrs::unix_domain_stream::impl::client_state,
                                         std::weak_ptr<pqrs::dispatcher::dispatcher>,
                                         const std::filesystem::path&,
                                         const pqrs::unix_domain_stream::client_options&,
                                         std::function<bool(const pqrs::unix_domain_stream::peer_credentials&)>>);
  static_assert(!std::is_constructible_v<pqrs::unix_domain_stream::impl::server_state,
                                         std::weak_ptr<pqrs::dispatcher::dispatcher>,
                                         const std::filesystem::path&,
                                         const pqrs::unix_domain_stream::server_options&,
                                         std::function<bool(const pqrs::unix_domain_stream::peer_credentials&)>>);
  using namespace boost::ut;
  using namespace boost::ut::literals;
  using pqrs::unix_domain_stream::submission_result;

  "unix_domain_stream::factory_retains_handlers_before_automatic_startup"_test = [] {
    test_expectations expect;
    using namespace pqrs::unix_domain_stream;
    auto source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(source);
    prepare_socket_file_path(server_socket_file_path);
    std::promise<bool> bound;
    auto ready = bound.get_future();
    auto result = server::make({
        .dispatcher = dispatcher,
        .socket_file_path = server_socket_file_path,
        .options = {},
        .handlers = {
            .bound = [&] {
              bound.set_value(dispatcher->dispatcher_thread());
            },
        },
    });
    expect(static_cast<bool>(result)) << fatal;
    expect(ready.wait_for(std::chrono::seconds(3)) == std::future_status::ready) << fatal;
    expect(ready.get());
    result->reset();

    expect(!std::filesystem::exists(server_socket_file_path));
    dispatcher->terminate();
  };

  "unix_domain_stream::destruction_discards_queued_startup_handlers"_test = [] {
    test_expectations expect;
    using namespace pqrs::unix_domain_stream;
    for (bool invalid_path : {false,
                              true}) {
      auto source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
      auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(source);
      prepare_socket_file_path(server_socket_file_path);
      std::atomic_size_t callbacks{0};
      {
        test_dispatcher_client setup(dispatcher);
        std::unique_ptr<server> owner;
        std::promise<void> destroyed;
        auto done = destroyed.get_future();
        run_on_dispatcher(dispatcher, [&] {
          auto result = server::make({
              .dispatcher = dispatcher,
              .socket_file_path = invalid_path ? std::filesystem::path(std::string(256,
                                                                                   'x'))
                                               : server_socket_file_path,
              .options = {},
              .handlers = {
                  .bound = [&] {
                    ++callbacks;
                  },
                  .bind_failed = [&](const auto&) {
                    ++callbacks;
                  },
              },
          });
          expect(static_cast<bool>(result)) << fatal;
          owner = std::move(*result);
          // The factory queued startup ahead of this task. Its I/O work queues
          // the bound/failure notification behind this task's dispatcher barrier.
          setup.enqueue_to_dispatcher([&] {
            invoke_on_io_context([] {});
            owner.reset();
            destroyed.set_value();
          });
        });
        expect(done.wait_for(std::chrono::seconds(3)) == std::future_status::ready) << fatal;

        expect(wait_dispatcher_barrier(dispatcher));
        expect(callbacks.load() == 0_u);
        expect(!std::filesystem::exists(server_socket_file_path));
      }
      dispatcher->terminate();
    }
  };

  "unix_domain_stream::destruction_discards_pending_request_callbacks"_test = [] {
    test_expectations expect;
    using namespace pqrs::unix_domain_stream;
    auto source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(source);
    prepare_socket_file_path(server_socket_file_path);
    std::atomic_size_t received{0}, ended{0}, completed{0};
    std::atomic_bool connected{false};
    auto listener_result = server::make({
        .dispatcher = dispatcher,
        .socket_file_path = server_socket_file_path,
        .options = {},
        .handlers = {
            .session_ended = [&](const auto&,
                                 const auto&) {
              ++ended;
            },
            .request_received = [&](auto,
                                    const auto&) {
              ++received;
            },
        },
    });
    expect(static_cast<bool>(listener_result)) << fatal;
    auto connection_result = client::make({
        .dispatcher = dispatcher,
        .socket_file_path = server_socket_file_path,
        .options = {},
        .handlers = {
            .session_started = [&](const auto&,
                                   const auto&) {
              connected = true;
            },
        },
    });
    expect(static_cast<bool>(connection_result)) << fatal;
    expect(wait_until([&] {
      return connected.load();
    })) << fatal;
    expect((*connection_result)->async_request({42},
                                               std::chrono::hours(1), [&](pqrs::unix_domain_stream::request_result) {
                                                 ++completed;
                                               }) == submission_result::accepted);
    expect(wait_until([&] {
      return received == 1;
    })) << fatal;
    connection_result->reset();
    expect(wait_until([&] {
      return ended == 1;
    })) << fatal;

    expect(completed.load() == 0_u);
    listener_result->reset();

    dispatcher->terminate();
  };

  "unix_domain_stream::initial_handlers_survive_owner_destruction"_test = [] {
    test_expectations expect;
    using namespace pqrs::unix_domain_stream;
    using namespace std::chrono_literals;
    for (bool server_owner : {false,
                              true}) {
      for (bool throws : {false,
                          true}) {
        auto clock = std::make_shared<pqrs::dispatcher::hardware_time_source>();
        auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(clock);
        prepare_socket_file_path(server_socket_file_path);
        std::unique_ptr<server> listener;
        std::unique_ptr<client> connection;
        std::atomic_bool released{false};
        std::atomic_size_t failures{0};
        std::promise<void> delivered;
        auto ready = delivered.get_future();
        auto marker = std::shared_ptr<void>(nullptr, [&](void*) {
          released = true;
        });
        run_on_dispatcher(dispatcher, [&] {
          std::function<void(const session_context&,
                             const peer_credentials&)>
              on_start = [&, marker](const auto&,
                                     const auto&) {
                expect(dispatcher->dispatcher_thread());
                if (server_owner) {
                  listener.reset();
                } else {
                  connection.reset();
                }
                expect(!released.load());
                delivered.set_value();
                if (throws) {
                  throw std::runtime_error("destroyed owner handler failure");
                }
              };
          listener = make_transport<server>({
              .dispatcher = dispatcher,
              .socket_file_path = server_socket_file_path,
              .handlers = {
                  .transport_failed = [&](auto) {
                    ++failures;
                  },
                  .session_started = server_owner ? on_start : nullptr,
              },
          });
          connection = make_transport<client>({
              .dispatcher = dispatcher,
              .socket_file_path = server_socket_file_path,
              .handlers = {
                  .transport_failed = [&](auto) {
                    ++failures;
                  },
                  .session_started = server_owner ? nullptr : on_start,
              },
          });
          on_start = nullptr;
          marker.reset();
        });
        expect(ready.wait_for(3s) == std::future_status::ready) << fatal;
        expect(wait_dispatcher_barrier(dispatcher));
        expect(released.load());
        expect(failures.load() == 0_u);
        connection.reset();
        listener.reset();
        dispatcher->terminate();
      }
    }
  };

  "unix_domain_stream::request_completion_can_destroy_owner_before_throwing"_test = [] {
    test_expectations expect;
    using namespace pqrs::unix_domain_stream;
    using namespace std::chrono_literals;
    for (bool server_owner : {false,
                              true}) {
      auto clock = std::make_shared<pqrs::dispatcher::hardware_time_source>();
      auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(clock);
      prepare_socket_file_path(server_socket_file_path);
      std::unique_ptr<server> listener;
      std::unique_ptr<client> connection;
      std::atomic<peer_id> id{0};
      std::atomic_bool connected{false}, released{false};
      std::atomic_size_t failures{0};
      run_on_dispatcher(dispatcher, [&] {
        listener = make_transport<server>({
            .dispatcher = dispatcher,
            .socket_file_path = server_socket_file_path,
            .handlers = {
                .transport_failed = [&](auto) {
                  ++failures;
                },
                .session_started = [&](const auto& context,
                                       const auto&) {
                  id = context.peer.value();
                },
                .request_received = [&](auto request,
                                        auto data) {
                  expect(listener->async_respond(request,
                                                 *data) == submission_result::accepted);
                },
            },
        });
        connection = make_transport<client>({
            .dispatcher = dispatcher,
            .socket_file_path = server_socket_file_path,
            .handlers = {
                .transport_failed = [&](auto) {
                  ++failures;
                },
                .session_started = [&](const auto&,
                                       const auto&) {
                  connected = true;
                },
                .request_received = [&](auto request,
                                        auto data) {
                  expect(connection->async_respond(request,
                                                   *data) == submission_result::accepted);
                },
            },
        });
      });
      expect(wait_until([&] {
        return connected && id != 0;
      })) << fatal;
      std::promise<void> completed;
      auto ready = completed.get_future();
      auto marker = std::shared_ptr<void>(nullptr, [&](void*) {
        released = true;
      });
      run_on_dispatcher(dispatcher, [&] {
        auto callback = [&, marker](request_result result) {
          expect(static_cast<bool>(result));
          if (server_owner) {
            listener.reset();
          } else {
            connection.reset();
          }
          expect(!released.load());
          completed.set_value();
          throw std::runtime_error("destroyed owner completion failure");
        };
        auto submitted = server_owner
                             ? listener->async_request(id, {42},
                                                       std::move(callback))
                             : connection->async_request({42},
                                                         std::move(callback));
        expect(submitted == submission_result::accepted);
        marker.reset();
      });
      expect(ready.wait_for(3s) == std::future_status::ready) << fatal;
      expect(wait_dispatcher_barrier(dispatcher));
      expect(released.load());
      expect(failures.load() == 0_u);
      connection.reset();
      listener.reset();
      dispatcher->terminate();
    }
  };

  "unix_domain_stream::server_destruction_after_bind_failed"_test = [] {
    test_expectations expect;
    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);
    std::promise<void> destroyed;
    auto cleanup = std::make_unique<test_dispatcher_client>(dispatcher);
    std::unique_ptr<pqrs::unix_domain_stream::server> server;
    run_on_dispatcher(dispatcher, [&] {
      server = make_transport<pqrs::unix_domain_stream::server>({
          .dispatcher = dispatcher,
          .socket_file_path = std::string(256,
                                          'x'),
          .handlers = {
              .bind_failed = [&](const auto& error_code) {
                expect(error_code == asio::error::name_too_long);
                cleanup->enqueue_to_dispatcher([&] {
                  server.reset();
                  destroyed.set_value();
                });
              },
          },
      });
    });
    expect(destroyed.get_future().wait_for(std::chrono::seconds(3)) == std::future_status::ready);
    server.reset();

    cleanup.reset();
    dispatcher->terminate();
  };

  "unix_domain_stream::bind_preserves_regular_files"_test = [] {
    test_expectations expect;
    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);
    prepare_socket_file_path(server_socket_file_path);
    std::ofstream(server_socket_file_path) << "keep this file";

    std::unique_ptr<pqrs::unix_domain_stream::server> server;
    std::atomic_bool bind_failed = false;
    run_on_dispatcher(dispatcher, [&] {
      server = make_transport<pqrs::unix_domain_stream::server>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = make_options(),
          .handlers = {
              .bind_failed = [&](const auto& error_code) {
                expect(error_code == asio::error::address_in_use);
                bind_failed.store(true);
              },
          },
      });
    });

    expect(wait_until([&] {
      return bind_failed.load();
    }));
    server.reset();

    expect(std::filesystem::is_regular_file(server_socket_file_path));
    std::string content;
    {
      std::ifstream file(server_socket_file_path);
      std::getline(file,
                   content);
    }
    expect(content == "keep this file");
    std::filesystem::remove(server_socket_file_path);
    dispatcher->terminate();
  };

  "constructor verifier copy exception"_test = [] {
    test_expectations expect;
    struct throwing_verifier {
      throwing_verifier() = default;
      throwing_verifier(const throwing_verifier&) {
        throw std::runtime_error("verifier copy failed");
      }
      throwing_verifier(throwing_verifier&&) = default;
      bool operator()(const pqrs::unix_domain_stream::peer_credentials&) const {
        return true;
      }
    };

    auto source = std::make_shared<pqrs::dispatcher::pseudo_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(source);
    // Move into the public constructor; the verifier copy throws after the
    // directly owned state's dispatcher_client base has attached.
    expect(throws<std::runtime_error>([&] {
      auto client = make_transport<pqrs::unix_domain_stream::client>({
          .dispatcher = dispatcher,
          .socket_file_path = "unused.sock",
          .options = pqrs::unix_domain_stream::client_options{},
          .verify_peer = throwing_verifier{},
      });
    }));
    expect(throws<std::runtime_error>([&] {
      auto server = make_transport<pqrs::unix_domain_stream::server>({
          .dispatcher = dispatcher,
          .socket_file_path = "unused.sock",
          .options = pqrs::unix_domain_stream::server_options{},
          .verify_peer = throwing_verifier{},
      });
    }));
  };

  "unix_domain_stream::empty_peer_verifier_is_rejected_at_construction"_test = [] {
    test_expectations expect;
    using namespace pqrs::unix_domain_stream;
    auto source = std::make_shared<pqrs::dispatcher::pseudo_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(source);
    expect(static_cast<bool>(client::make({
        .dispatcher = dispatcher,
        .socket_file_path = server_socket_file_path,
    })));
    expect(static_cast<bool>(server::make({
        .dispatcher = dispatcher,
        .socket_file_path = server_socket_file_path,
    })));
    auto invalid_client = client::make({
        .dispatcher = dispatcher,
        .socket_file_path = server_socket_file_path,
        .options = {},
        .handlers = {},
        .verify_peer = {},
    });
    auto invalid_server = server::make({
        .dispatcher = dispatcher,
        .socket_file_path = server_socket_file_path,
        .options = {},
        .handlers = {},
        .verify_peer = {},
    });
    expect(!invalid_client);
    expect(!invalid_server);
    expect(invalid_client.error() == make_error::empty_peer_verifier);
    expect(invalid_server.error() == make_error::empty_peer_verifier);
    dispatcher->terminate();
  };

  "unix_domain_stream::request_manager_ignores_completed_request_timeout"_test = [] {
    test_expectations expect;
    std::cout << "TEST_CASE(unix_domain_stream::request_manager_ignores_completed_request_timeout)" << std::endl;

    enum class completion { response,
                            late_response,
                            peer_closed,
                            stopped,
                            timeout };
    for (auto mode : {completion::response,
                      completion::late_response,
                      completion::peer_closed,
                      completion::stopped,
                      completion::timeout}) {
      auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
      auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);
      asio::io_context io_ctx;
      pqrs::unix_domain_stream::request_id id = 0;
      size_t timeout_actions = 0;
      std::atomic_size_t results = 0;
      asio::error_code result;

      {
        test_dispatcher_client owner(dispatcher);
        pqrs::unix_domain_stream::impl::request_manager requests(io_ctx,
                                                                 owner,
                                                                 1);
        // Both timers have expired before run(). The earlier handler completes
        // the request while its successful timeout handler is already queued,
        // reproducing the case where cancel() can no longer suppress that handler.
        asio::steady_timer earlier(io_ctx);
        earlier.expires_at(asio::steady_timer::clock_type::now() - std::chrono::hours(1));
        earlier.async_wait([&](const auto&) {
          switch (mode) {
            case completion::response:
              requests.complete(1,
                                id, {},
                                std::make_shared<const std::vector<uint8_t>>());
              break;
            case completion::late_response:
              requests.complete_response(1,
                                         id, {}, [&expect] {
                                           expect(false) << "a late response must not reserve a delivery slot";
                                           return std::shared_ptr<const void>{};
                                         });
              break;
            case completion::peer_closed:
              requests.complete_peer(1,
                                     asio::error::connection_reset);
              break;
            case completion::stopped:
              requests.complete_all(asio::error::operation_aborted);
              break;
            case completion::timeout:
              break;
          }
        });
        id = requests.add(1,
                          asio::steady_timer::clock_type::now() - std::chrono::milliseconds(1), [&](pqrs::unix_domain_stream::request_result completion_result) {
                            auto [error_code, ignored_data] = split_request_result(std::move(completion_result));
                            result = error_code;
                            ++results;
                          },
                          [&](auto) {
                            ++timeout_actions;
                          })
                 .value();
        io_ctx.run();
        expect(wait_dispatcher_barrier(dispatcher));
        expect(results.load() == 1);
        // A genuinely pending request must still time out and run its close action.
        auto expected = mode == completion::response ? asio::error_code{} : mode == completion::peer_closed ? asio::error::make_error_code(asio::error::connection_reset)
                                                                        : mode == completion::stopped       ? asio::error::make_error_code(asio::error::operation_aborted)
                                                                                                            : asio::error::make_error_code(asio::error::timed_out);
        expect(result == expected);
        expect(timeout_actions == ((mode == completion::timeout || mode == completion::late_response) ? 1u : 0u));
      }
      dispatcher->terminate();
    }
  };

  "unix_domain_stream::io_timeouts_handle_extreme_millisecond_values"_test = [] {
    test_expectations expect;
    using namespace pqrs::unix_domain_stream::impl;
    using namespace std::chrono_literals;
    using std::chrono::milliseconds;

    for (auto timeout : {milliseconds::min(),
                         milliseconds::max()}) {
      auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
      auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);
      asio::io_context io_context;
      bool deadline_expired = false;
      std::promise<asio::error_code> result;
      auto completion = result.get_future();
      {
        test_dispatcher_client owner(dispatcher);
        request_manager requests(io_context,
                                 owner,
                                 1);
        operation_deadline deadline(io_context.get_executor());

        deadline.start(timeout, [&] {
          deadline_expired = true;
        });
        auto id = requests.add(std::nullopt,
                               asio_helper::time_point::after(timeout), [&](pqrs::unix_domain_stream::request_result completion_result) {
                                 auto [error, ignored_data] = split_request_result(std::move(completion_result));
                                 result.set_value(error);
                               });

        io_context.poll();
        auto expires_immediately = timeout < 0ms;
        expect(deadline_expired == expires_immediately);
        expect(wait_dispatcher_barrier(dispatcher));
        expect((completion.wait_for(0ms) == std::future_status::ready) == expires_immediately);

        // Even a request with the largest timeout can complete and cancel its timer.
        requests.complete(id.value(), {},
                          std::make_shared<const std::vector<uint8_t>>());
        deadline.cancel();
        io_context.restart();
        io_context.poll();
        expect(wait_dispatcher_barrier(dispatcher));
        if (expect(completion.wait_for(0ms) == std::future_status::ready)) {
          auto error = completion.get();
          if (expires_immediately) {
            expect(error == asio::error::timed_out);
          } else {
            expect(!error);
          }
        }
      }
    }
  };

  "unix_domain_stream::long_dispatcher_intervals_preserve_the_deadline"_test = [] {
    test_expectations expect;
    using namespace pqrs::unix_domain_stream::impl;
    using namespace std::chrono_literals;

    auto time_source = std::make_shared<pqrs::dispatcher::pseudo_time_source>();
    time_source->set_now(pqrs::dispatcher::time_point(10ms));
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);
    std::promise<void> called;
    auto completion = called.get_future();

    struct scheduled_task_owner final : pqrs::dispatcher::dispatcher_client {
      explicit scheduled_task_owner(std::weak_ptr<pqrs::dispatcher::dispatcher> dispatcher)
          : dispatcher_client(std::move(dispatcher)) {}
      ~scheduled_task_owner() override { detach_from_dispatcher(); }
      pqrs::dispatcher::extra::debounced_task task{*this};
    };
    {
      scheduled_task_owner owner(dispatcher);
      schedule_after(owner,
                     owner.task,
                     std::chrono::milliseconds::max(), [&] {
                       called.set_value();
                     });
      expect(wait_dispatcher_barrier(dispatcher));
      expect(completion.wait_for(0ms) == std::future_status::timeout);

      const auto latest = pqrs::dispatcher::time_point::max();
      time_source->set_now(latest - 1ms);
      dispatcher->invoke();
      expect(wait_dispatcher_barrier(dispatcher));
      expect(completion.wait_for(0ms) == std::future_status::timeout);

      time_source->set_now(latest);
      dispatcher->invoke();
      expect(completion.wait_for(3s) == std::future_status::ready);
    }
  };

  "unix_domain_stream::maximum_dispatcher_intervals_do_not_retry_immediately"_test = [] {
    test_expectations expect;
    using namespace pqrs::unix_domain_stream;
    using namespace std::chrono_literals;

    const auto interval = std::chrono::milliseconds::max();
    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);
    prepare_socket_file_path(server_socket_file_path);
    const server_options server_parameters({}, {.bind_retry_interval = interval,
                                                .socket_path_health_check_interval = interval});
    const client_options client_parameters({}, {.reconnect_interval = interval});
    std::atomic_size_t bound = 0;
    std::atomic_size_t bind_failures = 0;
    std::atomic_size_t connect_failures = 0;

    std::unique_ptr<pqrs::unix_domain_stream::server> listener;
    std::unique_ptr<pqrs::unix_domain_stream::server> invalid_listener;
    std::unique_ptr<pqrs::unix_domain_stream::client> invalid_connection;
    run_on_dispatcher(dispatcher, [&] {
      listener = make_transport<pqrs::unix_domain_stream::server>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = server_parameters,
          .handlers = {.bound = [&] {
            ++bound;
          }},
      });
    });
    run_on_dispatcher(dispatcher, [&] {
      invalid_listener = make_transport<pqrs::unix_domain_stream::server>({
          .dispatcher = dispatcher,
          .socket_file_path = std::filesystem::path{},
          .options = server_parameters,
          .handlers = {.bind_failed = [&](const auto&) {
            ++bind_failures;
          }},
      });
    });
    run_on_dispatcher(dispatcher, [&] {
      invalid_connection = make_transport<pqrs::unix_domain_stream::client>({
          .dispatcher = dispatcher,
          .socket_file_path = std::filesystem::path{},
          .options = client_parameters,
          .handlers = {.connect_failed = [&](const auto&) {
            ++connect_failures;
          }},
      });
    });

    expect(wait_until([&] {
      return bound.load() >= 1 && bind_failures.load() >= 1 && connect_failures.load() >= 1;
    }));
    std::this_thread::sleep_for(250ms);
    expect(wait_dispatcher_barrier(dispatcher));
    expect(bound.load() == 1_u);
    expect(bind_failures.load() == 1_u);
    expect(connect_failures.load() == 1_u);
  };

  "unix_domain_stream::options_parameters"_test = [] {
    test_expectations expect;
    std::cout << "TEST_CASE(unix_domain_stream::options_parameters)" << std::endl;

    pqrs::unix_domain_stream::common_options::parameters common_parameters{
        .max_message_size = 123,
        .heartbeat_interval = std::chrono::milliseconds(456),
        .heartbeat_timeout = std::chrono::milliseconds(567),
        .read_timeout = std::chrono::milliseconds(678),
        .write_timeout = std::chrono::milliseconds(890),
        .max_send_queue_size = 456,
    };

    // Ensure every client initialization parameter is copied into client_options as-is.
    pqrs::unix_domain_stream::client_options client_options(
        common_parameters,
        pqrs::unix_domain_stream::client_options::parameters{
            .reconnect_interval = std::chrono::milliseconds(789),
        });

    expect(client_options.common_parameters.max_message_size == 123_i);
    expect(client_options.common_parameters.max_send_queue_size == 456_i);
    expect(client_options.client_parameters.reconnect_interval == std::chrono::milliseconds(789));
    expect(client_options.common_parameters.heartbeat_interval == std::chrono::milliseconds(456));
    expect(client_options.common_parameters.heartbeat_timeout == std::chrono::milliseconds(567));
    expect(client_options.common_parameters.read_timeout == std::chrono::milliseconds(678));
    expect(client_options.common_parameters.request_timeout == std::chrono::seconds(5));
    expect(client_options.common_parameters.write_timeout == std::chrono::milliseconds(890));

    // Ensure every server initialization parameter is copied into server_options as-is.
    pqrs::unix_domain_stream::server_options server_options(
        common_parameters,
        pqrs::unix_domain_stream::server_options::parameters{
            .bind_retry_interval = std::chrono::milliseconds(789),
            .socket_path_health_check_interval = std::chrono::milliseconds(234),
            .socket_path_health_check_timeout = std::chrono::milliseconds(345),
        });

    expect(server_options.common_parameters.max_message_size == 123_i);
    expect(server_options.common_parameters.max_send_queue_size == 456_i);
    expect(server_options.server_parameters.bind_retry_interval == std::chrono::milliseconds(789));
    expect(server_options.server_parameters.socket_path_health_check_interval == std::chrono::milliseconds(234));
    expect(server_options.server_parameters.socket_path_health_check_timeout == std::chrono::milliseconds(345));
    expect(server_options.common_parameters.heartbeat_interval == std::chrono::milliseconds(456));
    expect(server_options.common_parameters.heartbeat_timeout == std::chrono::milliseconds(567));
    expect(server_options.common_parameters.read_timeout == std::chrono::milliseconds(678));
    expect(server_options.common_parameters.request_timeout == std::chrono::seconds(5));
    expect(server_options.common_parameters.write_timeout == std::chrono::milliseconds(890));
  };

  "unix_domain_stream::queue_limits_and_timeouts_must_be_positive"_test = [] {
    test_expectations expect;
    using namespace pqrs::unix_domain_stream;
    using namespace std::chrono_literals;
    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);

    for (auto limit : {&common_options::parameters::max_send_queue_size,
                       &common_options::parameters::max_pending_send_count,
                       &common_options::parameters::max_pending_request_count,
                       &common_options::parameters::max_pending_receive_count,
                       &common_options::parameters::max_total_pending_receive_count}) {
      common_options::parameters parameters;
      parameters.*limit = 0;
      expect(!client_options(parameters).validate());
      expect(!server_options(parameters).validate());
      auto invalid_client = client::make({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = client_options(parameters),
      });
      auto invalid_server = server::make({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = server_options(parameters),
      });
      expect(!invalid_client);
      expect(!invalid_server);
      expect(invalid_client.error() == make_error::invalid_options);
      expect(invalid_server.error() == make_error::invalid_options);

      parameters.*limit = 1;
      expect(client_options(parameters).validate());
      expect(server_options(parameters).validate());
    }

    for (auto timeout : {&common_options::parameters::heartbeat_timeout,
                         &common_options::parameters::read_timeout,
                         &common_options::parameters::write_timeout,
                         &common_options::parameters::request_timeout}) {
      common_options::parameters parameters;
      for (auto invalid : {0ms,
                           -1ms}) {
        parameters.*timeout = invalid;
        expect(!client_options(parameters).validate());
        expect(!server_options(parameters).validate());
        expect(!client::make({
            .dispatcher = dispatcher,
            .socket_file_path = server_socket_file_path,
            .options = client_options(parameters),
        }));
        expect(!server::make({
            .dispatcher = dispatcher,
            .socket_file_path = server_socket_file_path,
            .options = server_options(parameters),
        }));
      }
      parameters.*timeout = 1ms;
      expect(client_options(parameters).validate());
      expect(server_options(parameters).validate());
    }

    for (auto invalid : {0ms,
                         -1ms}) {
      server_options options({}, {.socket_path_health_check_timeout = invalid});
      expect(!options.validate());
      expect(!server::make({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = options,
      }));
    }
    expect(server_options({}, {.socket_path_health_check_timeout = 1ms}).validate());
    dispatcher->terminate();
  };

  "unix_domain_stream::empty_request_completion_is_rejected"_test = [] {
    test_expectations expect;
    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);
    auto client = make_transport<pqrs::unix_domain_stream::client>({
        .dispatcher = dispatcher,
        .socket_file_path = server_socket_file_path,
    });
    auto server = make_transport<pqrs::unix_domain_stream::server>({
        .dispatcher = dispatcher,
        .socket_file_path = server_socket_file_path,
    });

    expect(client->async_request({}, {}) == pqrs::unix_domain_stream::submission_result::permanent_failure);
    expect(client->async_request({},
                                 std::chrono::seconds(1), {}) == pqrs::unix_domain_stream::submission_result::permanent_failure);
    expect(server->async_request(1, {}, {}) == pqrs::unix_domain_stream::submission_result::permanent_failure);
    expect(server->async_request(1, {},
                                 std::chrono::seconds(1), {}) == pqrs::unix_domain_stream::submission_result::permanent_failure);
  };

  using received_payload = pqrs::not_null_shared_ptr_t<const std::vector<uint8_t>>;
  static_assert(std::is_same_v<decltype(pqrs::unix_domain_stream::client::handlers::received),
                               std::function<void(received_payload)>>);
  static_assert(std::is_same_v<decltype(pqrs::unix_domain_stream::server::handlers::request_received),
                               std::function<void(pqrs::unix_domain_stream::server::request,
                                                  received_payload)>>);

  static_assert(!std::is_default_constructible_v<pqrs::unix_domain_stream::server::request>);
  static_assert(!std::is_constructible_v<pqrs::unix_domain_stream::server::request,
                                         pqrs::unix_domain_stream::peer_id, pqrs::unix_domain_stream::request_id,
                                         std::weak_ptr<pqrs::unix_domain_stream::impl::peer>>);

  "unix_domain_stream::operation_deadline_ignores_queued_expiration"_test = [] {
    test_expectations expect;
    for (bool rearm : {false,
                       true}) {
      asio::io_context io_ctx;
      pqrs::unix_domain_stream::impl::operation_deadline deadline(io_ctx.get_executor());
      asio::steady_timer earlier(io_ctx,
                                 -std::chrono::hours(1));
      size_t stale_expirations = 0;
      size_t current_expirations = 0;

      // Both timers have expired when run() starts. Asio queues both
      // completions, with the earlier one running first.
      earlier.async_wait([&](const auto& error) {
        expect(!error);
        if (rearm) {
          deadline.start(std::chrono::seconds(0), [&] {
            ++current_expirations;
          });
        } else {
          deadline.cancel();
        }
      });

      deadline.start(-std::chrono::seconds(1), [&] {
        ++stale_expirations;
      });
      io_ctx.run();
      expect(stale_expirations == 0_u);
      expect(current_expirations == static_cast<size_t>(rearm));
    }
  };

  "unix_domain_stream::bounds_pending_send_submissions"_test = [] {
    test_expectations expect;
    asio::io_context io_context;
    pqrs::unix_domain_stream::impl::send_submission_queue queue(2,
                                                                4);
    size_t processed = 0;
    size_t congested = 0;
    auto post = [&](const std::vector<uint8_t>& data) {
      return queue.post(io_context,
                        data, [&] {
                          return [&](const auto&) {
                            ++processed;
                          };
                        },
                        [] {
                          return false;
                        },
                        [&] {
                          ++congested;
                        });
    };

    expect(queue.fits(4));
    expect(!queue.fits(5));

    pqrs::unix_domain_stream::impl::send_submission_queue empty_payloads_only(1,
                                                                              0);
    expect(empty_payloads_only.fits(0));
    expect(!empty_payloads_only.fits(1));
    expect(post({1,
                 2,
                 3,
                 4}) == submission_result::accepted);
    expect(post({5}) == submission_result::retryable);
    expect(post({}) == submission_result::accepted);
    expect(post({}) == submission_result::retryable);

    io_context.run();
    expect(processed == 2_u);
    expect(congested == 2_u);
    expect(post({1,
                 2,
                 3,
                 4}) == submission_result::accepted);
    io_context.restart();
    io_context.run();
  };

  "unix_domain_stream::pending_send_congestion_reconnects_only_the_affected_peer"_test = [] {
    test_expectations expect;
    using namespace pqrs::unix_domain_stream;
    using namespace std::chrono_literals;

    for (bool server_congested : {false,
                                  true}) {
      auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
      auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);
      prepare_socket_file_path(server_socket_file_path);

      const common_options::parameters limits{.max_pending_send_count = 2,
                                              .max_pending_send_bytes = 2};
      server_options server_parameters(server_congested ? limits : common_options::parameters{});
      client_options client_parameters(server_congested ? common_options::parameters{} : limits,
                                       {.reconnect_interval = 100ms});
      std::atomic<peer_id> target_id = 0;
      std::atomic<peer_id> other_id = 0;
      std::atomic<peer_id> replacement_id = 0;
      std::atomic_size_t connections = 0;
      std::atomic_size_t other_connections = 0;
      std::atomic_size_t received_after_reconnect = 0;
      std::atomic_size_t received_from_other = 0;
      std::atomic_size_t congestion_errors = 0;
      std::atomic_size_t rejected_completions = 0;
      std::promise<asio::error_code> pending_result;
      auto completion = pending_result.get_future();

      auto exercise = [&] {
        std::unique_ptr<pqrs::unix_domain_stream::server> listener;
        std::unique_ptr<pqrs::unix_domain_stream::client> target;
        std::unique_ptr<pqrs::unix_domain_stream::client> other;
        run_on_dispatcher(dispatcher, [&] {
          listener = make_transport<pqrs::unix_domain_stream::server>({
              .dispatcher = dispatcher,
              .socket_file_path = server_socket_file_path,
              .options = server_parameters,
              .handlers = {
                  .session_started = [&](const auto& context,
                                         const auto&) {
                    auto id = context.peer.value();
                    if (target_id == 0) {
                      target_id = id;
                    } else if (other_id == 0) {
                      other_id = id;
                    } else {
                      replacement_id = id;
                    }
                  },
                  .peer_error_occurred = [&](auto id,
                                             const auto& error) {
                    if (server_congested && id == target_id && error == asio::error::no_buffer_space) {
                      ++congestion_errors;
                    }
                  },
                  .received = [&](auto id,
                                  auto data) {
                    if (id == replacement_id && *data == std::vector<uint8_t>{42}) {
                      ++received_after_reconnect;
                    }
                    if (id == other_id && *data == std::vector<uint8_t>{43}) {
                      ++received_from_other;
                    }
                  },
              },
          });
        });
        run_on_dispatcher(dispatcher, [&] {
          target = make_transport<pqrs::unix_domain_stream::client>({
              .dispatcher = dispatcher,
              .socket_file_path = server_socket_file_path,
              .options = client_parameters,
              .handlers = {
                  .session_started = [&](const auto&,
                                         const auto&) {
                    ++connections;
                  },
                  .error_occurred = [&](const auto& error) {
                    if (!server_congested && error == asio::error::no_buffer_space) {
                      ++congestion_errors;
                    }
                  },
              },
          });
        });

        if (!expect(wait_until([&] {
              return target_id != 0 && connections == 1;
            }))) {
          return;
        }

        run_on_dispatcher(dispatcher, [&] {
          other = make_transport<pqrs::unix_domain_stream::client>({
              .dispatcher = dispatcher,
              .socket_file_path = server_socket_file_path,
              .handlers = {
                  .session_started = [&](const auto&,
                                         const auto&) {
                    ++other_connections;
                  },
              },
          });
        });
        if (!expect(wait_until([&] {
              return other_id != 0 && other_connections == 1;
            }))) {
          return;
        }

        auto send = [&](const std::vector<uint8_t>& data) {
          return server_congested ? listener->async_send(target_id,
                                                         data)
                                  : target->async_send(data);
        };
        auto request = [&](const std::vector<uint8_t>& data,
                           async_request_callback callback) {
          if (server_congested) {
            return listener->async_request(target_id,
                                           data,
                                           3s,
                                           std::move(callback));
          }
          return target->async_request(data,
                                       3s,
                                       std::move(callback));
        };

        expect(send({1,
                     2,
                     3}) == submission_result::permanent_failure); // Even an empty queue cannot accept this payload.
        invoke_on_io_context([] {});
        expect(wait_dispatcher_barrier(dispatcher));
        expect(congestion_errors.load() == 0_u);

        std::promise<void> io_blocked;
        std::promise<void> release_io;
        auto released = release_io.get_future();
        asio::post(impl::runtime_test_access::get_io_context(), [&] {
          io_blocked.set_value();
          released.wait();
        });
        io_blocked.get_future().wait();

        expect(request({1,
                        2},
                       [&](pqrs::unix_domain_stream::request_result completion_result) {
                         auto [error, ignored_data] = split_request_result(std::move(completion_result));
                         pending_result.set_value(error);
                       }) == submission_result::accepted);
        expect(request({3}, [&](pqrs::unix_domain_stream::request_result) {
                 ++rejected_completions;
               }) == submission_result::retryable);
        // An empty payload still fits the queue, but the peer is closing.
        for (int i = 0; i < 4; ++i) {
          expect(send({}) == submission_result::retryable);
        }

        release_io.set_value();
        if (expect(completion.wait_for(3s) == std::future_status::ready)) {
          expect(completion.get() == asio::error::no_buffer_space);
        }
        expect(wait_until([&] {
          return replacement_id != 0 && connections == 2;
        }));
        expect(congestion_errors.load() == 1_u);
        expect(rejected_completions.load() == 0_u);

        expect(target->async_send({42}) == submission_result::accepted);
        expect(other->async_send({43}) == submission_result::accepted);
        expect(wait_until([&] {
          return received_after_reconnect == 1 && received_from_other == 1;
        }));
        expect(other_connections.load() == 1_u);
      };
      exercise();
      dispatcher->terminate();
    }
  };

  "unix_domain_stream::peer_factory_rolls_back_handler_construction_failure"_test = [] {
    test_expectations expect;
    using namespace pqrs::unix_domain_stream;
    static_assert(!has_public_start<impl::peer>);
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(
        std::make_shared<pqrs::dispatcher::hardware_time_source>());
    asio::io_context io_context;
    asio::local::stream_protocol::socket socket(io_context);
    asio::local::stream_protocol::socket remote(io_context);
    asio::local::connect_pair(socket,
                              remote);
    std::weak_ptr<impl::peer> weak;
    bool failed = false;
    try {
      static_cast<void>(impl::peer::make({
          .dispatcher = dispatcher,
          .socket = std::move(socket),
          .make_handlers = [&](auto peer,
                               auto) -> impl::peer::handlers {
            weak = peer;
            throw std::runtime_error("test handler construction failure");
          },
      }));
    } catch (const std::runtime_error&) {
      failed = true;
    }
    expect(failed);
    expect(weak.expired());
    std::array<uint8_t, 1> data{};
    asio::error_code error;
    expect(remote.read_some(asio::buffer(data),
                            error) == 0_u);
    expect(error == asio::error::eof);
    expect(io_context.poll() == 0_u);
    dispatcher->terminate();
  };

  "unix_domain_stream::peer_handlers_survive_owner_destruction_during_notification"_test = [] {
    test_expectations expect;
    using namespace pqrs::unix_domain_stream;
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(
        std::make_shared<pqrs::dispatcher::hardware_time_source>());
    for (bool throws : {false,
                        true}) {
      asio::io_context io_context;
      std::shared_ptr<impl::peer> owner;
      std::weak_ptr<impl::peer> weak;
      bool called = false;
      bool handlers_released = false;
      auto marker = std::shared_ptr<void>(nullptr, [&](void*) {
        handlers_released = true;
      });
      owner = impl::peer::make({
                                   .dispatcher = dispatcher,
                                   .socket = asio::local::stream_protocol::socket(io_context),
                                   .make_handlers = [&](auto peer,
                                                        auto) {
                                     weak = peer;
                                     return impl::peer::handlers{
                                         .received = [&, marker](const auto&) {
                                           called = true;
                                           owner.reset();
                                           expect(weak.expired());
                                           expect(!handlers_released);
                                           if (throws) {
                                             throw std::runtime_error("test peer handler failure");
                                           }
                                         },
                                     };
                                   },
                               })
                  .get();
      marker.reset();
      // Drain closure and all startup/cancellation handlers first, leaving
      // owner as the peer's final strong reference.
      owner->async_close();
      io_context.run();
      bool caught = false;
      try {
        run_on_dispatcher(dispatcher, [&] {
          pqrs::not_null_shared_ptr_t<const std::vector<uint8_t>> data = std::make_shared<const std::vector<uint8_t>>();
          const impl::peer::received_payload delivery{data, {}};
          impl::peer_test_access::emit(*owner,
                                       &impl::peer::handlers::received,
                                       delivery);
        });
      } catch (const std::runtime_error& error) {
        caught = std::string_view(error.what()) == "test peer handler failure";
      }
      expect(called);
      expect(caught == throws);
      expect(!owner);
      expect(handlers_released);
    }
    dispatcher->terminate();
  };

  "unix_domain_stream::receive_delivery_reservations_span_peers_and_disconnects"_test = [] {
    test_expectations expect;
    using namespace pqrs::unix_domain_stream;
    auto source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(source);
    asio::io_context io_context;
    common_options options({.max_total_pending_receive_count = 2});
    pqrs::not_null_shared_ptr_t<std::atomic_size_t> total = std::make_shared<std::atomic_size_t>(0);

    auto make_peer = [&] {
      return impl::peer::make({
          .dispatcher = dispatcher,
          .socket = asio::local::stream_protocol::socket(io_context),
          .options = options,
          .total_pending_receive_count = total,
      });
    };

    std::shared_ptr<const void> held;
    {
      auto first = make_peer();
      held = first->reserve_receive_slot();
      expect(static_cast<bool>(held));
      first->async_close();
      io_context.run();
    }
    {
      auto second = make_peer();
      auto third = make_peer();
      auto second_delivery = second->reserve_receive_slot();
      expect(static_cast<bool>(second_delivery));
      expect(!third->reserve_receive_slot());

      held.reset();
      expect(static_cast<bool>(third->reserve_receive_slot()));

      second->async_close();
      third->async_close();
      io_context.restart();
      io_context.run();
    }
    expect(total->load() == 0_u);
    dispatcher->terminate();
  };

  "unix_domain_stream::receive_delivery_is_bounded_while_dispatcher_is_blocked"_test = [] {
    test_expectations expect;
    using namespace pqrs::unix_domain_stream;
    using namespace std::chrono_literals;

    for (bool server_receives : {false,
                                 true}) {
      auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
      auto server_dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);
      auto client_dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);
      auto receiver_dispatcher = server_receives ? server_dispatcher : client_dispatcher;
      prepare_socket_file_path(server_socket_file_path);

      // Exercise the total limit on the server and the per-peer limit on the client.
      const common_options::parameters limits = server_receives
                                                    ? common_options::parameters{.max_total_pending_receive_count = 2}
                                                    : common_options::parameters{.max_pending_receive_count = 2};
      auto options = make_options();
      auto server_parameters = server_receives ? server_options(limits) : options.server;
      auto client_parameters = server_receives ? options.client : client_options(limits);
      client_parameters.client_parameters.reconnect_interval = 10s;
      std::atomic<peer_id> connected_peer = 0;
      std::atomic_bool connected = false;
      std::atomic_size_t deliveries = 0;
      std::atomic_size_t overflow_errors = 0;
      std::atomic_bool remote_closed = false;
      std::atomic_bool receiver_closed = false;
      std::vector<std::shared_ptr<const std::vector<uint8_t>>> retained_payloads;

      auto record_delivery = [&](const auto& payload) {
        retained_payloads.push_back(payload.get());
        ++deliveries;
      };
      auto record_error = [&](const auto& error) {
        if (error == asio::error::no_buffer_space) {
          ++overflow_errors;
        }
      };
      std::unique_ptr<pqrs::unix_domain_stream::server> server;
      std::unique_ptr<pqrs::unix_domain_stream::client> client;
      run_on_dispatcher(server_dispatcher, [&] {
        server = make_transport<pqrs::unix_domain_stream::server>({
            .dispatcher = server_dispatcher,
            .socket_file_path = server_socket_file_path,
            .options = server_parameters,
            .handlers = {
                .session_started = [&](const auto& context,
                                       const auto&) {
                  auto id = context.peer.value();
                  connected_peer = id;
                },
                .session_ended = [&](const auto&,
                                     const auto&) {
                  (server_receives ? receiver_closed : remote_closed) = true;
                },
                .peer_error_occurred = [&](auto,
                                           const auto& error) {
                  if (server_receives) {
                    record_error(error);
                  }
                },
                .received = [&](auto,
                                auto payload) {
                  record_delivery(payload);
                },
                .request_received = [&](auto,
                                        auto payload) {
                  record_delivery(payload);
                },
            },
        });
      });
      run_on_dispatcher(client_dispatcher, [&] {
        client = make_transport<pqrs::unix_domain_stream::client>({
            .dispatcher = client_dispatcher,
            .socket_file_path = server_socket_file_path,
            .options = client_parameters,
            .handlers = {
                .session_started = [&](const auto&,
                                       const auto&) {
                  connected = true;
                },
                .session_ended = [&](const auto&,
                                     const auto&) {
                  (server_receives ? remote_closed : receiver_closed) = true;
                },
                .error_occurred = [&](const auto& error) {
                  if (!server_receives) {
                    record_error(error);
                  }
                },
                .received = record_delivery,
                .request_received = [&](auto,
                                        auto payload) {
                  record_delivery(payload);
                },
            },
        });
      });

      expect(wait_until([&] {
        return std::filesystem::exists(server_socket_file_path);
      }));

      if (expect(wait_until([&] {
            return connected && connected_peer != 0;
          }))) {
        auto send = [&](const auto& payload) {
          return server_receives ? client->async_send(payload) : server->async_send(connected_peer,
                                                                                    payload);
        };
        for (size_t i = 1; i <= 3; ++i) {
          expect(send(std::vector<uint8_t>{1}) == submission_result::accepted);
          expect(wait_until([&] {
            return deliveries == i;
          }));
          expect(wait_dispatcher_barrier(receiver_dispatcher));
        }

        std::promise<void> blocked;
        std::promise<void> release;
        auto released = release.get_future();
        {
          test_dispatcher_client blocker(receiver_dispatcher);
          blocker.enqueue_to_dispatcher([&] {
            blocked.set_value();
            released.wait();
          });
          blocked.get_future().wait();

          expect(send(std::vector<uint8_t>{}) == submission_result::accepted);
          const auto completion = [](pqrs::unix_domain_stream::request_result) {};
          if (server_receives) {
            expect(client->async_request({},
                                         10s,
                                         completion) == submission_result::accepted);
          } else {
            expect(server->async_request(connected_peer, {},
                                         10s,
                                         completion) == submission_result::accepted);
          }
          expect(send(std::vector<uint8_t>{}) == submission_result::accepted);
          // The sending side sees the transport close before the receiver resumes dispatch.
          expect(wait_until([&] {
            return remote_closed.load();
          }));
          expect(deliveries.load() == 3_u);
          release.set_value();
        }

        expect(wait_until([&] {
          return receiver_closed.load();
        }));
        expect(overflow_errors.load() == 1_u);
        expect(deliveries.load() <= 5_u);
      }

      client.reset();
      server.reset();

      client_dispatcher->terminate();
      server_dispatcher->terminate();
    }
  };

  "unix_domain_stream::responses_share_the_receive_delivery_limit"_test = [] {
    test_expectations expect;
    using namespace pqrs::unix_domain_stream;
    using namespace std::chrono_literals;

    for (bool server_requests : {false,
                                 true}) {
      auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
      auto server_dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);
      auto client_dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);
      auto requester_dispatcher = server_requests ? server_dispatcher : client_dispatcher;
      prepare_socket_file_path(server_socket_file_path);

      const common_options::parameters limits{.max_pending_receive_count = 1};
      auto options = make_options();
      auto server_parameters = server_requests ? server_options(limits) : options.server;
      auto client_parameters = server_requests ? options.client : client_options(limits);
      client_parameters.client_parameters.reconnect_interval = 10s;
      std::atomic<peer_id> connected_peer = 0;
      std::atomic_bool connected = false;
      std::atomic_bool responder_closed = false;
      std::promise<async_request_test_result> first_result;
      std::promise<async_request_test_result> second_result;
      auto first_completion = first_result.get_future();
      auto second_completion = second_result.get_future();

      std::unique_ptr<pqrs::unix_domain_stream::server> server;
      std::unique_ptr<pqrs::unix_domain_stream::client> client;
      run_on_dispatcher(server_dispatcher, [&] {
        server = make_transport<pqrs::unix_domain_stream::server>({
            .dispatcher = server_dispatcher,
            .socket_file_path = server_socket_file_path,
            .options = server_parameters,
            .handlers = {
                .session_started = [&](const auto& context,
                                       const auto&) {
                  auto id = context.peer.value();
                  connected_peer = id;
                },
                .session_ended = [&](const auto&,
                                     const auto&) {
                  if (!server_requests) {
                    responder_closed = true;
                  }
                },
                .request_received = [&](auto request,
                                        auto data) {
                  expect(server->async_respond(request,
                                               *data) == submission_result::accepted);
                },
            },
        });
      });
      run_on_dispatcher(client_dispatcher, [&] {
        client = make_transport<pqrs::unix_domain_stream::client>({
            .dispatcher = client_dispatcher,
            .socket_file_path = server_socket_file_path,
            .options = client_parameters,
            .handlers = {
                .session_started = [&](const auto&,
                                       const auto&) {
                  connected = true;
                },
                .session_ended = [&](const auto&,
                                     const auto&) {
                  if (server_requests) {
                    responder_closed = true;
                  }
                },
                .request_received = [&](auto request,
                                        auto data) {
                  expect(client->async_respond(request,
                                               *data) == submission_result::accepted);
                },
            },
        });
      });

      expect(wait_until([&] {
        return std::filesystem::exists(server_socket_file_path);
      }));

      if (expect(wait_until([&] {
            return connected && connected_peer != 0;
          }))) {
        std::promise<void> blocked;
        std::promise<void> release;
        auto released = release.get_future();
        {
          test_dispatcher_client blocker(requester_dispatcher);
          blocker.enqueue_to_dispatcher([&] {
            blocked.set_value();
            released.wait();
          });
          blocked.get_future().wait();

          auto submit = [&](uint8_t payload,
                            auto& result) {
            auto completion = [&result](pqrs::unix_domain_stream::request_result completion_result) {
              auto [error, data] = split_request_result(std::move(completion_result));
              result.set_value({error,
                                data});
            };
            if (server_requests) {
              expect(server->async_request(connected_peer, {payload},
                                           10s,
                                           std::move(completion)) == submission_result::accepted);
            } else {
              expect(client->async_request({payload},
                                           10s,
                                           std::move(completion)) == submission_result::accepted);
            }
          };
          submit(1,
                 first_result);
          submit(2,
                 second_result);
          expect(wait_until([&] {
            return responder_closed.load();
          }));
          release.set_value();
        }

        if (expect(first_completion.wait_for(3s) == std::future_status::ready)) {
          auto [error, data] = first_completion.get();
          expect(!error);
          expect(data && *data == std::vector<uint8_t>{1});
        }
        if (expect(second_completion.wait_for(3s) == std::future_status::ready)) {
          auto [error, data] = second_completion.get();
          expect(error == asio::error::no_buffer_space);
          expect(data == nullptr);
        }
      }

      client.reset();
      server.reset();

      client_dispatcher->terminate();
      server_dispatcher->terminate();
    }
  };

  "unix_domain_stream::pending_request_limit_reconnects_only_the_affected_peer"_test = [] {
    test_expectations expect;
    using namespace pqrs::unix_domain_stream;
    using namespace std::chrono_literals;

    for (bool server_requests : {false,
                                 true}) {
      auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
      auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);
      prepare_socket_file_path(server_socket_file_path);

      const common_options::parameters limits{.max_pending_request_count = 1};
      const std::vector<uint8_t> hold{1};
      const std::vector<uint8_t> echo{42};
      std::atomic<peer_id> target_id = 0;
      std::atomic<peer_id> other_id = 0;
      std::atomic_size_t target_connections = 0;
      std::promise<void> received;
      auto held_request = received.get_future();

      std::unique_ptr<pqrs::unix_domain_stream::server> server;
      std::unique_ptr<pqrs::unix_domain_stream::client> target;
      std::unique_ptr<pqrs::unix_domain_stream::client> other;
      run_on_dispatcher(dispatcher, [&] {
        server = make_transport<pqrs::unix_domain_stream::server>({
            .dispatcher = dispatcher,
            .socket_file_path = server_socket_file_path,
            .options = server_options(limits),
            .handlers = {
                .session_started = [&](const auto& context,
                                       const auto&) {
                  auto id = context.peer.value();
                  if (target_id == 0 || other_id != 0) {
                    target_id = id;
                  } else {
                    other_id = id;
                  }
                },
                .request_received = [&](auto request,
                                        auto data) {
                  if (*data == hold) {
                    received.set_value();
                  } else {
                    expect(server->async_respond(request,
                                                 *data) == submission_result::accepted);
                  }
                },
            },
        });
      });
      run_on_dispatcher(dispatcher, [&] {
        target = make_transport<pqrs::unix_domain_stream::client>({
            .dispatcher = dispatcher,
            .socket_file_path = server_socket_file_path,
            .options = client_options(limits),
            .handlers = {
                .session_started = [&](const auto&,
                                       const auto&) {
                  ++target_connections;
                },
                .request_received = [&](auto request,
                                        auto data) {
                  if (*data == hold) {
                    received.set_value();
                  } else {
                    expect(target->async_respond(request,
                                                 *data) == submission_result::accepted);
                  }
                },
            },
        });
      });
      const auto target_ready = wait_until([&] {
        return target_id != 0 && target_connections == 1;
      });
      expect(target_ready);
      if (target_ready) {
        run_on_dispatcher(dispatcher, [&] {
          other = make_transport<pqrs::unix_domain_stream::client>({
              .dispatcher = dispatcher,
              .socket_file_path = server_socket_file_path,
              .options = make_options(),
              .handlers = {
                  .request_received = [&](auto request,
                                          auto data) {
                    expect(other->async_respond(request,
                                                *data) == submission_result::accepted);
                  },
              },
          });
        });

        if (expect(wait_until([&] {
              return other_id != 0;
            }))) {
          const auto original_target_id = target_id.load();
          auto submit = [&](std::optional<peer_id> id,
                            const std::vector<uint8_t>& data) {
            auto promise = std::make_shared<std::promise<async_request_test_result>>();
            auto result = promise->get_future();
            auto completion = [promise](pqrs::unix_domain_stream::request_result completion_result) {
              auto [error, data] = split_request_result(std::move(completion_result));
              promise->set_value({error,
                                  data});
            };
            if (id) {
              expect(server->async_request(*id,
                                           data,
                                           10s,
                                           std::move(completion)) == submission_result::accepted);
            } else {
              expect(target->async_request(data,
                                           10s,
                                           std::move(completion)) == submission_result::accepted);
            }
            return result;
          };
          auto check = [&expect](auto result,
                                 const asio::error_code& expected_error,
                                 const auto& payload) {
            if (expect(result.wait_for(3s) == std::future_status::ready)) {
              auto [error, data] = result.get();
              expect(error == expected_error);
              if (expected_error) {
                expect(data == nullptr);
              } else {
                expect(data && *data == payload);
              }
            }
          };

          const auto sender = server_requests ? std::optional(original_target_id) : std::nullopt;
          auto held = submit(sender,
                             hold);
          if (expect(held_request.wait_for(3s) == std::future_status::ready)) {
            check(submit(sender,
                         echo),
                  asio::error::no_buffer_space,
                  echo);
            check(std::move(held),
                  asio::error::no_buffer_space,
                  hold);
            check(submit(other_id.load(),
                         echo),
                  {},
                  echo);
            if (expect(wait_until([&] {
                  return target_connections == 2 && target_id != original_target_id;
                }))) {
              check(submit(std::nullopt,
                           echo),
                    {},
                    echo);
              check(submit(target_id.load(),
                           echo),
                    {},
                    echo);
            }
          }
        }
      }
      other.reset();
      target.reset();
      server.reset();
      dispatcher->terminate();
    }
  };

  "unix_domain_stream::destruction_waits_for_io_and_allows_dispatcher_termination"_test = [] {
    test_expectations expect;
    using namespace pqrs::unix_domain_stream;
    using namespace std::chrono_literals;
    for (bool destroy_on_dispatcher : {false,
                                       true}) {
      auto clock = std::make_shared<pqrs::dispatcher::hardware_time_source>();
      auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(clock);
      prepare_socket_file_path(server_socket_file_path);
      std::atomic_bool ready{false};
      auto listener = make_transport<server>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
      });
      auto connection = make_transport<client>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .handlers = {
              .session_started = [&](const auto&,
                                     const auto&) {
                ready = true;
              },
          },
      });
      expect(wait_until([&] {
        return ready.load();
      })) << fatal;
      std::promise<void> paused, release, destroying;
      auto released = release.get_future().share();
      asio::post(impl::runtime_test_access::get_io_context(), [&] {
        paused.set_value();
        released.wait();
      });
      paused.get_future().wait();
      auto destruction = std::async(std::launch::async, [&] {
        auto destroy = [&] {
          destroying.set_value();
          connection.reset();
          listener.reset();
        };
        if (destroy_on_dispatcher) {
          run_on_dispatcher(dispatcher,
                            destroy);
        } else {
          destroy();
        }
      });
      destroying.get_future().wait();
      const auto before_release = destruction.wait_for(100ms);
      release.set_value();
      expect(before_release == std::future_status::timeout);
      expect(destruction.wait_for(3s) == std::future_status::ready) << fatal;
      destruction.get();
      expect(!std::filesystem::exists(server_socket_file_path));
      // No test-only I/O barriers are needed after public destruction.
      dispatcher->terminate();
    }
  };

  "unix_domain_stream::destroying_one_transport_leaves_other_connections_running"_test = [] {
    test_expectations expect;
    using namespace pqrs::unix_domain_stream;
    auto clock = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(clock);
    prepare_socket_file_path(server_socket_file_path);
    std::atomic_size_t ready{0}, received{0};
    auto listener = make_transport<server>({
        .dispatcher = dispatcher,
        .socket_file_path = server_socket_file_path,
        .handlers = {
            .received = [&](auto,
                            const auto&) {
              ++received;
            },
        },
    });
    const client::handlers callbacks{.session_started = [&](const auto&,
                                                            const auto&) {
      ++ready;
    }};
    auto first = make_transport<client>({
        .dispatcher = dispatcher,
        .socket_file_path = server_socket_file_path,
        .handlers = callbacks,
    });
    auto second = make_transport<client>({
        .dispatcher = dispatcher,
        .socket_file_path = server_socket_file_path,
        .handlers = callbacks,
    });
    expect(wait_until([&] {
      return ready == 2;
    })) << fatal;
    first.reset();
    expect(second->async_send({42}) == submission_result::accepted);
    expect(wait_until([&] {
      return received == 1;
    })) << fatal;
    second.reset();
    listener.reset();
    dispatcher->terminate();
  };

  "unix_domain_stream::server_cleanup_uses_bound_socket_path"_test = [] {
    test_expectations expect;
    std::cout << "TEST_CASE(unix_domain_stream::server_cleanup_uses_bound_socket_path)" << std::endl;

    // Removing or retargeting the parent symlink must not orphan the old socket.
    for (bool retarget : {false,
                          true}) {
      auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
      auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);
      auto root = server_socket_file_path.parent_path() / ("path-owner-" + std::to_string(::getpid()));
      auto old_path = root / "old" / "server.sock";
      auto new_path = root / "new" / "server.sock";
      auto link = root / "link";
      std::filesystem::create_directories(old_path.parent_path());
      std::filesystem::create_directories(new_path.parent_path());
      std::filesystem::create_directory_symlink(std::filesystem::absolute(old_path.parent_path()),
                                                link);

      // Read the socket-path registry on its owning I/O thread.
      auto owner_count = [] {
        std::promise<size_t> result;
        asio::post(pqrs::unix_domain_stream::impl::runtime_test_access::get_io_context(), [&] {
          result.set_value(pqrs::unix_domain_stream::impl::runtime_test_access::socket_file_path_owner_count());
        });
        return result.get_future().get();
      };
      auto baseline = owner_count();
      auto options = pqrs::unix_domain_stream::server_options(
          {}, {.socket_path_health_check_interval = std::chrono::hours(1)});
      std::unique_ptr<pqrs::unix_domain_stream::server> old_server;
      std::promise<void> old_bound;
      run_on_dispatcher(dispatcher, [&] {
        old_server = make_transport<pqrs::unix_domain_stream::server>({
            .dispatcher = dispatcher,
            .socket_file_path = link / "server.sock",
            .options = options,
            .handlers = {
                .bound = [&] {
                  old_bound.set_value();
                },
            },
        });
      });

      expect(old_bound.get_future().wait_for(std::chrono::seconds(3)) == std::future_status::ready);
      expect(std::filesystem::exists(old_path));
      expect(owner_count() == baseline + 1);

      // A new server at the retargeted path must survive the old server's cleanup.
      std::filesystem::remove(link);
      std::unique_ptr<pqrs::unix_domain_stream::server> new_server;
      std::promise<void> new_bound;
      if (retarget) {
        std::filesystem::create_directory_symlink(std::filesystem::absolute(new_path.parent_path()),
                                                  link);

        run_on_dispatcher(dispatcher, [&] {
          new_server = make_transport<pqrs::unix_domain_stream::server>({
              .dispatcher = dispatcher,
              .socket_file_path = link / "server.sock",
              .options = options,
              .handlers = {
                  .bound = [&] {
                    new_bound.set_value();
                  },
              },
          });
        });

        expect(new_bound.get_future().wait_for(std::chrono::seconds(3)) == std::future_status::ready);
      }
      old_server.reset();
      expect(owner_count() == baseline + (retarget ? 1 : 0));
      expect(!std::filesystem::exists(old_path));
      if (retarget) {
        expect(std::filesystem::exists(new_path));
        asio::io_context io_ctx;
        asio::local::stream_protocol::socket socket(io_ctx);
        asio::error_code error_code;
        socket.connect(asio::local::stream_protocol::endpoint(link / "server.sock"),
                       error_code);
        expect(!error_code);
        socket.close();
      }

      // Destruction must release both the file and the runtime ownership entry.
      new_server.reset();
      expect(owner_count() == baseline);
      expect(!std::filesystem::exists(new_path));
      invoke_on_io_context([] {});
      invoke_on_io_context([] {});
      dispatcher->terminate();
      std::filesystem::remove_all(root);
    }
  };

  "unix_domain_stream::old_server_shutdown_does_not_remove_new_server_socket_path"_test = [] {
    test_expectations expect;
    std::cout << "TEST_CASE(unix_domain_stream::old_server_shutdown_does_not_remove_new_server_socket_path)" << std::endl;

    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);

    prepare_socket_file_path(server_socket_file_path);

    std::atomic_bool old_server_bound = false;
    std::unique_ptr<pqrs::unix_domain_stream::server> old_server;
    run_on_dispatcher(dispatcher, [&] {
      old_server = make_transport<pqrs::unix_domain_stream::server>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = make_options(),
          .handlers = {
              .bound = [&old_server_bound] {
                old_server_bound = true;
              },
          },
      });
    });

    expect(wait_until([&old_server_bound] {
      return old_server_bound.load();
    }));

    auto io_context_is_blocked_promise = std::make_shared<std::promise<void>>();
    auto io_context_is_blocked_future = io_context_is_blocked_promise->get_future();
    auto release_io_context_promise = std::make_shared<std::promise<void>>();
    auto release_io_context_future = release_io_context_promise->get_future().share();

    asio::post(
        pqrs::unix_domain_stream::impl::runtime_test_access::get_io_context(),
        [io_context_is_blocked_promise, release_io_context_future] {
          io_context_is_blocked_promise->set_value();
          release_io_context_future.wait();
        });
    expect(io_context_is_blocked_future.wait_for(std::chrono::seconds(3)) == std::future_status::ready);

    std::atomic_bool new_server_bound = false;
    auto equivalent_server_socket_file_path = server_socket_file_path.parent_path() /
                                              "." /
                                              server_socket_file_path.filename();
    expect(equivalent_server_socket_file_path != server_socket_file_path);
    expect(equivalent_server_socket_file_path.lexically_normal() == server_socket_file_path);

    std::unique_ptr<pqrs::unix_domain_stream::server> new_server;
    run_on_dispatcher(dispatcher, [&] {
      new_server = make_transport<pqrs::unix_domain_stream::server>({
          .dispatcher = dispatcher,
          .socket_file_path = equivalent_server_socket_file_path,
          .options = make_options(),
          .handlers = {
              .bound = [&new_server_bound] {
                new_server_bound = true;
              },
          },
      });
    });

    // Ensure the new bind is queued before the old server queues its delayed
    // shutdown on the blocked I/O runtime.
    expect(wait_dispatcher_barrier(dispatcher));
    auto old_destruction = std::async(std::launch::async, [&] {
      old_server.reset();
    });
    expect(old_destruction.wait_for(std::chrono::milliseconds(100)) == std::future_status::timeout);
    release_io_context_promise->set_value();
    expect(old_destruction.wait_for(std::chrono::seconds(3)) == std::future_status::ready) << fatal;
    old_destruction.get();

    expect(wait_until([&new_server_bound] {
      return new_server_bound.load();
    }));

    auto io_context_barrier_promise = std::make_shared<std::promise<void>>();
    auto io_context_barrier_future = io_context_barrier_promise->get_future();
    asio::post(
        pqrs::unix_domain_stream::impl::runtime_test_access::get_io_context(),
        [io_context_barrier_promise] {
          io_context_barrier_promise->set_value();
        });
    expect(io_context_barrier_future.wait_for(std::chrono::seconds(3)) == std::future_status::ready);
    expect(std::filesystem::exists(server_socket_file_path));

    std::atomic_bool client_connected = false;
    std::unique_ptr<pqrs::unix_domain_stream::client> client;
    run_on_dispatcher(dispatcher, [&] {
      client = make_transport<pqrs::unix_domain_stream::client>({
          .dispatcher = dispatcher,
          .socket_file_path = equivalent_server_socket_file_path,
          .options = make_options(),
          .handlers = {
              .session_started = [&client_connected](const auto&,
                                                     auto&&) {
                client_connected = true;
              },
          },
      });
    });

    expect(wait_until([&client_connected] {
      return client_connected.load();
    }));

    client.reset();
    new_server.reset();
    dispatcher->terminate();
  };

  "unix_domain_stream::notification_scope_cancels_sessions_not_results"_test = [] {
    test_expectations expect;
    std::cout << "TEST_CASE(unix_domain_stream::notification_scope_cancels_sessions_not_results)" << std::endl;

    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);
    std::atomic_size_t stale = 0;
    std::atomic_size_t current = 0;
    std::atomic_size_t completed = 0;
    std::promise<void> queued;
    struct notification_owner final : pqrs::dispatcher::dispatcher_client {
      explicit notification_owner(std::weak_ptr<pqrs::dispatcher::dispatcher> dispatcher)
          : dispatcher_client(std::move(dispatcher)) {}
      ~notification_owner() override { detach_from_dispatcher(); }
      pqrs::unix_domain_stream::impl::notification_scope notifications{*this};
    };
    {
      notification_owner owner(dispatcher);
      auto& notifications = owner.notifications;
      owner.enqueue_to_dispatcher([&] {
        notifications.start();
        auto old = notifications.capture();
        notifications.enqueue(old, [&] {
          ++stale;
        });
        // Request results bypass the session scope and must not be cancelled.
        owner.enqueue_to_dispatcher([&] {
          ++completed;
        });
        notifications.stop();
        notifications.start();
        notifications.enqueue(old, [&] {
          ++stale;
        });
        auto invalidated = notifications.capture();
        notifications.enqueue(invalidated, [&] {
          ++stale;
        });
        notifications.invalidate();
        notifications.enqueue(invalidated, [&] {
          ++stale;
        });
        auto active = notifications.capture();
        notifications.enqueue(active, [&] {
          ++current;
        });
        notifications.enqueue(active, [&] {
          ++current;
        });
        queued.set_value();
      });
      queued.get_future().wait();
      expect(wait_dispatcher_barrier(dispatcher));
      expect(stale.load() == 0);
      expect(current.load() == 2);
      expect(completed.load() == 1);
    }
    dispatcher->terminate();
  };

  "unix_domain_stream::client_discards_stale_data_but_completes_requests"_test = [] {
    test_expectations expect;
    std::cout << "TEST_CASE(unix_domain_stream::client_discards_stale_data_but_completes_requests)" << std::endl;

    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);
    prepare_socket_file_path(server_socket_file_path);
    std::unique_ptr<pqrs::unix_domain_stream::server> server;
    std::atomic_bool bound = false;
    run_on_dispatcher(dispatcher, [&] {
      server = make_transport<pqrs::unix_domain_stream::server>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = make_options(),
          .handlers = {
              .bound = [&] {
                bound = true;
              },
          },
      });
    });

    expect(wait_until([&] {
      return bound.load();
    }));
    std::atomic_size_t connected = 0;
    std::atomic<pqrs::unix_domain_stream::session_id> started_session{0};
    std::atomic_size_t ended = 0;
    std::atomic_size_t stale = 0;
    pqrs::unix_domain_stream::session_id original_session{0};
    auto client = pqrs::unix_domain_stream::impl::state_test_access::make<pqrs::unix_domain_stream::impl::client_state>(
        dispatcher,
        server_socket_file_path,
        make_options().client,
        pqrs::unix_domain_stream::default_client_verify_peer,
        {
            .session_started = [&](const auto& context,
                                   const auto&) {
              started_session = context.session;
              ++connected;
            },
            .session_ended = [&](const auto& context,
                                 const auto& error) {
              expect(context.session == original_session);
              expect(error == asio::error::operation_aborted);
              ++ended;
            },
            .error_occurred = [&](const auto&) {
              ++stale;
            },
            .received = [&](auto) {
              ++stale;
            },
            .request_received = [&](auto,
                                    auto) {
              ++stale;
            },
        });

    client->start();
    expect(wait_until([&] {
      return connected.load() == 1;
    }));
    original_session = started_session.load();

    std::promise<asio::error_code> completed;
    expect(client->async_request({1},
                                 std::chrono::hours(1), [&](pqrs::unix_domain_stream::request_result completion_result) {
                                   auto [error_code, ignored_data] = split_request_result(std::move(completion_result));
                                   completed.set_value(error_code);
                                 }) == submission_result::accepted);

    // Hold I/O while peer signals queue their forwarding work. These are
    // real peer slots, invoked directly to control the cross-thread order.
    std::promise<void> io_blocked, release_io;
    auto io_release = release_io.get_future().share();
    std::shared_ptr<pqrs::unix_domain_stream::impl::peer> peer;
    asio::post(pqrs::unix_domain_stream::impl::runtime_test_access::get_io_context(), [&] {
      peer = pqrs::unix_domain_stream::impl::client_test_access::get_peer(*client);
      io_blocked.set_value();
      io_release.wait();
    });
    io_blocked.get_future().wait();
    std::promise<void> dispatcher_blocked, release_dispatcher;
    auto dispatcher_release = release_dispatcher.get_future().share();
    std::promise<void> forwarded;
    {
      test_dispatcher_client blocker(dispatcher);
      blocker.enqueue_to_dispatcher([&] {
        using pqrs::unix_domain_stream::impl::peer_test_access;
        using peer_handlers = pqrs::unix_domain_stream::impl::peer::handlers;
        pqrs::not_null_shared_ptr_t<const std::vector<uint8_t>> buffer(std::make_shared<const std::vector<uint8_t>>());
        const pqrs::unix_domain_stream::impl::peer::received_payload delivery{buffer, {}};
        peer_test_access::emit(*peer,
                               &peer_handlers::received,
                               delivery);
        peer_test_access::emit(*peer,
                               &peer_handlers::request_received,
                               1,
                               delivery);
        peer_test_access::emit(*peer,
                               &peer_handlers::error_occurred,
                               asio::error::connection_reset);
        asio::post(pqrs::unix_domain_stream::impl::runtime_test_access::get_io_context(), [peer] {
          peer_test_access::emit(*peer,
                                 &peer_handlers::transport_closed,
                                 asio::error::connection_reset);
        });

        client->async_invalidate_connection();

        blocker.enqueue_to_dispatcher([&] {
          dispatcher_blocked.set_value();
          dispatcher_release.wait();
        });
      });
      dispatcher_blocked.get_future().wait();
      release_io.set_value();
      asio::post(pqrs::unix_domain_stream::impl::runtime_test_access::get_io_context(), [&] {
        forwarded.set_value();
      });
      forwarded.get_future().wait();
      release_dispatcher.set_value();
      auto result = completed.get_future();
      expect(result.wait_for(std::chrono::seconds(3)) == std::future_status::ready);
      expect(result.get() == asio::error::connection_reset);
      expect(wait_dispatcher_barrier(dispatcher));
      expect(stale.load() == 0);
      expect(wait_until([&] {
        return ended.load() == 1;
      }));

      expect(wait_until([&] {
        return connected.load() == 2;
      }));
    }
    peer.reset();
    client.reset();
    server.reset();
    dispatcher->terminate();
  };

  "unix_domain_stream::invalid_socket_path_reports_error"_test = [] {
    test_expectations expect;
    auto embedded_nul = server_socket_file_path.native();
    embedded_nul.push_back(std::filesystem::path::value_type{});
    embedded_nul += ".suffix";

    using test_case = std::pair<std::filesystem::path, asio::error_code>;
    for (const auto& [path, expected_error] : {
             test_case{server_socket_file_path.parent_path() / std::string(256,
                                                                           'x'),
                       asio::error::name_too_long},
             test_case{{},
                       asio::error::invalid_argument},
             test_case{embedded_nul,
                       asio::error::invalid_argument},
         }) {
      // Endpoint construction must report an error rather than terminate the I/O thread.
      auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
      auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);
      std::atomic_size_t bind_failures = 0;
      std::atomic_size_t connect_failures = 0;
      std::atomic_size_t successes = 0;
      std::unique_ptr<pqrs::unix_domain_stream::server> server;
      std::unique_ptr<pqrs::unix_domain_stream::client> client;
      run_on_dispatcher(dispatcher, [&] {
        server = make_transport<pqrs::unix_domain_stream::server>({
            .dispatcher = dispatcher,
            .socket_file_path = path,
            .options = make_options(),
            .handlers = {
                .bound = [&] {
                  ++successes;
                },
                .bind_failed = [&](const auto& error_code) {
                  expect(dispatcher->dispatcher_thread());
                  expect(error_code == expected_error);
                  ++bind_failures;
                },
            },
        });
      });
      run_on_dispatcher(dispatcher, [&] {
        client = make_transport<pqrs::unix_domain_stream::client>({
            .dispatcher = dispatcher,
            .socket_file_path = path,
            .options = make_options(),
            .handlers = {
                .session_started = [&](const auto&,
                                       const auto&) {
                  ++successes;
                },
                .connect_failed = [&](const auto& error_code) {
                  expect(dispatcher->dispatcher_thread());
                  expect(error_code == expected_error);
                  ++connect_failures;
                },
            },
        });
      });

      // Retry must remain functional after an invalid endpoint is rejected.
      expect(wait_until([&] {
        return bind_failures.load() >= 2 && connect_failures.load() >= 2;
      }));
      expect(successes.load() == 0);
      client.reset();
      server.reset();

      dispatcher->terminate();
    }
  };

  "unix_domain_stream::client_discards_connected_after_invalidate"_test = [] {
    test_expectations expect;
    std::cout << "TEST_CASE(unix_domain_stream::client_discards_connected_after_invalidate)" << std::endl;

    // Invalidation discards stale connected notifications before reconnecting.

    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);
    prepare_socket_file_path(server_socket_file_path);
    std::unique_ptr<pqrs::unix_domain_stream::server> server;
    std::atomic_bool bound = false;
    run_on_dispatcher(dispatcher, [&] {
      server = make_transport<pqrs::unix_domain_stream::server>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = make_options(),
          .handlers = {
              .bound = [&] {
                bound = true;
              },
          },
      });
    });

    expect(wait_until([&] {
      return bound.load();
    }));

    // Queue invalidation ahead of connected, while allowing the
    // I/O thread to finish the initial connection behind a dispatcher blocker.
    std::promise<void> dispatcher_blocked;
    std::promise<void> release_dispatcher;
    auto release_dispatcher_future = release_dispatcher.get_future().share();
    bool first_verification = true;
    std::unique_ptr<pqrs::unix_domain_stream::client> client;

    std::atomic_size_t connected_count = 0;
    std::promise<void> io_blocked;
    std::promise<void> release_io;
    auto release_io_future = release_io.get_future().share();
    {
      test_dispatcher_client blocker(dispatcher);
      run_on_dispatcher(dispatcher, [&] {
        client = make_transport<pqrs::unix_domain_stream::client>({
            .dispatcher = dispatcher,
            .socket_file_path = server_socket_file_path,
            .options = make_options(),
            .handlers = {
                .session_started = [&](const auto&,
                                       const auto&) {
                  expect(dispatcher->dispatcher_thread());
                  ++connected_count;
                },
            },
            .verify_peer = [&](const auto&) {
              if (std::exchange(first_verification,
                                false)) {
                blocker.enqueue_to_dispatcher([&] {
                  dispatcher_blocked.set_value();
                  release_dispatcher_future.wait();
                });
                client->async_invalidate_connection();
              }
              return true;
            },
        });
      });

      dispatcher_blocked.get_future().wait();
      // Drain the finite chain of posts that starts the peer and queues connected.
      for (int i = 0; i < 4; ++i) {
        std::promise<void> barrier;
        asio::post(pqrs::unix_domain_stream::impl::runtime_test_access::get_io_context(), [&] {
          barrier.set_value();
        });
        barrier.get_future().wait();
      }

      // Prevent a new connection from starting while the dispatcher processes
      // the stale notification, so it cannot be confused with a valid reconnect.
      asio::post(pqrs::unix_domain_stream::impl::runtime_test_access::get_io_context(), [&] {
        io_blocked.set_value();
        release_io_future.wait();
      });
      io_blocked.get_future().wait();
      release_dispatcher.set_value();
      expect(wait_dispatcher_barrier(dispatcher));
      expect(connected_count.load() == 0);
      release_io.set_value();

      // Invalidation must still produce a notification for the new connection.

      expect(wait_until([&] {
        return connected_count.load() == 1;
      }));

      client.reset();
      server.reset();
    }
    dispatcher->terminate();
  };

  "unix_domain_stream::client_server"_test = [] {
    test_expectations expect;
    std::cout << "TEST_CASE(unix_domain_stream::client_server)" << std::endl;

    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);

    prepare_socket_file_path(server_socket_file_path);

    auto options = make_options();
    std::atomic<pqrs::unix_domain_stream::peer_id> connected_peer_id = 0;
    std::atomic<size_t> server_received_count = 0;
    std::atomic<size_t> client_received_count = 0;
    std::atomic_bool server_bound = false;
    std::atomic_bool client_connected = false;

    // Echo any server-side user data back to the connected client.
    std::unique_ptr<pqrs::unix_domain_stream::server> server;
    run_on_dispatcher(dispatcher, [&] {
      server = make_transport<pqrs::unix_domain_stream::server>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = options,
          .handlers = {
              .bound = [&] {
                server_bound = true;
              },
              .bind_failed = [&](auto&& error_code) {
                std::cout << "bind_failed: " << error_code.message() << std::endl;
              },
              .session_started = [&](const auto& context,
                                     auto&&) {
                auto peer_id = context.peer.value();
                connected_peer_id = peer_id;
              },
              .received = [&](auto peer_id,
                              auto&& buffer) {
                server_received_count += buffer->size();
                expect(server->async_send(peer_id,
                                          *buffer) == submission_result::accepted);
              },
          },
      });
    });

    expect(wait_until([&] {
      return server_bound.load();
    }));

    std::unique_ptr<pqrs::unix_domain_stream::client> client;
    run_on_dispatcher(dispatcher, [&] {
      client = make_transport<pqrs::unix_domain_stream::client>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = options,
          .handlers = {
              .session_started = [&](const auto&,
                                     auto&&) {
                client_connected = true;
              },
              .received = [&](auto&& buffer) {
                client_received_count += buffer->size();
              },
          },
      });
    });

    expect(wait_until([&] {
      return client_connected.load();
    }));

    // Verify the normal client -> server -> client data path.
    std::vector<uint8_t> data(32);
    data[0] = 10;
    data[1] = 20;
    data[2] = 30;
    expect(client->async_send(data) == submission_result::accepted);

    expect(wait_until([&] {
      return client_received_count.load() == 32_i;
    }));

    expect(connected_peer_id.load() > 0_i);
    expect(server_received_count.load() == 32_i);
    expect(client_received_count.load() == 32_i);
    client.reset();
    server.reset();

    dispatcher->terminate();
  };

  "unix_domain_stream::delivers pending data before session_ended"_test = [] {
    test_expectations expect;
    using namespace std::chrono_literals;

    for (bool server_receives : {false,
                                 true}) {
      auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
      auto receiver_dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);
      auto sender_dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);
      prepare_socket_file_path(server_socket_file_path);

      {
        std::atomic_bool bound{false}, client_ready{false}, ended{false};
        std::atomic<pqrs::unix_domain_stream::peer_id> server_peer{0};
        std::atomic<pqrs::unix_domain_stream::session_id> server_session{0};
        bool data_received = false;
        bool received_before_end = false;
        auto record_end = [&] {
          received_before_end = data_received;
          ended = true;
        };

        auto server = pqrs::unix_domain_stream::impl::state_test_access::make<pqrs::unix_domain_stream::impl::server_state>(
            server_receives ? receiver_dispatcher : sender_dispatcher,
            server_socket_file_path,
            make_options().server,
            pqrs::unix_domain_stream::default_verify_peer,
            {
                .bound = [&] {
                  bound = true;
                },
                .session_started = [&](const auto& context,
                                       const auto&) {
                  auto id = context.peer.value();
                  server_session = context.session;
                  server_peer = id;
                },
                .session_ended = [&](const auto&,
                                     const auto&) {
                  if (server_receives) {
                    record_end();
                  }
                },
                .received = [&](auto,
                                const auto&) {
                  data_received = true;
                },
            });
        auto client = pqrs::unix_domain_stream::impl::state_test_access::make<pqrs::unix_domain_stream::impl::client_state>(
            server_receives ? sender_dispatcher : receiver_dispatcher,
            server_socket_file_path,
            make_options().client,
            pqrs::unix_domain_stream::default_client_verify_peer,
            {
                .session_started = [&](const auto&,
                                       const auto&) {
                  client_ready = true;
                },
                .session_ended = [&](const auto&,
                                     const auto&) {
                  if (!server_receives) {
                    record_end();
                  }
                },
                .received = [&](const auto&) {
                  data_received = true;
                },
            });
        server->start();
        expect(wait_until([&] {
          return bound.load();
        }));
        client->start();
        if (expect(wait_until([&] {
              return client_ready && server_peer != 0;
            }))) {
          auto receiving_peer = invoke_on_io_context([&] {
            return server_receives
                       ? pqrs::unix_domain_stream::impl::server_test_access::get_peer(*server,
                                                                                      server_peer)
                             .lock()
                       : pqrs::unix_domain_stream::impl::client_test_access::get_peer(*client);
          });
          std::promise<void> paused, release;
          auto released = release.get_future();
          {
            test_dispatcher_client barrier(receiver_dispatcher);
            barrier.enqueue_to_dispatcher([&] {
              paused.set_value();
              released.wait();
            });
            paused.get_future().wait();

            const auto sent = server_receives ? client->async_send({42})
                                              : server->async_send(server_peer, {42});
            const auto received_on_socket = wait_until([&] {
              return pqrs::unix_domain_stream::impl::peer_test_access::pending_receive_count(*receiving_peer) != 0;
            });
            if (server_receives) {
              client.reset();
            } else {
              server->async_close_peer(server_peer,
                                       server_session);
            }
            const auto closed_on_socket = wait_until([&] {
              return receiving_peer->closed_on_executor();
            });
            release.set_value();

            expect(sent == submission_result::accepted);
            expect(received_on_socket);
            expect(closed_on_socket);
            if (expect(wait_until([&] {
                  return ended.load();
                }))) {
              expect(received_before_end);
            }
          }
        }
        client.reset();
        server.reset();
      }

      receiver_dispatcher->terminate();
      sender_dispatcher->terminate();
    }
  };

  "unix_domain_stream::correlates failures accepted before session_started"_test = [] {
    test_expectations expect;
    using namespace pqrs::unix_domain_stream;

    for (bool invalidate_before_announcement : {false,
                                                true}) {
      auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
      auto server_dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);
      auto client_dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);
      prepare_socket_file_path(server_socket_file_path);

      {
        std::atomic_bool bound{false}, received{false};
        std::atomic<peer_id> server_peer{0};
        std::atomic<pqrs::unix_domain_stream::session_id> server_session{0};
        std::atomic<session_id> started_session{0}, ended_session{0};
        std::promise<void> paused, release;
        auto released = release.get_future();
        std::promise<request_completion_context> completed;
        auto result = completed.get_future();
        test_dispatcher_client barrier(client_dispatcher);

        std::unique_ptr<pqrs::unix_domain_stream::server> server;
        run_on_dispatcher(server_dispatcher, [&] {
          server = make_transport<pqrs::unix_domain_stream::server>({
              .dispatcher = server_dispatcher,
              .socket_file_path = server_socket_file_path,
              .options = make_options().server,
              .handlers = {
                  .bound = [&] {
                    bound = true;
                  },
                  .session_started = [&](const auto& context,
                                         const auto&) {
                    auto id = context.peer.value();
                    server_session = context.session;
                    server_peer = id;
                  },
                  .request_received = [&](auto,
                                          const auto&) {
                    server->async_close_peer(server_peer,
                                             server_session);
                    received = true;
                  },
              },
          });
        });
        client_options options({}, {.reconnect_interval = std::chrono::hours(1)});
        std::unique_ptr<client> client;

        run_on_dispatcher(client_dispatcher, [&] {
          client = make_transport<pqrs::unix_domain_stream::client>({
              .dispatcher = client_dispatcher,
              .socket_file_path = server_socket_file_path,
              .options = options,
              .handlers = {
                  .session_started = [&](const auto& context,
                                         const auto&) {
                    started_session = context.session;
                  },
                  .session_ended = [&](const auto& context,
                                       const auto&) {
                    ended_session = context.session;
                  },
              },
              .verify_peer = [&](const auto&) {
                barrier.enqueue_to_dispatcher([&] {
                  paused.set_value();
                  released.wait();
                });
                if (invalidate_before_announcement) {
                  // Invalidation suppresses the pending announcement while allowing
                  // the test to submit against the still-open connection.
                  client->async_invalidate_connection();
                }
                return true;
              },
          });
        });

        expect(wait_until([&] {
          return bound.load();
        }));

        const auto dispatcher_paused = paused.get_future().wait_for(std::chrono::seconds(5)) == std::future_status::ready;
        const auto accepted = dispatcher_paused && wait_until([&] {
                                return client->async_request_with_context({}, [&](pqrs::unix_domain_stream::request_result,
                                                                                  auto context) {
                                  completed.set_value(context);
                                }) == submission_result::accepted;
                              });
        const auto disconnected = accepted && wait_until([&] {
                                    return received && client->async_send({}) == submission_result::retryable;
                                  });
        release.set_value();

        expect(dispatcher_paused);
        expect(accepted);
        expect(disconnected);
        if (expect(result.wait_for(std::chrono::seconds(5)) == std::future_status::ready)) {
          auto context = result.get();
          if (invalidate_before_announcement) {
            expect(!context.ended_session);
            expect(started_session.load() == 0);
            expect(ended_session.load() == 0);
          } else if (expect(wait_until([&] {
                       return ended_session != 0;
                     }))) {
            expect(started_session.load() == ended_session.load());
            expect(context.ended_session.value_or(0) == ended_session.load());
          }
        }
      }

      client_dispatcher->terminate();
      server_dispatcher->terminate();
    }
  };

  "unix_domain_stream::session_ended preserves the first close reason"_test = [] {
    test_expectations expect;
    enum class close_operation {
      close_server_peer,
      stop_server,
      stop_client,
    };

    for (auto operation : {close_operation::close_server_peer,
                           close_operation::stop_server,
                           close_operation::stop_client}) {
      const auto close_server = operation != close_operation::stop_client;
      auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
      auto receiver_dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);
      auto sender_dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);
      prepare_socket_file_path(server_socket_file_path);

      {
        using namespace pqrs::unix_domain_stream;
        std::atomic_bool bound{false}, client_ready{false};
        std::atomic<peer_id> server_peer{0};
        std::promise<std::error_code> ended;
        std::function<void(const session_context&,
                           const std::error_code&)>
            record_end = [&](const auto&,
                             const auto& error) {
              ended.set_value(error);
            };

        auto server = impl::state_test_access::make<impl::server_state>(
            close_server ? receiver_dispatcher : sender_dispatcher,
            server_socket_file_path,
            make_options().server,
            default_verify_peer,
            {
                .bound = [&] {
                  bound = true;
                },
                .session_started = [&](const auto& context,
                                       const auto&) {
                  auto id = context.peer.value();
                  server_peer = id;
                },
                .session_ended = close_server ? record_end : nullptr,
            });
        auto client = impl::state_test_access::make<impl::client_state>(
            close_server ? sender_dispatcher : receiver_dispatcher,
            server_socket_file_path,
            make_options().client,
            default_client_verify_peer,
            {
                .session_started = [&](const auto&,
                                       const auto&) {
                  client_ready = true;
                },
                .session_ended = close_server ? nullptr : record_end,
            });
        server->start();
        expect(wait_until([&] {
          return bound.load();
        }));
        client->start();
        if (expect(wait_until([&] {
              return client_ready && server_peer != 0;
            }))) {
          std::promise<void> paused, release;
          auto released = release.get_future();
          {
            test_dispatcher_client barrier(receiver_dispatcher);
            barrier.enqueue_to_dispatcher([&] {
              paused.set_value();
              released.wait();
            });
            paused.get_future().wait();

            invoke_on_io_context([&] {
              auto peer = close_server
                              ? impl::server_test_access::get_peer(*server,
                                                                   server_peer)
                                    .lock()
                              : impl::client_test_access::get_peer(*client);
              peer->handle_error(asio::error::timed_out);

              switch (operation) {
                case close_operation::close_server_peer:
                  impl::server_test_access::close_peer(*server,
                                                       server_peer);
                  break;
                case close_operation::stop_server:
                  impl::server_test_access::close_all_peers(*server);
                  break;
                case close_operation::stop_client:
                  impl::client_test_access::close_peer(*client);
                  break;
              }
            });

            // Let the async_close continuation run before the dispatcher
            // delivers the original close.
            invoke_on_io_context([] {});
            release.set_value();

            auto result = ended.get_future();
            if (expect(result.wait_for(std::chrono::seconds(5)) == std::future_status::ready)) {
              expect(result.get() == asio::error::timed_out);
            }
          }
        }

        client.reset();
        server.reset();
      }

      receiver_dispatcher->terminate();
      sender_dispatcher->terminate();
    }
  };

  "unix_domain_stream::client_close_is_not_peer_error"_test = [] {
    test_expectations expect;
    std::cout << "TEST_CASE(unix_domain_stream::client_close_is_not_peer_error)" << std::endl;

    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);

    prepare_socket_file_path(server_socket_file_path);

    auto options = make_options();
    std::atomic_bool server_bound = false;
    std::atomic_bool peer_connected = false;
    std::atomic_bool client_connected = false;
    std::atomic_bool peer_closed = false;
    std::atomic_bool peer_error_occurred = false;

    std::unique_ptr<pqrs::unix_domain_stream::server> server;
    run_on_dispatcher(dispatcher, [&] {
      server = make_transport<pqrs::unix_domain_stream::server>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = options,
          .handlers = {
              .bound = [&] {
                server_bound = true;
              },
              .session_started = [&](const auto&,
                                     auto&&) {
                peer_connected = true;
              },
              .session_ended = [&](const auto&,
                                   const auto&) {
                peer_closed = true;
              },
              .peer_error_occurred = [&](auto,
                                         auto&&) {
                peer_error_occurred = true;
              },
          },
      });
    });

    expect(wait_until([&] {
      return server_bound.load();
    }));

    std::unique_ptr<pqrs::unix_domain_stream::client> client;
    run_on_dispatcher(dispatcher, [&] {
      client = make_transport<pqrs::unix_domain_stream::client>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = options,
          .handlers = {
              .session_started = [&](const auto&,
                                     auto&&) {
                client_connected = true;
              },
          },
      });
    });

    expect(wait_until([&] {
      return client_connected.load();
    }));
    expect(wait_until([&] {
      return peer_connected.load();
    }));

    client.reset();

    expect(wait_until([&] {
      return peer_closed.load();
    }));
    expect(wait_dispatcher_barrier(dispatcher));
    expect(!peer_error_occurred.load());

    server.reset();

    dispatcher->terminate();
  };

  "unix_domain_stream::server_destroyed_while_write_queue_is_active"_test = [] {
    test_expectations expect;
    std::cout << "TEST_CASE(unix_domain_stream::server_destroyed_while_write_queue_is_active)" << std::endl;

    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);

    prepare_socket_file_path(server_socket_file_path);

    // Read server responses with small client-side buffers while the server
    // queues many writes, then destroy the server before the response path
    // drains. This increases the chance that write completions and peer close
    // overlap under ASan.
    constexpr size_t socket_count = 64;
    constexpr size_t send_count_per_peer = 256;
    constexpr size_t payload_size = 16384;
    auto options = test_options(test_options::make_parameters(
        {
            .max_message_size = payload_size,
            .read_timeout = std::chrono::milliseconds(3000),
            .write_timeout = std::chrono::milliseconds(3000),
            .max_send_queue_size = send_count_per_peer + 1,
        },
        {
            .reconnect_interval = std::chrono::milliseconds(100),
        },
        {
            .bind_retry_interval = std::chrono::milliseconds(100),
            .socket_path_health_check_interval = std::chrono::milliseconds(60000),
        }));

    std::atomic_bool server_bound = false;
    std::atomic_size_t peer_connected_count = 0;
    std::atomic_size_t server_received_count = 0;
    std::atomic_size_t client_received_count = 0;
    auto outbound_payload = std::make_shared<std::vector<uint8_t>>(payload_size,
                                                                   42);

    struct active_write_server final {
      active_write_server(pqrs::not_null_shared_ptr_t<pqrs::dispatcher::dispatcher> dispatcher,
                          const test_options& options,
                          std::atomic_bool& server_bound,
                          std::atomic_size_t& peer_connected_count,
                          std::atomic_size_t& server_received_count,
                          size_t send_count_per_peer,
                          pqrs::not_null_shared_ptr_t<std::vector<uint8_t>> outbound_payload)
          : server_bound_(server_bound),
            peer_connected_count_(peer_connected_count),
            server_received_count_(server_received_count),
            send_count_per_peer_(send_count_per_peer),
            outbound_payload_(std::move(outbound_payload)) {
        run_on_dispatcher(dispatcher.get(), [&] {
          server_ = make_transport<pqrs::unix_domain_stream::server>({
              .dispatcher = dispatcher.get(),
              .socket_file_path = server_socket_file_path,
              .options = options,
              .handlers = {

                  .bound = [this] {
                    server_bound_ = true;
                  },
                  .session_started = [this](const auto&,
                                            auto&&) {
                    ++peer_connected_count_;
                  },
                  .received = [this](auto peer_id,
                                     auto&& buffer) {
                    for (size_t i = 0; i < send_count_per_peer_; ++i) {
                      static_cast<void>(server_ptr_->async_send(peer_id,
                                                                *outbound_payload_));
                    }
                    server_received_count_ += buffer->size();
                  },
              },
          });
          server_ptr_ = server_.get();
        });
      }

      ~active_write_server() {
        server_.reset();
      }

    private:
      std::unique_ptr<pqrs::unix_domain_stream::server> server_;
      pqrs::unix_domain_stream::server* server_ptr_{nullptr};
      std::atomic_bool& server_bound_;
      std::atomic_size_t& peer_connected_count_;
      std::atomic_size_t& server_received_count_;
      size_t send_count_per_peer_;
      pqrs::not_null_shared_ptr_t<std::vector<uint8_t>> outbound_payload_;
    };

    auto server = std::make_unique<active_write_server>(dispatcher,
                                                        options,
                                                        server_bound,
                                                        peer_connected_count,
                                                        server_received_count,
                                                        send_count_per_peer,
                                                        outbound_payload);

    expect(wait_until([&] {
      return server_bound.load();
    }));

    asio::io_context io_ctx;
    auto work_guard = asio::make_work_guard(io_ctx);
    std::vector<std::unique_ptr<asio::local::stream_protocol::socket>> sockets;
    sockets.reserve(socket_count);

    for (size_t i = 0; i < socket_count; ++i) {
      auto socket = std::make_unique<asio::local::stream_protocol::socket>(io_ctx);
      socket->connect(asio::local::stream_protocol::endpoint(server_socket_file_path));
      sockets.push_back(std::move(socket));
    }

    std::atomic_bool keep_reading = true;
    std::vector<std::array<uint8_t, 4096>> read_buffers(socket_count);
    std::function<void(size_t)> start_read = [&](size_t index) {
      if (!keep_reading.load()) {
        return;
      }

      sockets[index]->async_read_some(
          asio::buffer(read_buffers[index]),
          [&, index](auto&& error_code,
                     auto bytes_transferred) {
            if (!error_code) {
              client_received_count += bytes_transferred;
              start_read(index);
            }
          });
    };

    for (size_t i = 0; i < socket_count; ++i) {
      start_read(i);
    }

    std::thread io_ctx_thread([&] {
      io_ctx.run();
    });

    auto user_data_frame = pqrs::unix_domain_stream::impl::protocol::make_user_data_frame(std::vector<uint8_t>{1});
    for (auto& socket : sockets) {
      asio::write(*socket,
                  asio::buffer(user_data_frame));
    }

    expect(wait_until([&] {
      return peer_connected_count.load() == socket_count;
    },
                      std::chrono::milliseconds(10000)));
    expect(wait_until([&] {
      return server_received_count.load() == socket_count;
    },
                      std::chrono::milliseconds(10000)));
    expect(wait_until([&] {
      return client_received_count.load() > 0;
    },
                      std::chrono::milliseconds(10000)));
    server.reset();

    keep_reading = false;
    for (auto& socket : sockets) {
      asio::error_code error_code;
      socket->close(error_code);
    }

    work_guard.reset();
    if (io_ctx_thread.joinable()) {
      io_ctx_thread.join();
    }

    dispatcher->terminate();
  };

  "unix_domain_stream::connected_client_survives_socket_file_removal"_test = [] {
    test_expectations expect;
    std::cout << "TEST_CASE(unix_domain_stream::connected_client_survives_socket_file_removal)" << std::endl;

    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);

    prepare_socket_file_path(server_socket_file_path);

    // Keep the server health check out of this test. This case is only about
    // the already accepted socket, not the server's rebind recovery path.
    auto options = test_options(test_options::make_parameters(
        {
            .write_timeout = std::chrono::milliseconds(1000),
            .max_send_queue_size = 128,
        },
        {
            .reconnect_interval = std::chrono::milliseconds(100),
        },
        {
            .bind_retry_interval = std::chrono::milliseconds(100),
            .socket_path_health_check_interval = std::chrono::milliseconds(60000),
        }));
    std::atomic<pqrs::unix_domain_stream::peer_id> connected_peer_id = 0;
    std::atomic<size_t> server_received_count = 0;
    std::atomic<size_t> client_received_count = 0;
    std::atomic_bool server_bound = false;
    std::atomic_bool client_connected = false;

    std::unique_ptr<pqrs::unix_domain_stream::server> server;
    run_on_dispatcher(dispatcher, [&] {
      server = make_transport<pqrs::unix_domain_stream::server>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = options,
          .handlers = {
              .bound = [&] {
                server_bound = true;
              },
              .session_started = [&](const auto& context,
                                     auto&&) {
                auto peer_id = context.peer.value();
                connected_peer_id = peer_id;
              },
              .received = [&](auto peer_id,
                              auto&& buffer) {
                server_received_count += buffer->size();
                expect(server->async_send(peer_id,
                                          *buffer) == submission_result::accepted);
              },
          },
      });
    });

    expect(wait_until([&] {
      return server_bound.load();
    }));

    std::unique_ptr<pqrs::unix_domain_stream::client> client;
    run_on_dispatcher(dispatcher, [&] {
      client = make_transport<pqrs::unix_domain_stream::client>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = options,
          .handlers = {
              .session_started = [&](const auto&,
                                     auto&&) {
                client_connected = true;
              },
              .received = [&](auto&& buffer) {
                client_received_count += buffer->size();
              },
          },
      });
    });

    expect(wait_until([&] {
      return client_connected.load();
    }));
    expect(wait_until([&] {
      return connected_peer_id.load() > 0_i;
    }));

    // Unlinking the socket pathname should not affect the connected socket
    // descriptors held by the client and server.
    std::error_code error_code;
    std::filesystem::remove(server_socket_file_path,
                            error_code);
    expect(!std::filesystem::exists(server_socket_file_path));

    // Prove the existing connection still works by sending user data through
    // the established client -> server -> client echo path.
    expect(client->async_send(std::vector<uint8_t>(24,
                                                   42)) == submission_result::accepted);

    expect(wait_until([&] {
      return client_received_count.load() == 24_i;
    }));
    expect(server_received_count.load() == 24_i);
    client.reset();
    server.reset();

    dispatcher->terminate();
  };

  "unix_domain_stream::server_removes_stale_socket_file_on_start"_test = [] {
    test_expectations expect;
    std::cout << "TEST_CASE(unix_domain_stream::server_removes_stale_socket_file_on_start)" << std::endl;

    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);

    prepare_socket_file_path(server_socket_file_path);

    // Leave behind a socket pathname without a listening server.
    asio::io_context io_ctx;
    asio::local::stream_protocol::acceptor stale_acceptor(io_ctx);
    stale_acceptor.open(asio::local::stream_protocol::endpoint(server_socket_file_path).protocol());
    stale_acceptor.bind(asio::local::stream_protocol::endpoint(server_socket_file_path));
    stale_acceptor.listen();
    stale_acceptor.close();
    expect(std::filesystem::exists(server_socket_file_path));

    asio::local::stream_protocol::socket stale_client_socket(io_ctx);
    asio::error_code stale_connect_error_code;
    stale_client_socket.connect(asio::local::stream_protocol::endpoint(server_socket_file_path),
                                stale_connect_error_code);
    expect(static_cast<bool>(stale_connect_error_code));

    auto options = make_options();
    std::atomic_bool stale_client_connected = false;
    std::atomic_bool stale_client_connect_failed = false;
    std::unique_ptr<pqrs::unix_domain_stream::client> stale_client;
    run_on_dispatcher(dispatcher, [&] {
      stale_client = make_transport<pqrs::unix_domain_stream::client>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = options,
          .handlers = {
              .session_started = [&](const auto&,
                                     auto&&) {
                stale_client_connected = true;
              },
              .connect_failed = [&](auto&&) {
                stale_client_connect_failed = true;
              },
          },
      });
    });

    expect(wait_until([&] {
      return stale_client_connect_failed.load();
    }));
    expect(!stale_client_connected.load());
    stale_client.reset();

    std::atomic_bool server_bound = false;
    std::atomic_bool client_connected = false;

    std::unique_ptr<pqrs::unix_domain_stream::server> server;
    run_on_dispatcher(dispatcher, [&] {
      server = make_transport<pqrs::unix_domain_stream::server>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = options,
          .handlers = {
              .bound = [&] {
                server_bound = true;
              },
          },
      });
    });

    expect(wait_until([&] {
      return server_bound.load();
    }));
    expect(std::filesystem::exists(server_socket_file_path));

    std::unique_ptr<pqrs::unix_domain_stream::client> client;
    run_on_dispatcher(dispatcher, [&] {
      client = make_transport<pqrs::unix_domain_stream::client>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = options,
          .handlers = {
              .session_started = [&](const auto&,
                                     auto&&) {
                client_connected = true;
              },
          },
      });
    });

    expect(wait_until([&] {
      return client_connected.load();
    }));

    client.reset();
    server.reset();

    dispatcher->terminate();
  };

  "unix_domain_stream::server_bind_retry_interval"_test = [] {
    test_expectations expect;
    std::cout << "TEST_CASE(unix_domain_stream::server_bind_retry_interval)" << std::endl;

    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);

    const auto missing_parent_socket_file_path = std::filesystem::path("tmp/missing-parent/server.sock");
    std::error_code error_code;
    std::filesystem::remove_all(missing_parent_socket_file_path.parent_path(),
                                error_code);

    auto options = test_options(test_options::make_parameters(
        {},
        {
            .reconnect_interval = std::chrono::milliseconds(100),
        },
        {
            .bind_retry_interval = std::chrono::milliseconds(100),
            .socket_path_health_check_interval = std::chrono::milliseconds(60000),
        }));

    std::atomic_size_t bind_failed_count = 0;
    std::unique_ptr<pqrs::unix_domain_stream::server> server;
    run_on_dispatcher(dispatcher, [&] {
      server = make_transport<pqrs::unix_domain_stream::server>({
          .dispatcher = dispatcher,
          .socket_file_path = missing_parent_socket_file_path,
          .options = options,
          .handlers = {
              .bind_failed = [&](auto&& error_code) {
                expect(static_cast<bool>(error_code));
                ++bind_failed_count;
              },
          },
      });
    });

    expect(wait_until([&] {
      return bind_failed_count.load() >= 3_i;
    },
                      std::chrono::milliseconds(1000)));

    // A missing parent directory should retry at bind_retry_interval pace, not
    // spin in a tight bind_failed loop.
    std::this_thread::sleep_for(std::chrono::milliseconds(250));
    expect(wait_dispatcher_barrier(dispatcher));
    expect(bind_failed_count.load() <= 8_i);

    server.reset();

    dispatcher->terminate();
  };

  "unix_domain_stream::server_bind_retry_zero_interval"_test = [] {
    test_expectations expect;
    std::cout << "TEST_CASE(unix_domain_stream::server_bind_retry_zero_interval)" << std::endl;

    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);

    const auto missing_parent_socket_file_path = std::filesystem::path("tmp/missing-parent/server.sock");
    std::error_code error_code;
    std::filesystem::remove_all(missing_parent_socket_file_path.parent_path(),
                                error_code);

    auto options = test_options(test_options::make_parameters(
        {},
        {
            .reconnect_interval = std::chrono::milliseconds(100),
        },
        {
            .bind_retry_interval = std::chrono::milliseconds(0),
            .socket_path_health_check_interval = std::chrono::milliseconds(60000),
        }));

    std::atomic_size_t bind_failed_count = 0;
    std::unique_ptr<pqrs::unix_domain_stream::server> server;
    run_on_dispatcher(dispatcher, [&] {
      server = make_transport<pqrs::unix_domain_stream::server>({
          .dispatcher = dispatcher,
          .socket_file_path = missing_parent_socket_file_path,
          .options = options,
          .handlers = {
              .bind_failed = [&](auto&& error_code) {
                expect(static_cast<bool>(error_code));
                ++bind_failed_count;
              },
          },
      });
    });

    std::this_thread::sleep_for(std::chrono::milliseconds(250));
    expect(wait_dispatcher_barrier(dispatcher));
    expect(bind_failed_count.load() > 0_i);
    expect(bind_failed_count.load() <= 5_i);

    server.reset();

    dispatcher->terminate();
  };

  "unix_domain_stream::verify_peer_runs_on_dispatcher"_test = [] {
    test_expectations expect;
    std::cout << "TEST_CASE(unix_domain_stream::verify_peer_runs_on_dispatcher)" << std::endl;

    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);

    prepare_socket_file_path(server_socket_file_path);

    auto options = test_options(test_options::make_parameters(
        {},
        {
            .reconnect_interval = std::chrono::milliseconds(1000),
        },
        {
            .bind_retry_interval = std::chrono::milliseconds(1000),
            .socket_path_health_check_interval = std::chrono::milliseconds(60000),
        }));

    std::atomic_bool server_bound = false;
    std::atomic_bool client_connected = false;
    std::atomic_bool verify_peer_called = false;
    std::promise<std::thread::id> verify_peer_thread_id_promise;
    std::promise<std::thread::id> peer_connected_thread_id_promise;

    // Capture the dispatcher thread used by verify_peer and peer_connected.
    std::unique_ptr<pqrs::unix_domain_stream::server> server;
    run_on_dispatcher(dispatcher, [&] {
      server = make_transport<pqrs::unix_domain_stream::server>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = options,
          .handlers = {
              .bound = [&] {
                server_bound = true;
              },
              .session_started = [&](const auto&,
                                     auto&&) {
                peer_connected_thread_id_promise.set_value(std::this_thread::get_id());
              },
          },
          .verify_peer = [&](auto&&) {
            if (!verify_peer_called.exchange(true)) {
              verify_peer_thread_id_promise.set_value(std::this_thread::get_id());
            }
            return true;
          },
      });
    });

    expect(wait_until([&] {
      return server_bound.load();
    }));

    std::unique_ptr<pqrs::unix_domain_stream::client> client;
    run_on_dispatcher(dispatcher, [&] {
      client = make_transport<pqrs::unix_domain_stream::client>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = options,
          .handlers = {
              .session_started = [&](const auto&,
                                     auto&&) {
                client_connected = true;
              },
          },
      });
    });

    expect(wait_until([&] {
      return client_connected.load();
    }));

    auto verify_peer_thread_id_future = verify_peer_thread_id_promise.get_future();
    auto peer_connected_thread_id_future = peer_connected_thread_id_promise.get_future();

    expect(verify_peer_thread_id_future.wait_for(std::chrono::milliseconds(3000)) == std::future_status::ready);
    expect(peer_connected_thread_id_future.wait_for(std::chrono::milliseconds(3000)) == std::future_status::ready);
    // verify_peer must run on the dispatcher so callers can use dispatcher-bound state safely.
    expect(verify_peer_thread_id_future.get() == peer_connected_thread_id_future.get());
    client.reset();
    server.reset();

    dispatcher->terminate();
  };

  "unix_domain_stream::server_exposes_send_targets_after_verification"_test = [] {
    test_expectations expect;
    using namespace pqrs::unix_domain_stream;
    using namespace std::chrono_literals;
    using access = impl::server_test_access;

    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);
    prepare_socket_file_path(server_socket_file_path);
    std::promise<void> verifier_entered;
    auto entered = verifier_entered.get_future();
    std::promise<void> release_verifier;
    auto released = release_verifier.get_future();
    std::atomic_bool bound = false;
    std::atomic_bool received = false;
    std::atomic<peer_id> verified_peer = 0;
    auto options = make_options();
    auto server = impl::state_test_access::make<impl::server_state>(
        dispatcher,
        server_socket_file_path,
        options.server,
        [&](const auto&) {
          verifier_entered.set_value();
          released.wait();
          return true;
        },
        {
            .bound = [&] {
              bound = true;
            },
            .session_started = [&](const auto& context,
                                   const auto&) {
              auto id = context.peer.value();
              verified_peer = id;
            },
        });

    std::unique_ptr<pqrs::unix_domain_stream::client> client;
    run_on_dispatcher(dispatcher, [&] {
      client = make_transport<pqrs::unix_domain_stream::client>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = options,
          .handlers = {
              .received = [&](auto data) {
                received = *data == std::vector<uint8_t>{42};
              },
          },
      });
    });

    server->start();
    expect(wait_until([&] {
      return bound.load();
    }));

    const auto verification_started = entered.wait_for(3s) == std::future_status::ready;
    if (expect(verification_started)) {
      invoke_on_io_context([&] {
        auto id = access::first_peer_id(*server);
        if (expect(id.has_value())) {
          expect(!access::has_submission_target(*server,
                                                *id));
        }
      });
      expect(verified_peer.load() == 0_u);
    }
    release_verifier.set_value();

    if (expect(wait_until([&] {
          return verified_peer != 0;
        }))) {
      expect(access::has_submission_target(*server,
                                           verified_peer));
      expect(server->async_send(verified_peer, {42}) == submission_result::accepted);
      expect(wait_until([&] {
        return received.load();
      }));
    }

    client.reset();
    server.reset();

    dispatcher->terminate();
  };

  "unix_domain_stream::server_drops_unverified_peer_data"_test = [] {
    test_expectations expect;
    std::cout << "TEST_CASE(unix_domain_stream::server_drops_unverified_peer_data)" << std::endl;

    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);

    prepare_socket_file_path(server_socket_file_path);

    auto options = test_options(test_options::make_parameters(
        {
            .read_timeout = std::chrono::milliseconds(1000),
            .write_timeout = std::chrono::milliseconds(1000),
            .max_send_queue_size = 128,
        },
        {
            .reconnect_interval = std::chrono::milliseconds(100),
        },
        {
            .bind_retry_interval = std::chrono::milliseconds(100),
            .socket_path_health_check_interval = std::chrono::milliseconds(60000),
        }));

    std::atomic_bool server_bound = false;
    std::atomic_size_t verify_peer_count = 0;
    std::atomic_size_t peer_connected_count = 0;
    std::atomic_size_t server_received_count = 0;
    std::atomic_size_t server_request_received_count = 0;

    // Reject the first peer and accept the second peer, without depending on
    // platform-specific peer_credentials values.
    std::unique_ptr<pqrs::unix_domain_stream::server> server;
    run_on_dispatcher(dispatcher, [&] {
      server = make_transport<pqrs::unix_domain_stream::server>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = options,
          .handlers = {
              .bound = [&] {
                server_bound = true;
              },
              .session_started = [&](const auto&,
                                     auto&&) {
                ++peer_connected_count;
              },
              .received = [&](auto,
                              auto&& buffer) {
                server_received_count += buffer->size();
              },
              .request_received = [&](auto,
                                      auto&&) {
                ++server_request_received_count;
              },
          },
          .verify_peer = [&](auto&&) {
            auto count = ++verify_peer_count;
            return count % 2 == 0;
          },
      });
    });

    expect(wait_until([&] {
      return server_bound.load();
    }));

    // Use raw protocol frames so the first peer can send data immediately after
    // connecting, before the server closes the unverified connection.
    auto user_data_frame = pqrs::unix_domain_stream::impl::protocol::make_user_data_frame(std::vector<uint8_t>{1,
                                                                                                               2,
                                                                                                               3});
    auto request_frame = pqrs::unix_domain_stream::impl::protocol::make_request_frame(1,
                                                                                      std::vector<uint8_t>{4,
                                                                                                           5,
                                                                                                           6});

    asio::io_context io_ctx;

    // The rejected peer sends valid user data and request frames, but they must
    // not be exposed through the server's public signals.
    asio::local::stream_protocol::socket rejected_socket(io_ctx);
    rejected_socket.connect(asio::local::stream_protocol::endpoint(server_socket_file_path));
    asio::write(rejected_socket,
                asio::buffer(user_data_frame));
    asio::write(rejected_socket,
                asio::buffer(request_frame));

    expect(wait_until([&] {
      return verify_peer_count.load() == 1_i;
    }));
    expect(wait_dispatcher_barrier(dispatcher));

    expect(peer_connected_count.load() == 0_i);
    expect(server_received_count.load() == 0_i);
    expect(server_request_received_count.load() == 0_i);

    asio::error_code close_error_code;
    rejected_socket.close(close_error_code);

    // A verified peer should still be usable and should receive normal signal
    // delivery for the same frame types.
    asio::local::stream_protocol::socket accepted_socket(io_ctx);
    accepted_socket.connect(asio::local::stream_protocol::endpoint(server_socket_file_path));

    expect(wait_until([&] {
      return peer_connected_count.load() == 1_i;
    }));
    expect(verify_peer_count.load() == 2_i);

    asio::write(accepted_socket,
                asio::buffer(user_data_frame));
    asio::write(accepted_socket,
                asio::buffer(request_frame));

    expect(wait_until([&] {
      return server_received_count.load() == 3_i;
    }));
    expect(wait_until([&] {
      return server_request_received_count.load() == 1_i;
    }));

    accepted_socket.close(close_error_code);
    server.reset();

    dispatcher->terminate();
  };

  "unix_domain_stream::client_peer_verification_failed"_test = [] {
    test_expectations expect;
    std::cout << "TEST_CASE(unix_domain_stream::client_peer_verification_failed)" << std::endl;

    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);

    prepare_socket_file_path(server_socket_file_path);

    auto options = make_options();
    std::atomic_bool server_bound = false;
    std::atomic_bool client_connected = false;
    std::atomic_size_t peer_verification_failed_count = 0;

    // The server accepts connections normally; the client rejects the server peer.
    std::unique_ptr<pqrs::unix_domain_stream::server> server;
    run_on_dispatcher(dispatcher, [&] {
      server = make_transport<pqrs::unix_domain_stream::server>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = options,
          .handlers = {
              .bound = [&] {
                server_bound = true;
              },
          },
      });
    });

    expect(wait_until([&] {
      return server_bound.load();
    }));

    std::unique_ptr<pqrs::unix_domain_stream::client> client;
    run_on_dispatcher(dispatcher, [&] {
      client = make_transport<pqrs::unix_domain_stream::client>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = options,
          .handlers = {
              .session_started = [&](const auto&,
                                     auto&&) {
                client_connected = true;
              },
              .peer_verification_failed = [&](auto&&) {
                ++peer_verification_failed_count;
              },
          },
          .verify_peer = [](auto&&) {
            return false;
          },
      });
    });

    // A rejected server peer should notify failure and never publish connected.
    expect(wait_until([&] {
      return peer_verification_failed_count.load() >= 1_i;
    }));
    expect(!client_connected.load());
    client.reset();
    server.reset();

    dispatcher->terminate();
  };

  "unix_domain_stream::throwing_verifier_rejects_the_connection_and_allows_retry"_test = [] {
    test_expectations expect;
    using namespace pqrs::unix_domain_stream;

    for (bool server_verifies : {false,
                                 true}) {
      auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
      auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);
      prepare_socket_file_path(server_socket_file_path);

      std::atomic_size_t verification_attempts = 0;
      std::atomic_size_t verification_failures = 0;
      std::atomic_size_t client_connections = 0;
      std::atomic_size_t server_connections = 0;
      std::atomic_size_t messages = 0;
      auto verifier = [&](const peer_credentials&) {
        if (++verification_attempts == 1) {
          throw std::runtime_error("test verifier rejected the first connection");
        }
        return true;
      };

      using peer_verifier = std::function<bool(const peer_credentials&)>;
      std::unique_ptr<pqrs::unix_domain_stream::server> server;
      std::unique_ptr<pqrs::unix_domain_stream::client> client;
      run_on_dispatcher(dispatcher, [&] {
        server = make_transport<pqrs::unix_domain_stream::server>({
            .dispatcher = dispatcher,
            .socket_file_path = server_socket_file_path,
            .options = make_options(),
            .handlers = {
                .session_started = [&](const auto&,
                                       const auto&) {
                  ++server_connections;
                },
                .received = [&](auto,
                                auto data) {
                  if (*data == std::vector<uint8_t>{42}) {
                    ++messages;
                  }
                },
            },
            .verify_peer = server_verifies ? peer_verifier(verifier) : peer_verifier(default_verify_peer),
        });
      });
      run_on_dispatcher(dispatcher, [&] {
        client = make_transport<pqrs::unix_domain_stream::client>({
            .dispatcher = dispatcher,
            .socket_file_path = server_socket_file_path,
            .options = make_options(),
            .handlers = {
                .session_started = [&](const auto&,
                                       const auto&) {
                  ++client_connections;
                },
                .peer_verification_failed = [&](const auto&) {
                  ++verification_failures;
                },
            },
            .verify_peer = server_verifies ? peer_verifier(default_client_verify_peer) : peer_verifier(verifier),
        });
      });

      if (expect(wait_until([&] {
            return verification_attempts >= 2 && client_connections >= 1 && server_connections >= 1;
          }))) {
        expect(client->async_send({42}) == submission_result::accepted);
        expect(wait_until([&] {
          return messages == 1;
        }));
      }
      expect(verification_failures.load() == (server_verifies ? 0u : 1u));
      if (server_verifies) {
        expect(server_connections.load() == 1_u);
      } else {
        expect(client_connections.load() == 1_u);
      }

      client.reset();
      server.reset();

      dispatcher->terminate();
    }
  };

  "unix_domain_stream::peer_dispatcher_callbacks_do_not_keep_peer_alive"_test = [] {
    test_expectations expect;
    std::cout << "TEST_CASE(unix_domain_stream::peer_dispatcher_callbacks_do_not_keep_peer_alive)" << std::endl;

    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);

    asio::io_context io_ctx;
    auto work_guard = asio::make_work_guard(io_ctx);
    std::thread io_ctx_thread([&] {
      io_ctx.run();
    });

    asio::local::stream_protocol::socket peer_socket(io_ctx);
    asio::local::stream_protocol::socket raw_socket(io_ctx);
    asio::local::connect_pair(peer_socket,
                              raw_socket);

    std::promise<void> blocker_started_promise;
    auto blocker_started_future = blocker_started_promise.get_future();
    std::promise<void> unblock_promise;
    auto unblock_future = unblock_promise.get_future().share();

    std::promise<void> ready_deadline_passed_promise;
    {
      test_dispatcher_client blocker(dispatcher);
      blocker.enqueue_to_dispatcher([&] {
        blocker_started_promise.set_value();
        unblock_future.wait();
      });
      expect(blocker_started_future.wait_for(std::chrono::milliseconds(3000)) == std::future_status::ready);

      auto options = make_options();
      auto peer = pqrs::unix_domain_stream::impl::peer::make({
                                                                 .dispatcher = dispatcher,
                                                                 .socket = std::move(peer_socket),
                                                                 .options = options.client,
                                                             })
                      .get();
      std::weak_ptr<pqrs::unix_domain_stream::impl::peer> weak_peer(peer);

      // Wait on the peer io_context until after ready_deadline should have
      // enqueued peer->ready behind the blocked dispatcher job.
      auto ready_deadline_passed = std::make_shared<asio::steady_timer>(io_ctx);
      auto ready_deadline_passed_future = ready_deadline_passed_promise.get_future();
      ready_deadline_passed->expires_after(std::chrono::milliseconds(300));
      ready_deadline_passed->async_wait([ready_deadline_passed, &ready_deadline_passed_promise](auto&&) {
        ready_deadline_passed_promise.set_value();
      });
      expect(ready_deadline_passed_future.wait_for(std::chrono::milliseconds(3000)) == std::future_status::ready);

      // The queued dispatcher callback must not keep peer alive after the owner
      // closes it.
      peer->async_close();
      peer.reset();

      expect(wait_until([&] {
        return weak_peer.expired();
      }));

      unblock_promise.set_value();
    }

    asio::error_code error_code;
    raw_socket.close(error_code);

    work_guard.reset();
    if (io_ctx_thread.joinable()) {
      io_ctx_thread.join();
    }

    dispatcher->terminate();
  };

  "unix_domain_stream::peer_close_cancels_timers_when_socket_is_closed"_test = [] {
    test_expectations expect;
    std::cout << "TEST_CASE(unix_domain_stream::peer_close_cancels_timers_when_socket_is_closed)" << std::endl;

    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);

    asio::io_context io_ctx;
    auto work_guard = asio::make_work_guard(io_ctx);
    std::thread io_ctx_thread([&] {
      io_ctx.run();
    });

    auto options = make_options();
    options.client.common_parameters.heartbeat_interval = std::chrono::milliseconds(1000);
    options.client.common_parameters.heartbeat_timeout = std::chrono::milliseconds(1000);

    // A default-constructed socket is already closed. The factory still arms
    // the peer timers, so async_close must cancel them even though there is no
    // socket to close.
    asio::local::stream_protocol::socket socket(io_ctx);
    auto peer = pqrs::unix_domain_stream::impl::peer::make({
                                                               .dispatcher = dispatcher,
                                                               .socket = std::move(socket),
                                                               .options = options.client,
                                                           })
                    .get();
    std::weak_ptr<pqrs::unix_domain_stream::impl::peer> weak_peer(peer);

    peer->async_close();
    peer.reset();

    expect(wait_until([&] {
      return weak_peer.expired();
    },
                      std::chrono::milliseconds(300)));

    work_guard.reset();
    if (io_ctx_thread.joinable()) {
      io_ctx_thread.join();
    }

    dispatcher->terminate();
  };

  "unix_domain_stream::peer_reports_only_the_first_terminal_error"_test = [] {
    test_expectations expect;
    using namespace pqrs::unix_domain_stream::impl;
    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);

    asio::io_context io_context;
    asio::local::stream_protocol::socket socket(io_context);
    asio::local::stream_protocol::socket remote_socket(io_context);
    asio::local::connect_pair(socket,
                              remote_socket);
    std::vector<asio::error_code> errors;
    size_t closed_count = 0;
    std::shared_ptr<peer> connection;
    connection = peer::make({
                                .dispatcher = dispatcher,
                                .socket = std::move(socket),
                                .options = make_options().client,

                                .make_handlers = [&](auto,
                                                     auto) {
                                  return peer::handlers{
                                      .error_occurred = [&](const auto& error) {
                                        errors.push_back(error);
                                      },
                                      .closed = [&](const auto&) {
                                        ++closed_count;
                                      },
                                  };
                                },
                            })
                     .get();

    // Both failure completions may already be queued when the first one closes the socket.
    asio::post(io_context, [&] {
      peer_test_access::handle_error(*connection,
                                     asio::error::timed_out);
      peer_test_access::handle_error(*connection,
                                     asio::error::connection_reset);
    });
    io_context.run();

    if (expect(wait_dispatcher_barrier(dispatcher))) {
      expect(errors == std::vector<asio::error_code>{asio::error::timed_out});
      expect(closed_count == 1_u);
    }
  };

  "unix_domain_stream::closing_a_retained_peer_releases_its_buffers"_test = [] {
    test_expectations expect;
    using namespace pqrs::unix_domain_stream::impl;
    using namespace std::chrono_literals;

    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);
    for (bool body_read_pending : {false,
                                   true}) {
      asio::io_context io_context;
      asio::local::stream_protocol::socket socket(io_context);
      asio::local::stream_protocol::socket remote(io_context);
      asio::local::connect_pair(socket,
                                remote);

      // Keep one write active and queue a second frame behind it.
      socket.set_option(asio::socket_base::send_buffer_size(4096));
      socket.non_blocking(true);
      std::array<uint8_t, 4096> filler{};
      asio::error_code error;
      while (socket.write_some(asio::buffer(filler),
                               error) != 0) {
      }
      while (socket.write_some(asio::buffer(filler.data(),
                                            1),
                               error) != 0) {
      }
      expect(error == asio::error::would_block || error == asio::error::try_again);

      const auto frame = protocol::make_user_data_frame(std::vector<uint8_t>(1024,
                                                                             42));
      asio::write(remote,
                  asio::buffer(frame.data(),
                               body_read_pending ? protocol::header_size : frame.size()));

      std::shared_ptr<peer> connection;
      size_t close_calls = 0;
      connection = peer::make({
                                  .dispatcher = dispatcher,
                                  .socket = std::move(socket),
                                  .options = make_options().client,

                                  .make_handlers = [&](auto,
                                                       auto) {
                                    return peer::handlers{
                                        .transport_closed = [&](const auto&) {
                                          ++close_calls;
                                          const auto buffers = peer_test_access::inspect_buffers(*connection);
                                          expect(buffers.queued_writes == 0_u);
                                          expect(buffers.write_in_progress);
                                          expect((buffers.read_capacity > 0) == body_read_pending);
                                        },
                                    };
                                  },
                              })
                       .get();

      asio::post(io_context, [&] {
        connection->send({1});
        connection->send({2});
      });
      io_context.run_for(50ms);

      const auto before = peer_test_access::inspect_buffers(*connection);
      expect(before.read_capacity > 0_u);
      expect(before.read_in_progress == body_read_pending);
      expect(before.queued_writes == 1_u);
      expect(before.write_in_progress);

      connection->async_close();
      io_context.restart();
      io_context.run();

      const auto after = peer_test_access::inspect_buffers(*connection);
      expect(close_calls == 1_u);
      expect(after.read_capacity == 0_u);
      expect(!after.read_in_progress);
      expect(after.queued_writes == 0_u);
      expect(!after.write_in_progress);
    }
    dispatcher->terminate();
  };

  "unix_domain_stream::invalid_initial_frames_do_not_make_the_peer_ready"_test = [] {
    test_expectations expect;
    using namespace pqrs::unix_domain_stream::impl;
    using namespace std::chrono_literals;
    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);
    const std::vector<uint8_t> oversized(9,
                                         1);
    const auto bad_frames = {
        protocol::make_user_data_frame(oversized),
        protocol::make_frame(protocol::message_type::request),
        protocol::make_frame(protocol::message_type::response),
    };

    for (const auto& frame : bad_frames) {
      asio::io_context io_context;
      asio::local::stream_protocol::socket socket(io_context);
      asio::local::stream_protocol::socket remote(io_context);
      asio::local::connect_pair(socket,
                                remote);

      std::atomic_size_t ready = 0;
      std::atomic_size_t size_errors = 0;
      std::shared_ptr<peer> connection;
      connection = peer::make({
                                  .dispatcher = dispatcher,
                                  .socket = std::move(socket),
                                  .options = pqrs::unix_domain_stream::common_options({.max_message_size = 8}),

                                  .make_handlers = [&](auto,
                                                       auto) {
                                    return peer::handlers{
                                        .ready = [&] {
                                          ++ready;
                                        },
                                        .error_occurred = [&](const auto& error) {
                                          if (error == asio::error::message_size) {
                                            ++size_errors;
                                          }
                                        },
                                    };
                                  },
                              })
                       .get();
      asio::write(remote,
                  asio::buffer(frame));

      io_context.run_for(250ms);
      expect(wait_dispatcher_barrier(dispatcher));
      expect(size_errors.load() == 1_u);
      expect(ready.load() == 0_u);

      connection->async_close();
      io_context.restart();
      io_context.run();
    }
    dispatcher->terminate();
  };

  "unix_domain_stream::a_slow_health_check_reply_keeps_the_connection_internal"_test = [] {
    test_expectations expect;
    using namespace pqrs::unix_domain_stream::impl;
    using namespace std::chrono_literals;
    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);

    asio::io_context io_context;
    asio::local::stream_protocol::socket socket(io_context);
    asio::local::stream_protocol::socket remote(io_context);
    asio::local::connect_pair(socket,
                              remote);

    // Fill the outgoing socket buffer so the reply stays pending past the ready deadline.
    socket.set_option(asio::socket_base::send_buffer_size(4096));
    socket.non_blocking(true);
    std::array<uint8_t, 4096> filler{};
    asio::error_code error;
    while (socket.write_some(asio::buffer(filler),
                             error) != 0) {
    }
    while (socket.write_some(asio::buffer(filler.data(),
                                          1),
                             error) != 0) {
    }
    expect(error == asio::error::would_block || error == asio::error::try_again);

    std::atomic_size_t ready = 0;
    std::shared_ptr<peer> connection;
    connection = peer::make({
                                .dispatcher = dispatcher,
                                .socket = std::move(socket),
                                .options = make_options().server,

                                .make_handlers = [&](auto,
                                                     auto) {
                                  return peer::handlers{.ready = [&] {
                                    ++ready;
                                  }};
                                },
                            })
                     .get();
    asio::write(remote,
                asio::buffer(protocol::make_health_check_frame()));

    io_context.run_for(250ms);
    expect(connection->is_open());
    expect(wait_dispatcher_barrier(dispatcher));
    expect(ready.load() == 0_u);

    connection->async_close();
    io_context.restart();
    io_context.run();
    connection.reset();
    dispatcher->terminate();
  };

  "unix_domain_stream::expired_request_closes_peer_before_its_write_starts"_test = [] {
    test_expectations expect;
    using namespace pqrs::unix_domain_stream;
    using namespace pqrs::unix_domain_stream::impl;
    using namespace std::chrono_literals;

    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);
    asio::io_context io_context;
    asio::local::stream_protocol::socket socket(io_context);
    asio::local::stream_protocol::socket remote(io_context);
    asio::local::connect_pair(socket,
                              remote);

    // Block the active write until the queued request expires.
    socket.set_option(asio::socket_base::send_buffer_size(4096));
    socket.non_blocking(true);
    std::array<uint8_t, 4096> filler{};
    size_t filled_bytes = 0;
    asio::error_code error;
    while (auto count = socket.write_some(asio::buffer(filler),
                                          error)) {
      filled_bytes += count;
    }
    while (auto count = socket.write_some(asio::buffer(filler.data(),
                                                       1),
                                          error)) {
      filled_bytes += count;
    }
    expect(error == asio::error::would_block || error == asio::error::try_again);

    common_options options;
    auto connection = peer::make({
                                     .dispatcher = dispatcher,
                                     .socket = std::move(socket),
                                     .options = options,
                                 })
                          .get();
    asio::post(io_context, [&] {
      connection->send({10});
      connection->send_request(11, {11},
                               asio_helper::time_point::after(20ms));
      expect(connection->request_waits_to_write(11));
    });
    io_context.run_for(75ms);
    expect(connection->is_open());

    std::vector<uint8_t> already_written(filled_bytes);
    asio::read(remote,
               asio::buffer(already_written));
    io_context.restart();
    io_context.run_for(250ms);
    expect(!connection->is_open());

    auto expected = protocol::make_user_data_frame({10});
    std::vector<uint8_t> received(expected.size());
    asio::read(remote,
               asio::buffer(received),
               error);
    expect(!error);
    expect(received == expected);
    std::array<uint8_t, 1> extra{};
    expect(remote.read_some(asio::buffer(extra),
                            error) == 0_u);
    expect(error == asio::error::eof);
    connection.reset();
    dispatcher->terminate();
  };

  "unix_domain_stream::client_async_request"_test = [] {
    test_expectations expect;
    std::cout << "TEST_CASE(unix_domain_stream::client_async_request)" << std::endl;

    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);

    prepare_socket_file_path(server_socket_file_path);

    auto options = make_options();
    std::atomic_bool server_bound = false;
    std::atomic_bool client_connected = false;

    std::optional<pqrs::unix_domain_stream::server::request> first_request;
    std::unique_ptr<pqrs::unix_domain_stream::server> server;
    run_on_dispatcher(dispatcher, [&] {
      server = make_transport<pqrs::unix_domain_stream::server>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = options,
          .handlers = {
              .bound = [&] {
                server_bound = true;
              },
              .request_received = [&](auto request_id,
                                      auto&& buffer) {
                if (buffer->at(0) == 1) {
                  first_request = request_id;
                  return;
                }

                expect(server->async_respond(request_id,
                                             std::vector<uint8_t>{20}) == submission_result::accepted);
                expect(server->async_respond(*first_request,
                                             std::vector<uint8_t>{10}) == submission_result::accepted);
              },
          },
      });
    });

    // Delay the response to request 1 until request 2 arrives, to confirm
    // responses are matched by request_id rather than completion order.

    expect(wait_until([&] {
      return server_bound.load();
    }));

    std::unique_ptr<pqrs::unix_domain_stream::client> client;
    run_on_dispatcher(dispatcher, [&] {
      client = make_transport<pqrs::unix_domain_stream::client>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = options,
          .handlers = {
              .session_started = [&](const auto&,
                                     auto&&) {
                client_connected = true;
              },
          },
      });
    });

    expect(wait_until([&] {
      return client_connected.load();
    }));

    std::promise<async_request_test_result> promise1;
    std::promise<async_request_test_result> promise2;
    auto future1 = promise1.get_future();
    auto future2 = promise2.get_future();

    // Send two concurrent requests and complete them in reverse order.
    expect(client->async_request(std::vector<uint8_t>{1},
                                 [&promise1](pqrs::unix_domain_stream::request_result completion_result) {
                                   auto [error_code, response] = split_request_result(std::move(completion_result));
                                   promise1.set_value({error_code,
                                                       response});
                                 }) == submission_result::accepted);
    expect(client->async_request(std::vector<uint8_t>{2},
                                 [&promise2](pqrs::unix_domain_stream::request_result completion_result) {
                                   auto [error_code, response] = split_request_result(std::move(completion_result));
                                   promise2.set_value({error_code,
                                                       response});
                                 }) == submission_result::accepted);

    expect(future1.wait_for(std::chrono::milliseconds(3000)) == std::future_status::ready);
    expect(future2.wait_for(std::chrono::milliseconds(3000)) == std::future_status::ready);

    auto [error_code1, response1] = future1.get();
    auto [error_code2, response2] = future2.get();

    // Each callback should receive the response for its own request_id.
    expect(!error_code1);
    expect(!error_code2);
    expect(response1 != nullptr);
    expect(response2 != nullptr);
    expect(*response1 == std::vector<uint8_t>{10});
    expect(*response2 == std::vector<uint8_t>{20});
    client.reset();
    server.reset();

    dispatcher->terminate();
  };

  "unix_domain_stream::client_async_request_timeout"_test = [] {
    test_expectations expect;
    std::cout << "TEST_CASE(unix_domain_stream::client_async_request_timeout)" << std::endl;

    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);

    prepare_socket_file_path(server_socket_file_path);

    auto options = make_options();
    options.client.common_parameters.request_timeout = std::chrono::milliseconds(100);
    std::atomic_bool server_bound = false;
    std::atomic_size_t client_connected_count = 0;
    std::atomic_size_t client_closed_count = 0;
    std::atomic_size_t server_request_received_count = 0;

    // Accept the request on the server, but intentionally do not respond.
    std::unique_ptr<pqrs::unix_domain_stream::server> server;
    run_on_dispatcher(dispatcher, [&] {
      server = make_transport<pqrs::unix_domain_stream::server>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = options,
          .handlers = {
              .bound = [&] {
                server_bound = true;
              },
              .request_received = [&](auto,
                                      auto&&) {
                ++server_request_received_count;
              },
          },
      });
    });

    expect(wait_until([&] {
      return server_bound.load();
    }));

    std::unique_ptr<pqrs::unix_domain_stream::client> client;
    run_on_dispatcher(dispatcher, [&] {
      client = make_transport<pqrs::unix_domain_stream::client>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = options,
          .handlers = {
              .session_started = [&](const auto&,
                                     auto&&) {
                ++client_connected_count;
              },
              .session_ended = [&](const auto&,
                                   const auto&) {
                ++client_closed_count;
              },
          },
      });
    });

    expect(wait_until([&] {
      return client_connected_count.load() == 1_i;
    }));

    std::promise<async_request_test_result> promise;
    auto future = promise.get_future();

    // The client-side per-request timeout should complete the callback.
    expect(client->async_request(std::vector<uint8_t>{1},
                                 [&promise](pqrs::unix_domain_stream::request_result completion_result) {
                                   auto [error_code, response] = split_request_result(std::move(completion_result));
                                   promise.set_value({error_code,
                                                      response});
                                 }) == submission_result::accepted);

    expect(future.wait_for(std::chrono::milliseconds(3000)) == std::future_status::ready);

    auto [error_code, response] = future.get();

    // Timeout is local to the pending request; the server still saw the request.
    expect(error_code == asio::error::timed_out);
    expect(response == nullptr);
    expect(server_request_received_count.load() == 1_i);

    // By default, a request timeout invalidates the connection and reconnects.
    expect(wait_until([&] {
      return client_closed_count.load() == 1_i;
    }));
    expect(wait_until([&] {
      return client_connected_count.load() == 2_i;
    }));
    client.reset();
    server.reset();

    dispatcher->terminate();
  };

  "unix_domain_stream::client_async_request_timeout_restores_communication_after_reconnect"_test = [] {
    test_expectations expect;
    std::cout << "TEST_CASE(unix_domain_stream::client_async_request_timeout_restores_communication_after_reconnect)" << std::endl;

    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);

    prepare_socket_file_path(server_socket_file_path);

    auto parameters = test_options::make_parameters(
        {
            .write_timeout = std::chrono::milliseconds(1000),
            .max_send_queue_size = 128,
        },
        {
            .reconnect_interval = std::chrono::milliseconds(100),
        },
        {
            .bind_retry_interval = std::chrono::milliseconds(100),
            .socket_path_health_check_interval = std::chrono::milliseconds(60000),
        });
    auto options = test_options(parameters);

    std::atomic_bool server_bound = false;
    std::atomic<pqrs::unix_domain_stream::session_id> ready_session{0}, ended_session{0}, failed_session{0};
    std::atomic_bool timed_out_session{false};
    std::atomic_size_t client_connected_count = 0;
    std::atomic_size_t client_closed_count = 0;
    std::atomic_size_t client_received_count = 0;
    std::atomic_size_t server_request_received_count = 0;

    // Accept the request without responding, but echo normal user data.
    std::unique_ptr<pqrs::unix_domain_stream::server> server;
    run_on_dispatcher(dispatcher, [&] {
      server = make_transport<pqrs::unix_domain_stream::server>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = options,
          .handlers = {
              .bound = [&] {
                server_bound = true;
              },
              .received = [&](auto peer_id,
                              auto&& buffer) {
                expect(server->async_send(peer_id,
                                          *buffer) == submission_result::accepted);
              },
              .request_received = [&](auto,
                                      auto&&) {
                ++server_request_received_count;
              },
          },
      });
    });

    expect(wait_until([&] {
      return server_bound.load();
    }));

    std::unique_ptr<pqrs::unix_domain_stream::client> client;
    run_on_dispatcher(dispatcher, [&] {
      client = make_transport<pqrs::unix_domain_stream::client>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = options,
          .handlers = {
              .session_started = [&](const auto& context,
                                     const auto&) {
                ready_session = context.session;
                ++client_connected_count;
              },
              .session_ended = [&](const auto& context,
                                   const auto& error) {
                ended_session = context.session;
                timed_out_session = error == asio::error::timed_out;
                ++client_closed_count;
              },
              .received = [&](auto&& buffer) {
                client_received_count += buffer->size();
              },
          },
      });
    });

    expect(wait_until([&] {
      return client_connected_count.load() == 1_i;
    }));

    const auto original_session = ready_session.load();
    expect(original_session != 0_u);

    std::promise<async_request_test_result> promise;
    auto future = promise.get_future();

    expect(client->async_request_with_context(std::vector<uint8_t>{1},
                                              std::chrono::milliseconds(100),
                                              [&](pqrs::unix_domain_stream::request_result completion_result,
                                                  auto context) {
                                                auto [error_code, response] = split_request_result(std::move(completion_result));
                                                failed_session = context.ended_session.value_or(0);
                                                promise.set_value({error_code,
                                                                   response});
                                              }) == submission_result::accepted);

    expect(future.wait_for(std::chrono::milliseconds(3000)) == std::future_status::ready);

    auto [error_code, response] = future.get();
    expect(error_code == asio::error::timed_out);
    expect(response == nullptr);
    expect(server_request_received_count.load() == 1_i);

    expect(wait_until([&] {
      return client_closed_count.load() == 1 && client_connected_count.load() == 2;
    }));

    expect(wait_until([&] {
      return ended_session != 0 && ready_session != original_session;
    }));
    expect(ended_session.load() == original_session);
    expect(failed_session.load() == original_session);
    expect(timed_out_session.load());

    expect(client->async_send(std::vector<uint8_t>(8,
                                                   42)) == submission_result::accepted);
    expect(wait_until([&] {
      return client_received_count.load() == 8_i;
    }));

    client.reset();
    server.reset();

    dispatcher->terminate();
  };

  "unix_domain_stream::client_async_request_not_connected"_test = [] {
    test_expectations expect;
    std::cout << "TEST_CASE(unix_domain_stream::client_async_request_not_connected)" << std::endl;

    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);

    prepare_socket_file_path(server_socket_file_path);

    auto options = make_options();

    auto client = make_transport<pqrs::unix_domain_stream::client>({
        .dispatcher = dispatcher,
        .socket_file_path = server_socket_file_path,
        .options = options,
    });

    expect(client->async_request(std::vector<uint8_t>{1}, [&expect](pqrs::unix_domain_stream::request_result) {
      expect(false) << "a rejected request must not invoke its completion";
    }) == submission_result::retryable);

    client.reset();

    dispatcher->terminate();
  };

  "unix_domain_stream::async_request_moves_completion_through_async_queues"_test = [] {
    test_expectations expect;
    using namespace pqrs::unix_domain_stream;
    using namespace std::chrono_literals;

    struct counted_completion {
      std::atomic_size_t& copies;
      pqrs::not_null_shared_ptr_t<std::promise<async_request_test_result>> result;

      counted_completion(std::atomic_size_t& copies,
                         pqrs::not_null_shared_ptr_t<std::promise<async_request_test_result>> result)
          : copies(copies),
            result(std::move(result)) {}
      counted_completion(counted_completion&&) = default;
      counted_completion(const counted_completion& other)
          : copies(other.copies),
            result(other.result) {
        ++copies;
      }

      void operator()(pqrs::unix_domain_stream::request_result completion) const {
        result->set_value(split_request_result(std::move(completion)));
      }
    };

    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);
    prepare_socket_file_path(server_socket_file_path);
    auto options = make_options();
    const std::vector<uint8_t> payload{42};
    std::atomic_size_t copies = 0;
    std::atomic<peer_id> connected_peer = 0;
    std::atomic_bool client_connected = false;
    std::unique_ptr<pqrs::unix_domain_stream::server> server;
    std::unique_ptr<pqrs::unix_domain_stream::client> client;
    run_on_dispatcher(dispatcher, [&] {
      server = make_transport<pqrs::unix_domain_stream::server>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = options,
          .handlers = {
              .session_started = [&](const auto& context,
                                     const auto&) {
                auto peer = context.peer.value();
                connected_peer = peer;
              },
              .request_received = [&](auto request,
                                      auto data) {
                expect(server->async_respond(request,
                                             *data) == submission_result::accepted);
              },
          },
      });
    });
    run_on_dispatcher(dispatcher, [&] {
      client = make_transport<pqrs::unix_domain_stream::client>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = options,
          .handlers = {
              .session_started = [&](const auto&,
                                     const auto&) {
                client_connected = true;
              },
              .request_received = [&](auto request,
                                      auto data) {
                expect(client->async_respond(request,
                                             *data) == submission_result::accepted);
              },
          },
      });
    });

    for (bool connected : {false,
                           true}) {
      if (connected) {

        if (!expect(wait_until([&] {
              return connected_peer != 0 && client_connected;
            }))) {
          break;
        }
      }

      for (bool server_requests : {false,
                                   true}) {
        auto promise = std::make_shared<std::promise<async_request_test_result>>();
        auto result = promise->get_future();
        async_request_callback callback = counted_completion(copies,
                                                             promise);
        auto submission = server_requests
                              ? server->async_request(connected_peer,
                                                      payload,
                                                      std::move(callback))
                              : client->async_request(payload,
                                                      std::move(callback));
        if (connected) {
          expect(submission == submission_result::accepted);
          if (expect(result.wait_for(3s) == std::future_status::ready)) {
            auto [error, data] = result.get();
            expect(!error);
            expect(data && *data == payload);
          }
        } else {
          expect(submission == (server_requests ? submission_result::permanent_failure
                                                : submission_result::retryable));
          invoke_on_io_context([] {});
          expect(wait_dispatcher_barrier(dispatcher));
          expect(result.wait_for(0ms) == std::future_status::timeout);
        }
      }
    }
    expect(copies.load() == 0_u);
    client.reset();
    server.reset();

    dispatcher->terminate();
  };

  "unix_domain_stream::client_submissions_do_not_cross_a_reconnect"_test = [] {
    test_expectations expect;
    using namespace pqrs::unix_domain_stream;
    using namespace std::chrono_literals;

    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);
    prepare_socket_file_path(server_socket_file_path);

    std::atomic_size_t connected = 0;
    std::atomic_size_t old_messages = 0;
    std::atomic_size_t new_messages = 0;
    std::atomic_size_t old_requests = 0;
    std::promise<void> io_blocked;
    auto blocked = io_blocked.get_future();
    std::promise<void> release_io;
    auto released = release_io.get_future().share();
    std::promise<asio::error_code> request_result;
    auto completion = request_result.get_future();

    std::unique_ptr<pqrs::unix_domain_stream::server> server;
    run_on_dispatcher(dispatcher, [&] {
      server = make_transport<pqrs::unix_domain_stream::server>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = make_options(),
          .handlers = {
              .received = [&](auto,
                              auto data) {
                if (*data == std::vector<uint8_t>{2}) {
                  ++new_messages;
                } else {
                  ++old_messages;
                }
              },
              .request_received = [&](auto,
                                      auto) {
                ++old_requests;
              },
          },
      });
    });
    std::unique_ptr<pqrs::unix_domain_stream::client> client;
    run_on_dispatcher(dispatcher, [&] {
      client = make_transport<pqrs::unix_domain_stream::client>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = make_options(),
          .handlers = {
              .session_started = [&](const auto&,
                                     const auto&) {
                ++connected;
              },
          },
      });
    });

    if (expect(wait_until([&] {
          return connected == 1;
        }))) {
      asio::post(impl::runtime_test_access::get_io_context(), [&] {
        io_blocked.set_value();
        released.wait();
      });
      blocked.wait();

      // Queue invalidation ahead of operations that still see the old connection.
      client->async_invalidate_connection();
      expect(wait_dispatcher_barrier(dispatcher));
      expect(client->async_send({1}) == submission_result::accepted);
      expect(client->async_request({1}, [&](pqrs::unix_domain_stream::request_result completion_result) {
        auto [error, ignored_data] = split_request_result(std::move(completion_result));
        request_result.set_value(error);
      }) == submission_result::accepted);
      release_io.set_value();

      if (expect(completion.wait_for(3s) == std::future_status::ready)) {
        expect(completion.get() == asio::error::not_connected);
      }
      expect(wait_until([&] {
        return connected == 2;
      }));
      expect(client->async_send({2}) == submission_result::accepted);
      expect(wait_until([&] {
        return new_messages == 1;
      }));
      expect(old_messages.load() == 0_u);
      expect(old_requests.load() == 0_u);
    }

    client.reset();
    server.reset();

    dispatcher->terminate();
  };

  "unix_domain_stream::server_replies_and_closes_stay_on_original_session"_test = [] {
    test_expectations expect;
    using namespace pqrs::unix_domain_stream;
    using namespace std::chrono_literals;

    for (bool recreate : {false,
                          true}) {
      auto clock = std::make_shared<pqrs::dispatcher::hardware_time_source>();
      auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(clock);
      std::atomic<peer_id> connected_peer{0};
      std::atomic<session_id> connected_session{0}, closing_session{0};
      std::promise<session_context> closed;
      auto close_result = closed.get_future();
      auto other_path = server_socket_file_path.parent_path() / "other-server.sock";
      prepare_socket_file_path(server_socket_file_path);
      prepare_socket_file_path(other_path);

      const auto start_server = [&](const auto& path) {
        auto bound = std::make_shared<std::promise<void>>();
        auto listening = bound->get_future();
        auto received = std::make_shared<std::promise<server::request>>();
        auto request = received->get_future();
        auto owner = make_transport<server>({
            .dispatcher = dispatcher,
            .socket_file_path = path,
            .options = server_options({}, {.socket_path_health_check_interval = 1h}),
            .handlers = {
                .bound = [bound] {
                  bound->set_value();
                },
                .session_started = [&](const auto& context,
                                       const auto&) {
                  connected_session = context.session;
                  connected_peer = context.peer.value();
                },
                .session_ended = [&](const auto& context,
                                     const auto&) {
                  if (context.session == closing_session) {
                    closed.set_value(context);
                  }
                },
                .request_received = [received](auto request,
                                               const auto&) {
                  received->set_value(request);
                },
            },
        });
        expect(listening.wait_for(3s) == std::future_status::ready) << fatal;
        return std::pair{std::move(owner),
                         std::move(request)};
      };
      const auto connect_until = [&](const auto& path,
                                     peer_id minimum) {
        for (peer_id attempt = 0; attempt <= minimum; ++attempt) {
          connected_peer = 0;
          auto ready = std::make_shared<std::promise<void>>();
          auto connected = ready->get_future();
          auto owner = make_transport<client>({
              .dispatcher = dispatcher,
              .socket_file_path = path,
              .options = client_options({}, {.reconnect_interval = 1h}),
              .handlers = {
                  .session_started = [ready](const auto&,
                                             const auto&) {
                    ready->set_value();
                  },
              },
          });
          expect(connected.wait_for(3s) == std::future_status::ready) << fatal;
          expect(wait_until([&] {
            return connected_peer != 0;
          })) << fatal;
          if (connected_peer >= minimum) {
            return owner;
          }
        }
        expect(false) << fatal;
        return std::unique_ptr<client>{};
      };

      auto [first_server, first_request] = start_server(server_socket_file_path);
      // Leave room for the initial internal probe when reproducing this peer ID
      // on a new server. Further probes are an hour away.
      auto first_client = connect_until(server_socket_file_path,
                                        4);
      const auto stale_session = connected_session.load();
      auto first_result = std::make_shared<std::promise<request_result>>();
      auto first_completion = first_result->get_future();
      expect(first_client->async_request({1},
                                         30s, [first_result](auto result) {
                                           first_result->set_value(std::move(result));
                                         }) == submission_result::accepted);
      expect(first_request.wait_for(3s) == std::future_status::ready) << fatal;
      const auto stale_request = first_request.get();
      if (recreate) {
        first_client.reset();
        first_server.reset();
      }

      const auto& path = recreate ? server_socket_file_path : other_path;
      auto [second_server, second_request] = start_server(path);
      auto second_client = connect_until(path,
                                         stale_request.peer());
      const auto current_session = connected_session.load();
      expect(current_session != stale_session);
      auto second_result = std::make_shared<std::promise<request_result>>();
      auto second_completion = second_result->get_future();
      expect(second_client->async_request({2},
                                          30s, [second_result](auto result) {
                                            second_result->set_value(std::move(result));
                                          }) == submission_result::accepted);
      expect(second_request.wait_for(3s) == std::future_status::ready) << fatal;
      const auto current_request = second_request.get();
      expect(current_request.peer() == stale_request.peer());
      expect(current_request.id() == stale_request.id());

      // Numeric peer and request IDs match. The reply target must still reject
      // another server's live peer, or a peer destroyed with the old server.
      // Queue a stale close before the valid response, so successful completion
      // proves the replacement connection stayed usable without a timing sleep.
      second_server->async_close_peer(stale_request.peer(),
                                      stale_session);
      expect(second_server->async_respond(stale_request, {99}) == submission_result::permanent_failure);
      expect(second_completion.wait_for(0ms) == std::future_status::timeout);
      const auto copied_request = current_request;
      expect(second_server->async_respond(copied_request, {20}) == submission_result::accepted);
      expect(second_completion.wait_for(3s) == std::future_status::ready) << fatal;
      const auto result = second_completion.get();
      expect(static_cast<bool>(result)) << fatal;
      expect(**result == std::vector<uint8_t>{20});

      if (!recreate) {
        // Rejection by another server does not invalidate the original target.
        expect(first_server->async_respond(stale_request, {10}) == submission_result::accepted);
        expect(first_completion.wait_for(3s) == std::future_status::ready) << fatal;
        const auto result = first_completion.get();
        expect(static_cast<bool>(result)) << fatal;
        expect(**result == std::vector<uint8_t>{10});
      } else {
        expect(first_completion.wait_for(0ms) == std::future_status::timeout);
      }
      closing_session = current_session;
      second_server->async_close_peer(current_request.peer(),
                                      current_session);
      expect(close_result.wait_for(3s) == std::future_status::ready) << fatal;
      const auto ended = close_result.get();
      expect(ended.peer == current_request.peer());
      expect(ended.session == current_session);
      second_client.reset();
      second_server.reset();
      first_client.reset();
      first_server.reset();
      dispatcher->terminate();
    }
  };

  "unix_domain_stream::client_reply_stays_on_request_connection"_test = [] {
    test_expectations expect;
    using namespace pqrs::unix_domain_stream;
    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);
    auto options = make_options();
    prepare_socket_file_path(server_socket_file_path);

    std::promise<client::request> first_request;
    std::promise<client::request> second_request;
    auto first_handle = first_request.get_future();
    auto second_handle = second_request.get_future();
    std::promise<async_request_test_result> first_result;
    std::promise<async_request_test_result> second_result;
    auto first_completion = first_result.get_future();
    auto second_completion = second_result.get_future();
    std::unique_ptr<pqrs::unix_domain_stream::client> client;
    run_on_dispatcher(dispatcher, [&] {
      client = make_transport<pqrs::unix_domain_stream::client>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = options,
          .handlers = {
              .request_received = [&](auto request,
                                      auto buffer) {
                if (buffer->at(0) == 1) {
                  first_request.set_value(request);
                } else {
                  second_request.set_value(request);
                }
              },
          },
      });
    });

    auto request_handlers = [&](auto& server,
                                uint8_t data,
                                auto& result) {
      return pqrs::unix_domain_stream::server::handlers{
          .session_started = [server_ptr = &server, data, result_ptr = &result, &expect](const auto& context,
                                                                                         const auto&) {
            auto id = context.peer.value();
            expect((*server_ptr)->async_request(id, {data}, [result_ptr](pqrs::unix_domain_stream::request_result completion_result) {
              auto [error, response] = split_request_result(std::move(completion_result));
              result_ptr->set_value({error,
                                     response});
            }) == submission_result::accepted);
          },
      };
    };

    std::unique_ptr<pqrs::unix_domain_stream::server> first_server;
    run_on_dispatcher(dispatcher, [&] {
      first_server = make_transport<pqrs::unix_domain_stream::server>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = options,
          .handlers = request_handlers(first_server,
                                       1,
                                       first_result),
      });
    });

    auto first_ready = first_handle.wait_for(std::chrono::seconds(3)) == std::future_status::ready;
    expect(first_ready);
    if (!first_ready) {
      dispatcher->terminate();
      return;
    }
    auto stale_request = first_handle.get();
    first_server.reset();
    // Destruction suppresses the old server's pending request completion.
    expect(first_completion.wait_for(std::chrono::seconds(0)) != std::future_status::ready);

    std::unique_ptr<pqrs::unix_domain_stream::server> second_server;
    run_on_dispatcher(dispatcher, [&] {
      second_server = make_transport<pqrs::unix_domain_stream::server>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = options,
          .handlers = request_handlers(second_server,
                                       2,
                                       second_result),
      });
    });

    auto second_ready = second_handle.wait_for(std::chrono::seconds(3)) == std::future_status::ready;
    expect(second_ready);
    if (!second_ready) {
      dispatcher->terminate();
      return;
    }
    auto current_request = second_handle.get();
    expect(stale_request.id() == current_request.id());
    expect(client->async_respond(stale_request, {10}) == submission_result::permanent_failure);
    expect(client->async_respond(current_request, {20}) == submission_result::accepted);

    auto completed = second_completion.wait_for(std::chrono::seconds(3)) == std::future_status::ready;
    expect(completed);
    if (completed) {
      auto [error, response] = second_completion.get();
      expect(!error);
      expect(response && *response == std::vector<uint8_t>{20});
    }

    client.reset();
    second_server.reset();
    first_server.reset();

    dispatcher->terminate();
  };

  "unix_domain_stream::requests_expired_in_submission_queue_close_connection"_test = [] {
    test_expectations expect;
    using namespace pqrs::unix_domain_stream;
    using namespace std::chrono_literals;

    for (bool server_requests : {false,
                                 true}) {
      auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
      auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);
      prepare_socket_file_path(server_socket_file_path);

      std::atomic<peer_id> connected_peer = 0;
      std::atomic_size_t client_connections = 0;
      std::atomic_size_t late_requests = 0;
      std::promise<async_request_test_result> expired_result;
      std::promise<async_request_test_result> followup_result;
      auto expired_completion = expired_result.get_future();
      auto followup_completion = followup_result.get_future();

      auto options = make_options();
      std::unique_ptr<pqrs::unix_domain_stream::server> server;
      std::unique_ptr<pqrs::unix_domain_stream::client> client;
      run_on_dispatcher(dispatcher, [&] {
        server = make_transport<pqrs::unix_domain_stream::server>({
            .dispatcher = dispatcher,
            .socket_file_path = server_socket_file_path,
            .options = options,
            .handlers = {
                .session_started = [&](const auto& context,
                                       const auto&) {
                  auto id = context.peer.value();
                  connected_peer = id;
                },
                .request_received = [&](auto request,
                                        auto data) {
                  if (*data == std::vector<uint8_t>{1}) {
                    ++late_requests;
                  }
                  expect(server->async_respond(request,
                                               *data) == submission_result::accepted);
                },
            },
        });
      });
      run_on_dispatcher(dispatcher, [&] {
        client = make_transport<pqrs::unix_domain_stream::client>({
            .dispatcher = dispatcher,
            .socket_file_path = server_socket_file_path,
            .options = options,
            .handlers = {
                .session_started = [&](const auto&,
                                       const auto&) {
                  ++client_connections;
                },
                .request_received = [&](auto request,
                                        auto data) {
                  if (*data == std::vector<uint8_t>{1}) {
                    ++late_requests;
                  }
                  expect(client->async_respond(request,
                                               *data) == submission_result::accepted);
                },
            },
        });
      });

      if (expect(wait_until([&] {
            return connected_peer != 0 && client_connections == 1;
          }))) {
        const auto id = connected_peer.load();
        std::promise<void> io_blocked;
        std::promise<void> release_io;
        auto released = release_io.get_future();
        asio::post(impl::runtime_test_access::get_io_context(), [&] {
          io_blocked.set_value();
          released.wait();
        });
        io_blocked.get_future().wait();

        constexpr auto timeout = 25ms;
        auto complete_expired = [&](pqrs::unix_domain_stream::request_result completion_result) {
          auto [error, data] = split_request_result(std::move(completion_result));
          expired_result.set_value({error,
                                    data});
        };
        if (server_requests) {
          expect(server->async_request(id, {1},
                                       timeout,
                                       complete_expired) == submission_result::accepted);
        } else {
          expect(client->async_request({1},
                                       timeout,
                                       complete_expired) == submission_result::accepted);
        }
        std::this_thread::sleep_for(timeout + 25ms);
        release_io.set_value();

        if (expect(expired_completion.wait_for(3s) == std::future_status::ready)) {
          auto [error, data] = expired_completion.get();
          expect(error == asio::error::timed_out);
          expect(data == nullptr);
        }
        if (!expect(wait_until([&] {
              return client_connections == 2 && connected_peer != id;
            }))) {
          client.reset();
          server.reset();

          dispatcher->terminate();
          continue;
        }

        expect(server->async_request(connected_peer.load(), {42}, [&](pqrs::unix_domain_stream::request_result completion_result) {
          auto [error, data] = split_request_result(std::move(completion_result));
          followup_result.set_value({error,
                                     data});
        }) == submission_result::accepted);
        if (expect(followup_completion.wait_for(3s) == std::future_status::ready)) {
          auto [error, data] = followup_completion.get();
          expect(!error);
          expect(data && *data == std::vector<uint8_t>{42});
        }
        expect(late_requests.load() == 0_u);
      }

      client.reset();
      server.reset();

      dispatcher->terminate();
    }
  };

  "unix_domain_stream::request_reply_beats_deadline_while_dispatcher_is_busy"_test = [] {
    test_expectations expect;
    using namespace pqrs::unix_domain_stream;
    using namespace std::chrono_literals;
    for (bool server_requests : {false,
                                 true}) {
      auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
      auto server_dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);
      auto client_dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);
      auto options = make_options();
      prepare_socket_file_path(server_socket_file_path);

      std::atomic_uint64_t peer_id = 0;
      std::promise<async_request_test_result> result;
      auto completion = result.get_future();
      std::unique_ptr<pqrs::unix_domain_stream::server> server;
      run_on_dispatcher(server_dispatcher, [&] {
        server = make_transport<pqrs::unix_domain_stream::server>({
            .dispatcher = server_dispatcher,
            .socket_file_path = server_socket_file_path,
            .options = options,
            .handlers = {
                .session_started = [&](const auto& context,
                                       const auto&) {
                  auto id = context.peer.value();
                  peer_id = id;
                },
                .request_received = [&](auto request,
                                        auto payload) {
                  expect(server->async_respond(request,
                                               *payload) == submission_result::accepted);
                },
            },
        });
      });
      std::unique_ptr<pqrs::unix_domain_stream::client> client;
      run_on_dispatcher(client_dispatcher, [&] {
        client = make_transport<pqrs::unix_domain_stream::client>({
            .dispatcher = client_dispatcher,
            .socket_file_path = server_socket_file_path,
            .options = options,
            .handlers = {
                .request_received = [&](auto request,
                                        auto payload) {
                  expect(client->async_respond(request,
                                               *payload) == submission_result::accepted);
                },
            },
        });
      });

      auto connected = wait_until([&] {
        return peer_id.load() != 0;
      });
      expect(connected);
      if (!connected) {
        client.reset();
        server.reset();

        client_dispatcher->terminate();
        server_dispatcher->terminate();
        continue;
      }

      std::promise<void> blocked;
      std::promise<void> release;
      auto released = release.get_future();
      {
        test_dispatcher_client blocker(server_requests ? server_dispatcher : client_dispatcher);
        blocker.enqueue_to_dispatcher([&] {
          blocked.set_value();
          released.wait();
        });
        blocked.get_future().wait();

        constexpr auto request_timeout = 500ms;
        auto callback = [&](pqrs::unix_domain_stream::request_result completion_result) {
          auto [error, response] = split_request_result(std::move(completion_result));
          result.set_value({error,
                            response});
        };
        if (server_requests) {
          expect(server->async_request(peer_id, {42},
                                       request_timeout,
                                       callback) == submission_result::accepted);
        } else {
          expect(client->async_request({42},
                                       request_timeout,
                                       callback) == submission_result::accepted);
        }
        invoke_on_io_context([] {});
        expect(completion.wait_for(request_timeout + 100ms) == std::future_status::timeout);

        release.set_value();
      }
      auto completed = completion.wait_for(3s) == std::future_status::ready;
      expect(completed);
      if (completed) {
        auto [error, response] = completion.get();
        expect(!error);
        expect(response && *response == std::vector<uint8_t>{42});
      }
      client.reset();
      server.reset();

      client_dispatcher->terminate();
      server_dispatcher->terminate();
    }
  };

  "unix_domain_stream::remote_close_completes_requests_while_dispatcher_is_busy"_test = [] {
    test_expectations expect;
    using namespace pqrs::unix_domain_stream;
    using namespace std::chrono_literals;

    for (bool server_requests : {false,
                                 true}) {
      auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
      auto server_dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);
      auto client_dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);
      prepare_socket_file_path(server_socket_file_path);

      std::atomic<peer_id> connected_peer = 0;
      std::promise<void> received;
      auto request_received = received.get_future();
      std::promise<asio::error_code> pending_result;
      auto pending_completion = pending_result.get_future();
      std::promise<asio::error_code> later_result;
      auto later_completion = later_result.get_future();

      auto options = make_options();
      std::unique_ptr<pqrs::unix_domain_stream::server> server;
      run_on_dispatcher(server_dispatcher, [&] {
        server = make_transport<pqrs::unix_domain_stream::server>({
            .dispatcher = server_dispatcher,
            .socket_file_path = server_socket_file_path,
            .options = options,
            .handlers = {
                .session_started = [&](const auto& context,
                                       const auto&) {
                  auto id = context.peer.value();
                  connected_peer = id;
                },
                .request_received = [&](auto,
                                        auto) {
                  received.set_value();
                },
            },
        });
      });
      std::unique_ptr<pqrs::unix_domain_stream::client> client;
      run_on_dispatcher(client_dispatcher, [&] {
        client = make_transport<pqrs::unix_domain_stream::client>({
            .dispatcher = client_dispatcher,
            .socket_file_path = server_socket_file_path,
            .options = options,
            .handlers = {
                .request_received = [&](auto,
                                        auto) {
                  received.set_value();
                },
            },
        });
      });

      if (!expect(wait_until([&] {
            return connected_peer.load() != 0;
          }))) {
        continue;
      }

      std::promise<void> blocked;
      std::promise<void> release;
      auto released = release.get_future();
      {
        test_dispatcher_client blocker(server_requests ? server_dispatcher : client_dispatcher);
        blocker.enqueue_to_dispatcher([&] {
          blocked.set_value();
          released.wait();
        });
        blocked.get_future().wait();

        auto submit = [&](std::chrono::milliseconds timeout,
                          std::promise<asio::error_code>& result) {
          auto completion = [&result](pqrs::unix_domain_stream::request_result completion_result) {
            auto [error, ignored_data] = split_request_result(std::move(completion_result));
            result.set_value(error);
          };
          if (server_requests) {
            return server->async_request(connected_peer, {42},
                                         timeout,
                                         completion);
          }
          return client->async_request({42},
                                       timeout,
                                       completion);
        };
        constexpr auto request_timeout = 750ms;
        expect(submit(request_timeout,
                      pending_result) == submission_result::accepted);
        expect(request_received.wait_for(3s) == std::future_status::ready);
        if (server_requests) {
          client.reset();
        } else {
          server.reset();
        }

        expect(pending_completion.wait_for(request_timeout + 100ms) == std::future_status::timeout);
        expect(submit(3s,
                      later_result) == (server_requests ? submission_result::permanent_failure
                                                        : submission_result::retryable));
        invoke_on_io_context([] {});
        release.set_value();
      }

      if (expect(pending_completion.wait_for(3s) == std::future_status::ready)) {
        expect(pending_completion.get() == asio::error::connection_reset);
      }
      expect(later_completion.wait_for(0ms) == std::future_status::timeout);
      client.reset();
      server.reset();

      client_dispatcher->terminate();
      server_dispatcher->terminate();
    }
  };

  "unix_domain_stream::health_check_completes_while_dispatcher_is_busy"_test = [] {
    test_expectations expect;
    using namespace pqrs::unix_domain_stream;
    using namespace std::chrono_literals;
    using access = impl::server_test_access;
    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);
    prepare_socket_file_path(server_socket_file_path);
    server_options options({}, {
                                   .socket_path_health_check_interval = 1h,
                                   .socket_path_health_check_timeout = 500ms,
                               });
    std::atomic_bool bound = false;
    auto server = impl::state_test_access::make<impl::server_state>(
        dispatcher,
        server_socket_file_path,
        options,
        default_verify_peer,
        {
            .bound = [&] {
              bound = true;
            },
        });

    server->start();
    auto started = wait_until([&] {
      return bound.load();
    });
    expect(started);
    if (started) {
      std::promise<void> blocked;
      std::promise<void> release;
      auto released = release.get_future();
      server->enqueue_to_dispatcher([&] {
        access::start_socket_path_health_check(*server);
        blocked.set_value();
        released.wait();
      });
      blocked.get_future().wait();

      auto completed = wait_until([&] {
        return invoke_on_io_context([&] {
          return !access::socket_path_health_check_in_progress(*server);
        });
      });
      auto listener_open = invoke_on_io_context([&] {
        return access::acceptor_is_open(*server);
      });
      release.set_value();
      expect(completed);
      expect(listener_open);
    }
    server.reset();
  };

  "unix_domain_stream::shutdown_preserves_replacement_socket_file"_test = [] {
    test_expectations expect;
    using namespace pqrs::unix_domain_stream;
    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);
    prepare_socket_file_path(server_socket_file_path);
    auto old_path = server_socket_file_path;
    old_path += ".old";
    prepare_socket_file_path(old_path);
    std::unique_ptr<pqrs::unix_domain_stream::server> server;
    std::atomic_bool bound = false;
    run_on_dispatcher(dispatcher, [&] {
      server = make_transport<pqrs::unix_domain_stream::server>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = server_options({}, {.socket_path_health_check_interval = std::chrono::hours(1)}),
          .handlers = {.bound = [&] {
            bound = true;
          }},
      });
    });

    auto started = wait_until([&] {
      return bound.load();
    });
    expect(started);
    if (!started) {
      return;
    }

    // Preserve the original inode while a listener outside the ownership map takes over the path.
    std::filesystem::rename(server_socket_file_path,
                            old_path);
    asio::io_context io_context;
    const asio::local::stream_protocol::endpoint endpoint(server_socket_file_path);
    asio::local::stream_protocol::acceptor replacement(io_context,
                                                       endpoint);
    server.reset();

    asio::error_code error;
    asio::local::stream_protocol::socket connection(io_context);
    connection.connect(endpoint,
                       error);
    expect(!error);
    replacement.close();
    std::filesystem::remove(server_socket_file_path);
    std::filesystem::remove(old_path);
  };

  "unix_domain_stream::server_async_request"_test = [] {
    test_expectations expect;
    std::cout << "TEST_CASE(unix_domain_stream::server_async_request)" << std::endl;

    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);

    prepare_socket_file_path(server_socket_file_path);

    auto options = make_options();
    std::atomic_bool server_bound = false;
    std::atomic_bool client_connected = false;
    std::atomic<pqrs::unix_domain_stream::peer_id> connected_peer_id = 0;

    // Start the server and remember the peer id assigned to the client.
    std::unique_ptr<pqrs::unix_domain_stream::server> server;
    run_on_dispatcher(dispatcher, [&] {
      server = make_transport<pqrs::unix_domain_stream::server>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = options,
          .handlers = {
              .bound = [&] {
                server_bound = true;
              },
              .session_started = [&](const auto& context,
                                     auto&&) {
                auto peer_id = context.peer.value();
                connected_peer_id = peer_id;
              },
          },
      });
    });

    expect(wait_until([&] {
      return server_bound.load();
    }));

    std::optional<pqrs::unix_domain_stream::client::request> first_request;

    // Connect one client and make it respond to the two requests out of order.
    std::unique_ptr<pqrs::unix_domain_stream::client> client;
    run_on_dispatcher(dispatcher, [&] {
      client = make_transport<pqrs::unix_domain_stream::client>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = options,
          .handlers = {
              .session_started = [&](const auto&,
                                     auto&&) {
                client_connected = true;
              },
              .request_received = [&](auto request,
                                      auto&& buffer) {
                if (buffer->at(0) == 1) {
                  first_request = request;
                  return;
                }

                expect(client->async_respond(request,
                                             std::vector<uint8_t>{20}) == submission_result::accepted);
                expect(client->async_respond(*first_request,
                                             std::vector<uint8_t>{10}) == submission_result::accepted);
              },
          },
      });
    });
    // Delay the response to request 1 until request 2 arrives, to confirm
    // server-side responses are matched by request_id rather than completion order.

    expect(wait_until([&] {
      return client_connected.load();
    }));
    expect(wait_until([&] {
      return connected_peer_id.load() != 0_i;
    }));

    std::promise<async_request_test_result> promise1;
    std::promise<async_request_test_result> promise2;
    auto future1 = promise1.get_future();
    auto future2 = promise2.get_future();

    // Send two concurrent server-side requests to the same peer.
    expect(server->async_request(connected_peer_id,
                                 std::vector<uint8_t>{1},
                                 [&promise1](pqrs::unix_domain_stream::request_result completion_result) {
                                   auto [error_code, response] = split_request_result(std::move(completion_result));
                                   promise1.set_value({error_code,
                                                       response});
                                 }) == submission_result::accepted);
    expect(server->async_request(connected_peer_id,
                                 std::vector<uint8_t>{2},
                                 [&promise2](pqrs::unix_domain_stream::request_result completion_result) {
                                   auto [error_code, response] = split_request_result(std::move(completion_result));
                                   promise2.set_value({error_code,
                                                       response});
                                 }) == submission_result::accepted);

    // Both callbacks should complete even though the responses arrive in reverse order.
    expect(future1.wait_for(std::chrono::milliseconds(3000)) == std::future_status::ready);
    expect(future2.wait_for(std::chrono::milliseconds(3000)) == std::future_status::ready);

    auto [error_code1, response1] = future1.get();
    auto [error_code2, response2] = future2.get();

    expect(!error_code1);
    expect(!error_code2);
    expect(response1 != nullptr);
    expect(response2 != nullptr);
    // Each callback should receive the response for its own request_id.
    expect(*response1 == std::vector<uint8_t>{10});
    expect(*response2 == std::vector<uint8_t>{20});
    client.reset();
    server.reset();

    dispatcher->terminate();
  };

  "unix_domain_stream::server_async_request_ignores_response_from_other_peer"_test = [] {
    test_expectations expect;
    std::cout << "TEST_CASE(unix_domain_stream::server_async_request_ignores_response_from_other_peer)" << std::endl;

    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);

    prepare_socket_file_path(server_socket_file_path);

    auto options = make_options();
    std::atomic_bool server_bound = false;
    std::atomic_bool target_client_connected = false;
    std::atomic_bool other_client_connected = false;
    std::atomic<pqrs::unix_domain_stream::session_id> target_session{0};
    std::atomic<pqrs::unix_domain_stream::peer_id> target_peer_id = 0;
    std::atomic<pqrs::unix_domain_stream::peer_id> other_peer_id = 0;

    // Start the server and remember the two peer ids assigned to the clients.
    std::unique_ptr<pqrs::unix_domain_stream::server> server;
    run_on_dispatcher(dispatcher, [&] {
      server = make_transport<pqrs::unix_domain_stream::server>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = options,
          .handlers = {
              .bound = [&] {
                server_bound = true;
              },
              .session_started = [&](const auto& context,
                                     auto&&) {
                auto peer_id = context.peer.value();
                if (target_peer_id == 0) {
                  target_session = context.session;
                  target_peer_id = peer_id;
                } else {
                  other_peer_id = peer_id;
                }
              },
          },
      });
    });

    expect(wait_until([&] {
      return server_bound.load();
    }));

    std::atomic_size_t target_request_received_count = 0;
    std::atomic<pqrs::unix_domain_stream::request_id> target_request_id = 0;

    // The target client receives the request but intentionally does not respond.
    std::unique_ptr<pqrs::unix_domain_stream::client> target_client;
    run_on_dispatcher(dispatcher, [&] {
      target_client = make_transport<pqrs::unix_domain_stream::client>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = options,
          .handlers = {
              .session_started = [&](const auto&,
                                     auto&&) {
                target_client_connected = true;
              },
              .request_received = [&](auto request,
                                      auto&&) {
                target_request_id = request.id();
                ++target_request_received_count;
              },
          },
      });
    });

    expect(wait_until([&] {
      return target_client_connected.load();
    }));
    expect(wait_until([&] {
      return target_peer_id.load() != 0_i;
    }));

    // The other client will try to complete the target client's request_id.
    auto other_client = pqrs::unix_domain_stream::impl::state_test_access::make<pqrs::unix_domain_stream::impl::client_state>(
        dispatcher,
        server_socket_file_path,
        options.client,
        pqrs::unix_domain_stream::default_client_verify_peer,
        {
            .session_started = [&](const auto&,
                                   auto&&) {
              other_client_connected = true;
            },
        });

    other_client->start();
    expect(wait_until([&] {
      return other_client_connected.load();
    }));
    expect(wait_until([&] {
      return other_peer_id.load() != 0_i;
    }));

    std::promise<async_request_test_result> promise;
    auto future = promise.get_future();

    expect(server->async_request(target_peer_id,
                                 std::vector<uint8_t>{1},
                                 [&promise](pqrs::unix_domain_stream::request_result completion_result) {
                                   auto [error_code, response] = split_request_result(std::move(completion_result));
                                   promise.set_value({error_code,
                                                      response});
                                 }) == submission_result::accepted);

    expect(wait_until([&] {
      return target_request_received_count.load() == 1_i;
    }));

    // A response from a different peer with the same request_id must be ignored.
    invoke_on_io_context([&] {
      using pqrs::unix_domain_stream::impl::client_test_access;
      client_test_access::get_peer(*other_client)->send_response(target_request_id.load(), {99});
    });

    auto status = future.wait_for(std::chrono::milliseconds(300));
    expect(status == std::future_status::timeout);

    if (status == std::future_status::ready) {
      static_cast<void>(future.get());
    } else {
      server->async_close_peer(target_peer_id,
                               target_session);
      expect(future.wait_for(std::chrono::milliseconds(3000)) == std::future_status::ready);

      auto [error_code, response] = future.get();
      expect(error_code == asio::error::operation_aborted);
      expect(response == nullptr);
    }

    other_client.reset();
    target_client.reset();
    server.reset();

    dispatcher->terminate();
  };

  "unix_domain_stream::server_async_request_timeout"_test = [] {
    test_expectations expect;
    std::cout << "TEST_CASE(unix_domain_stream::server_async_request_timeout)" << std::endl;

    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);

    prepare_socket_file_path(server_socket_file_path);

    auto options = make_options();
    options.server.common_parameters.request_timeout = std::chrono::milliseconds(100);
    std::atomic_bool server_bound = false;
    std::atomic_bool client_connected = false;
    std::atomic_size_t client_closed_count = 0;
    std::atomic_size_t client_request_received_count = 0;
    std::atomic<pqrs::unix_domain_stream::peer_id> connected_peer_id = 0;

    // Start the server and remember the peer id assigned to the client.
    std::unique_ptr<pqrs::unix_domain_stream::server> server;
    run_on_dispatcher(dispatcher, [&] {
      server = make_transport<pqrs::unix_domain_stream::server>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = options,
          .handlers = {
              .bound = [&] {
                server_bound = true;
              },
              .session_started = [&](const auto& context,
                                     auto&&) {
                auto peer_id = context.peer.value();
                connected_peer_id = peer_id;
              },
          },
      });
    });

    expect(wait_until([&] {
      return server_bound.load();
    }));

    // Connect one client so the server has a target peer for async_request.
    std::unique_ptr<pqrs::unix_domain_stream::client> client;
    run_on_dispatcher(dispatcher, [&] {
      client = make_transport<pqrs::unix_domain_stream::client>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = options,
          .handlers = {
              .session_started = [&](const auto&,
                                     auto&&) {
                client_connected = true;
              },
              .session_ended = [&](const auto&,
                                   const auto&) {
                ++client_closed_count;
              },
              .request_received = [&](auto,
                                      auto&&) {
                ++client_request_received_count;
              },
          },
      });
    });

    expect(wait_until([&] {
      return client_connected.load();
    }));
    expect(wait_until([&] {
      return connected_peer_id.load() != 0_i;
    }));

    std::promise<async_request_test_result> promise;
    auto future = promise.get_future();

    // Send a server-side request, but do not respond from the client.
    expect(server->async_request(connected_peer_id,
                                 std::vector<uint8_t>{1},
                                 [&promise](pqrs::unix_domain_stream::request_result completion_result) {
                                   auto [error_code, response] = split_request_result(std::move(completion_result));
                                   promise.set_value({error_code,
                                                      response});
                                 }) == submission_result::accepted);

    // The callback should complete when the request timeout expires.
    expect(future.wait_for(std::chrono::milliseconds(3000)) == std::future_status::ready);

    auto [error_code, response] = future.get();
    expect(error_code == asio::error::timed_out);
    expect(response == nullptr);
    // The client still received the request before the timeout.
    expect(client_request_received_count.load() == 1_i);
    // By default, a request timeout invalidates the peer connection.
    expect(wait_until([&] {
      return client_closed_count.load() == 1_i;
    }));
    client.reset();
    server.reset();

    dispatcher->terminate();
  };

  "unix_domain_stream::server_async_request_timeout_restores_communication_after_reconnect"_test = [] {
    test_expectations expect;
    std::cout << "TEST_CASE(unix_domain_stream::server_async_request_timeout_restores_communication_after_reconnect)" << std::endl;

    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);

    prepare_socket_file_path(server_socket_file_path);

    auto parameters = test_options::make_parameters(
        {
            .write_timeout = std::chrono::milliseconds(1000),
            .max_send_queue_size = 128,
        },
        {
            .reconnect_interval = std::chrono::milliseconds(100),
        },
        {
            .bind_retry_interval = std::chrono::milliseconds(100),
            .socket_path_health_check_interval = std::chrono::milliseconds(60000),
        });
    auto options = test_options(parameters);

    std::atomic_bool server_bound = false;
    std::atomic<pqrs::unix_domain_stream::session_id> ready_session{0}, ended_session{0}, failed_session{0};
    std::atomic_bool timed_out_session{false};
    std::atomic_size_t client_connected_count = 0;
    std::atomic_size_t client_closed_count = 0;
    std::atomic_size_t client_request_received_count = 0;
    std::atomic_size_t server_received_count = 0;
    std::atomic<pqrs::unix_domain_stream::peer_id> connected_peer_id = 0;

    std::unique_ptr<pqrs::unix_domain_stream::server> server;
    run_on_dispatcher(dispatcher, [&] {
      server = make_transport<pqrs::unix_domain_stream::server>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = options,
          .handlers = {
              .bound = [&] {
                server_bound = true;
              },
              .session_started = [&](const auto& context,
                                     const auto&) {
                ready_session = context.session;
                connected_peer_id = context.peer.value();
              },
              .session_ended = [&](const auto& context,
                                   const auto& error) {
                ended_session = context.session;
                timed_out_session = error == asio::error::timed_out;
              },
              .received = [&](auto,
                              auto&& buffer) {
                server_received_count += buffer->size();
              },
          },
      });
    });

    expect(wait_until([&] {
      return server_bound.load();
    }));

    // Accept the request without responding, but keep normal user data usable.
    std::unique_ptr<pqrs::unix_domain_stream::client> client;
    run_on_dispatcher(dispatcher, [&] {
      client = make_transport<pqrs::unix_domain_stream::client>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = options,
          .handlers = {
              .session_started = [&](const auto&,
                                     auto&&) {
                ++client_connected_count;
              },
              .session_ended = [&](const auto&,
                                   const auto&) {
                ++client_closed_count;
              },
              .request_received = [&](auto,
                                      auto&&) {
                ++client_request_received_count;
              },
          },
      });
    });

    expect(wait_until([&] {
      return client_connected_count.load() == 1;
    }));
    expect(wait_until([&] {
      return connected_peer_id.load() != 0_i;
    }));

    const auto original_session = ready_session.load();
    expect(original_session != 0_u);

    std::promise<async_request_test_result> promise;
    auto future = promise.get_future();

    expect(server->async_request_with_context(connected_peer_id,
                                              std::vector<uint8_t>{1},
                                              std::chrono::milliseconds(100),
                                              [&](pqrs::unix_domain_stream::request_result completion_result,
                                                  auto context) {
                                                auto [error_code, response] = split_request_result(std::move(completion_result));
                                                failed_session = context.ended_session.value_or(0);
                                                promise.set_value({error_code,
                                                                   response});
                                              }) == submission_result::accepted);

    expect(future.wait_for(std::chrono::milliseconds(3000)) == std::future_status::ready);

    auto [error_code, response] = future.get();
    expect(error_code == asio::error::timed_out);
    expect(response == nullptr);
    expect(client_request_received_count.load() == 1_i);

    expect(wait_until([&] {
      return client_closed_count.load() == 1 && client_connected_count.load() == 2;
    }));

    expect(wait_until([&] {
      return ended_session != 0 && ready_session != original_session;
    }));
    expect(ended_session.load() == original_session);
    expect(failed_session.load() == original_session);
    expect(timed_out_session.load());

    expect(client->async_send(std::vector<uint8_t>(8,
                                                   42)) == submission_result::accepted);
    expect(wait_until([&] {
      return server_received_count.load() == 8_i;
    }));

    client.reset();
    server.reset();

    dispatcher->terminate();
  };

  "unix_domain_stream::server_async_request_timeout_closes_only_target_peer"_test = [] {
    test_expectations expect;
    std::cout << "TEST_CASE(unix_domain_stream::server_async_request_timeout_closes_only_target_peer)" << std::endl;

    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);

    prepare_socket_file_path(server_socket_file_path);

    auto options = make_options();
    std::atomic_bool server_bound = false;
    std::atomic_bool target_client_connected = false;
    std::atomic_bool other_client_connected = false;
    std::atomic_size_t target_client_closed_count = 0;
    std::atomic_size_t other_client_closed_count = 0;
    std::atomic_size_t target_request_received_count = 0;
    std::atomic_size_t server_received_count = 0;
    std::atomic<pqrs::unix_domain_stream::peer_id> target_peer_id = 0;
    std::atomic<pqrs::unix_domain_stream::peer_id> other_peer_id = 0;

    std::unique_ptr<pqrs::unix_domain_stream::server> server;
    run_on_dispatcher(dispatcher, [&] {
      server = make_transport<pqrs::unix_domain_stream::server>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = options,
          .handlers = {
              .bound = [&] {
                server_bound = true;
              },
              .session_started = [&](const auto& context,
                                     auto&&) {
                auto peer_id = context.peer.value();
                if (target_peer_id == 0) {
                  target_peer_id = peer_id;
                } else {
                  other_peer_id = peer_id;
                }
              },
              .received = [&](auto,
                              auto&& buffer) {
                server_received_count += buffer->size();
              },
          },
      });
    });

    expect(wait_until([&] {
      return server_bound.load();
    }));

    // Connect the target client and let its request time out without responding.
    std::unique_ptr<pqrs::unix_domain_stream::client> target_client;
    run_on_dispatcher(dispatcher, [&] {
      target_client = make_transport<pqrs::unix_domain_stream::client>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = options,
          .handlers = {
              .session_started = [&](const auto&,
                                     auto&&) {
                target_client_connected = true;
              },
              .session_ended = [&](const auto&,
                                   const auto&) {
                ++target_client_closed_count;
              },
              .request_received = [&](auto,
                                      auto&&) {
                ++target_request_received_count;
              },
          },
      });
    });

    expect(wait_until([&] {
      return target_client_connected.load();
    }));
    expect(wait_until([&] {
      return target_peer_id.load() != 0_i;
    }));

    // Connect another client that should not be affected by the target timeout.
    std::unique_ptr<pqrs::unix_domain_stream::client> other_client;
    run_on_dispatcher(dispatcher, [&] {
      other_client = make_transport<pqrs::unix_domain_stream::client>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = options,
          .handlers = {
              .session_started = [&](const auto&,
                                     auto&&) {
                other_client_connected = true;
              },
              .session_ended = [&](const auto&,
                                   const auto&) {
                ++other_client_closed_count;
              },
          },
      });
    });

    expect(wait_until([&] {
      return other_client_connected.load();
    }));
    expect(wait_until([&] {
      return other_peer_id.load() != 0_i;
    }));

    std::promise<async_request_test_result> promise;
    auto future = promise.get_future();

    // Send a server-side request to the target peer, but do not respond from
    // that peer so the request timeout path invalidates the connection.
    expect(server->async_request(target_peer_id,
                                 std::vector<uint8_t>{1},
                                 std::chrono::milliseconds(100),
                                 [&promise](pqrs::unix_domain_stream::request_result completion_result) {
                                   auto [error_code, response] = split_request_result(std::move(completion_result));
                                   promise.set_value({error_code,
                                                      response});
                                 }) == submission_result::accepted);

    expect(future.wait_for(std::chrono::milliseconds(3000)) == std::future_status::ready);

    auto [error_code, response] = future.get();
    expect(error_code == asio::error::timed_out);
    expect(response == nullptr);
    expect(target_request_received_count.load() == 1_i);
    // The timed-out target peer should close, while the other peer remains usable.
    expect(wait_until([&] {
      return target_client_closed_count.load() == 1_i;
    }));
    expect(other_client_closed_count.load() == 0_i);

    expect(other_client->async_send(std::vector<uint8_t>(8,
                                                         42)) == submission_result::accepted);
    expect(wait_until([&] {
      return server_received_count.load() == 8_i;
    }));

    other_client.reset();
    target_client.reset();
    server.reset();

    dispatcher->terminate();
  };

  "unix_domain_stream::server_async_request_timeout_completes_same_peer_pending_requests"_test = [] {
    test_expectations expect;
    std::cout << "TEST_CASE(unix_domain_stream::server_async_request_timeout_completes_same_peer_pending_requests)" << std::endl;

    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);

    prepare_socket_file_path(server_socket_file_path);

    auto options = make_options();
    std::atomic_bool server_bound = false;
    std::atomic_bool client_connected = false;
    std::atomic_size_t client_request_received_count = 0;
    std::atomic<pqrs::unix_domain_stream::peer_id> connected_peer_id = 0;

    // Start the server and remember the peer id assigned to the client.
    std::unique_ptr<pqrs::unix_domain_stream::server> server;
    run_on_dispatcher(dispatcher, [&] {
      server = make_transport<pqrs::unix_domain_stream::server>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = options,
          .handlers = {
              .bound = [&] {
                server_bound = true;
              },
              .session_started = [&](const auto& context,
                                     auto&&) {
                auto peer_id = context.peer.value();
                connected_peer_id = peer_id;
              },
          },
      });
    });

    expect(wait_until([&] {
      return server_bound.load();
    }));

    // Connect one client that receives requests without responding to them.
    std::unique_ptr<pqrs::unix_domain_stream::client> client;
    run_on_dispatcher(dispatcher, [&] {
      client = make_transport<pqrs::unix_domain_stream::client>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = options,
          .handlers = {
              .session_started = [&](const auto&,
                                     auto&&) {
                client_connected = true;
              },
              .request_received = [&](auto,
                                      auto&&) {
                ++client_request_received_count;
              },
          },
      });
    });

    expect(wait_until([&] {
      return client_connected.load();
    }));
    expect(wait_until([&] {
      return connected_peer_id.load() != 0_i;
    }));

    std::promise<async_request_test_result> promise1;
    std::promise<async_request_test_result> promise2;
    auto future1 = promise1.get_future();
    auto future2 = promise2.get_future();

    // Send two pending requests to the same peer. The first request times out
    // quickly and invalidates the peer before the second request timeout expires.
    expect(server->async_request(connected_peer_id,
                                 std::vector<uint8_t>{1},
                                 std::chrono::milliseconds(100),
                                 [&promise1](pqrs::unix_domain_stream::request_result completion_result) {
                                   auto [error_code, response] = split_request_result(std::move(completion_result));
                                   promise1.set_value({error_code,
                                                       response});
                                 }) == submission_result::accepted);
    expect(server->async_request(connected_peer_id,
                                 std::vector<uint8_t>{2},
                                 std::chrono::milliseconds(5000),
                                 [&promise2](pqrs::unix_domain_stream::request_result completion_result) {
                                   auto [error_code, response] = split_request_result(std::move(completion_result));
                                   promise2.set_value({error_code,
                                                       response});
                                 }) == submission_result::accepted);

    expect(wait_until([&] {
      return client_request_received_count.load() == 2_i;
    }));
    expect(future1.wait_for(std::chrono::milliseconds(3000)) == std::future_status::ready);
    expect(future2.wait_for(std::chrono::milliseconds(3000)) == std::future_status::ready);

    auto [error_code1, response1] = future1.get();
    auto [error_code2, response2] = future2.get();

    // The timed-out request keeps its timeout error, and the remaining request
    // completes because the peer was closed by the invalidation.
    expect(error_code1 == asio::error::timed_out);
    expect(response1 == nullptr);
    expect(error_code2 == asio::error::operation_aborted);
    expect(response2 == nullptr);

    client.reset();
    server.reset();

    dispatcher->terminate();
  };

  "unix_domain_stream::server_shutdown_discards_pending_peer_ready"_test = [] {
    test_expectations expect;
    std::cout << "TEST_CASE(unix_domain_stream::server_shutdown_discards_pending_peer_ready)" << std::endl;

    // Shutdown must discard an already queued peer-ready notification.

    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);
    prepare_socket_file_path(server_socket_file_path);
    std::atomic_size_t verification_count = 0;
    std::atomic_size_t bound_count = 0;
    std::atomic_size_t connected_count = 0;
    auto server = pqrs::unix_domain_stream::impl::state_test_access::make<pqrs::unix_domain_stream::impl::server_state>(
        dispatcher,
        server_socket_file_path,
        make_options().server,
        [&](const auto&) {
          ++verification_count;
          return true;
        },
        {
            .bound = [&] {
              ++bound_count;
            },
            .session_started = [&](const auto&,
                                   const auto&) {
              ++connected_count;
            },
        });

    server->start();
    expect(wait_until([&] {
      return bound_count.load() == 1;
    }));

    // Hold the dispatcher while a real connection queues its ready signal.
    std::promise<void> first_started;
    std::promise<void> first_release;
    auto first_release_future = first_release.get_future().share();
    std::promise<void> ready_deadline_passed;
    std::promise<void> second_started;
    std::promise<void> second_release;
    auto second_release_future = second_release.get_future().share();
    asio::io_context io_ctx;
    asio::local::stream_protocol::socket socket(io_ctx);
    {
      test_dispatcher_client blocker(dispatcher);
      blocker.enqueue_to_dispatcher([&] {
        first_started.set_value();
        first_release_future.wait();
      });
      first_started.get_future().wait();
      socket.connect(asio::local::stream_protocol::endpoint(server_socket_file_path));
      std::weak_ptr<pqrs::unix_domain_stream::impl::peer> weak_peer;
      expect(wait_until([&] {
        std::promise<std::weak_ptr<pqrs::unix_domain_stream::impl::peer>> result;
        asio::post(pqrs::unix_domain_stream::impl::runtime_test_access::get_io_context(), [&] {
          result.set_value(pqrs::unix_domain_stream::impl::server_test_access::get_first_peer(*server));
        });
        weak_peer = result.get_future().get();
        return !weak_peer.expired();
      }));
      // Allow the peer's 100 ms ready deadline to run on the I/O thread.
      asio::post(pqrs::unix_domain_stream::impl::runtime_test_access::get_io_context(), [&] {
        auto timer = std::make_shared<asio::steady_timer>(pqrs::unix_domain_stream::impl::runtime_test_access::get_io_context());
        timer->expires_after(std::chrono::milliseconds(200));
        timer->async_wait([timer, &ready_deadline_passed](const auto&) {
          ready_deadline_passed.set_value();
        });
      });
      ready_deadline_passed.get_future().wait();

      // ready first queues the server callback behind shutdown and this second
      // blocker. Wait for peer destruction before letting that callback run.
      blocker.enqueue_to_dispatcher([&] {
        server.reset();
      });
      blocker.enqueue_to_dispatcher([&] {
        second_started.set_value();
        second_release_future.wait();
      });
      first_release.set_value();
      second_started.get_future().wait();
      expect(wait_until([&] {
        return weak_peer.expired();
      }));
      second_release.set_value();
    }

    // No verification or connection notification may survive.
    expect(verification_count.load() == 0);
    expect(connected_count.load() == 0);

    socket.close();

    server.reset();

    dispatcher->terminate();
  };

  "unix_domain_stream::server_local_close_cleans_up_before_peer_notification"_test = [] {
    test_expectations expect;
    std::cout << "TEST_CASE(unix_domain_stream::server_local_close_cleans_up_before_peer_notification)" << std::endl;

    // Both explicit close and request timeout must clean up even when the
    // dispatcher cannot deliver the peer's closed signal before destruction.
    for (bool request_timeout : {false,
                                 true}) {
      // Start the server and connect a raw socket that leaves requests unanswered.
      auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
      auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);
      prepare_socket_file_path(server_socket_file_path);
      std::promise<void> bound;
      std::promise<pqrs::unix_domain_stream::session_context> connected;
      std::atomic_size_t closed_count = 0;
      pqrs::unix_domain_stream::peer_id id{0};
      auto server = pqrs::unix_domain_stream::impl::state_test_access::make<pqrs::unix_domain_stream::impl::server_state>(
          dispatcher,
          server_socket_file_path,
          make_options().server,
          pqrs::unix_domain_stream::default_verify_peer,
          {
              .bound = [&] {
                bound.set_value();
              },
              .session_started = [&](const auto& context,
                                     const auto&) {
                connected.set_value(context);
              },
              .session_ended = [&](const auto& context,
                                   const auto&) {
                auto closed_id = context.peer.value();
                expect(closed_id == id);
                expect(dispatcher->dispatcher_thread());
                ++closed_count;
              },
          });

      server->start();
      expect(bound.get_future().wait_for(std::chrono::seconds(3)) == std::future_status::ready);

      asio::io_context io_ctx;
      asio::local::stream_protocol::socket socket(io_ctx);
      socket.connect(asio::local::stream_protocol::endpoint(server_socket_file_path));
      const auto context = connected.get_future().get();
      id = context.peer.value();

      // Observe peer destruction without extending its lifetime.
      std::promise<std::weak_ptr<pqrs::unix_domain_stream::impl::peer>> peer_promise;
      asio::post(pqrs::unix_domain_stream::impl::runtime_test_access::get_io_context(), [&] {
        peer_promise.set_value(pqrs::unix_domain_stream::impl::server_test_access::get_peer(*server,
                                                                                            id));
      });
      auto weak_peer = peer_promise.get_future().get();

      // Hold dispatcher callbacks so the I/O thread can destroy the peer first.
      std::promise<void> started;
      std::promise<void> release;
      auto release_future = release.get_future().share();
      std::promise<asio::error_code> request_result;
      {
        test_dispatcher_client blocker(dispatcher);
        blocker.enqueue_to_dispatcher([&] {
          started.set_value();
          release_future.wait();
        });
        started.get_future().wait();

        // Trigger either local close path, then resume the dispatcher only after
        // the peer has released its last shared owner.
        if (request_timeout) {
          expect(server->async_request(id, {1},
                                       std::chrono::milliseconds(100),
                                       [&](pqrs::unix_domain_stream::request_result completion_result) {
                                         auto [error_code, ignored_data] = split_request_result(std::move(completion_result));
                                         request_result.set_value(error_code);
                                       }) == submission_result::accepted);
        } else {
          server->async_close_peer(id,
                                   context.session);
        }
        expect(wait_until([&] {
          return weak_peer.expired();
        }));
        release.set_value();
      }

      // The server must still deliver peer_closed and remove the exposed ID.
      expect(wait_until([&] {
        return closed_count.load() == 1;
      }));
      if (request_timeout) {
        expect(request_result.get_future().get() == asio::error::timed_out);
      }
      std::promise<bool> exposed;
      server->enqueue_to_dispatcher([&] {
        exposed.set_value(pqrs::unix_domain_stream::impl::server_test_access::has_exposed_peer(*server,
                                                                                               id));
      });
      expect(!exposed.get_future().get());
      // Closing the same ID again and shutting down must not notify twice.
      server->async_close_peer(id,
                               context.session);
      socket.close();

      server.reset();
      expect(closed_count.load() == 1);

      dispatcher->terminate();
    }
  };

  "unix_domain_stream::server_peer_closed_follows_socket_close"_test = [] {
    test_expectations expect;
    std::cout << "TEST_CASE(unix_domain_stream::server_peer_closed_follows_socket_close)" << std::endl;

    // Connect a raw socket so peer_closed can verify EOF at notification time.
    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);
    prepare_socket_file_path(server_socket_file_path);
    std::promise<void> bound;
    std::promise<pqrs::unix_domain_stream::peer_id> connected;
    std::atomic_size_t closed_count = 0;
    asio::io_context io_ctx;
    asio::local::stream_protocol::socket socket(io_ctx);
    pqrs::unix_domain_stream::peer_id id{0};
    auto server = pqrs::unix_domain_stream::impl::state_test_access::make<pqrs::unix_domain_stream::impl::server_state>(
        dispatcher,
        server_socket_file_path,
        make_options().server,
        pqrs::unix_domain_stream::default_verify_peer,
        {
            .bound = [&] {
              bound.set_value();
            },
            .session_started = [&](const auto& context,
                                   const auto&) {
              auto id = context.peer.value();
              connected.set_value(id);
            },
            .session_ended = [&](const auto& context,
                                 const auto&) {
              auto closed_id = context.peer.value();
              expect(closed_id == id);
              expect(dispatcher->dispatcher_thread());
              std::array<uint8_t, 1024> buffer;
              asio::error_code error_code;
              // Drain any heartbeat frames; an open socket would return would_block.
              while (socket.read_some(asio::buffer(buffer),
                                      error_code) > 0) {
              }
              expect(error_code == asio::error::eof);
              ++closed_count;
            },
        });

    server->start();
    expect(bound.get_future().wait_for(std::chrono::seconds(3)) == std::future_status::ready);

    socket.connect(asio::local::stream_protocol::endpoint(server_socket_file_path));
    socket.non_blocking(true);
    id = connected.get_future().get();

    // Pause the I/O thread after close_peer queues async_close, but before
    // async_close can run. The dispatcher must not report peer_closed yet.
    std::promise<void> close_queued;
    std::promise<void> release;
    auto release_future = release.get_future().share();
    asio::post(pqrs::unix_domain_stream::impl::runtime_test_access::get_io_context(), [&] {
      pqrs::unix_domain_stream::impl::server_test_access::close_peer(*server,
                                                                     id);
      close_queued.set_value();
      release_future.wait();
    });
    close_queued.get_future().wait();
    expect(wait_dispatcher_barrier(dispatcher));
    expect(closed_count.load() == 0);

    // Resume socket closure and check that exactly one notification follows.
    release.set_value();
    expect(wait_until([&] {
      return closed_count.load() == 1;
    }));

    server.reset();
    socket.close();
    expect(closed_count.load() == 1);

    dispatcher->terminate();
  };

  "unix_domain_stream::server_async_request_close_peer"_test = [] {
    test_expectations expect;
    std::cout << "TEST_CASE(unix_domain_stream::server_async_request_close_peer)" << std::endl;

    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);

    prepare_socket_file_path(server_socket_file_path);

    auto options = make_options();
    std::atomic_bool server_bound = false;
    std::atomic_bool client_connected = false;
    std::atomic_size_t client_request_received_count = 0;
    std::atomic<pqrs::unix_domain_stream::session_id> connected_session{0};
    std::atomic<pqrs::unix_domain_stream::peer_id> connected_peer_id = 0;

    // Start the server and remember the peer id assigned to the client.
    std::unique_ptr<pqrs::unix_domain_stream::server> server;
    run_on_dispatcher(dispatcher, [&] {
      server = make_transport<pqrs::unix_domain_stream::server>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = options,
          .handlers = {
              .bound = [&] {
                server_bound = true;
              },
              .session_started = [&](const auto& context,
                                     auto&&) {
                auto peer_id = context.peer.value();
                connected_session = context.session;
                connected_peer_id = peer_id;
              },
          },
      });
    });

    expect(wait_until([&] {
      return server_bound.load();
    }));

    // Connect one client so the server has a target peer for async_request.
    std::unique_ptr<pqrs::unix_domain_stream::client> client;
    run_on_dispatcher(dispatcher, [&] {
      client = make_transport<pqrs::unix_domain_stream::client>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = options,
          .handlers = {
              .session_started = [&](const auto&,
                                     auto&&) {
                client_connected = true;
              },
              .request_received = [&](auto,
                                      auto&&) {
                ++client_request_received_count;
              },
          },
      });
    });

    expect(wait_until([&] {
      return client_connected.load();
    }));
    expect(wait_until([&] {
      return connected_peer_id.load() != 0_i;
    }));

    std::promise<async_request_test_result> promise;
    auto future = promise.get_future();

    // Send a server-side request and leave it pending.
    expect(server->async_request(connected_peer_id,
                                 std::vector<uint8_t>{1},
                                 [&promise](pqrs::unix_domain_stream::request_result completion_result) {
                                   auto [error_code, response] = split_request_result(std::move(completion_result));
                                   promise.set_value({error_code,
                                                      response});
                                 }) == submission_result::accepted);

    // Closing the peer locally after the request is pending should complete it.
    expect(wait_until([&] {
      return client_request_received_count.load() == 1_i;
    }));
    server->async_close_peer(connected_peer_id,
                             connected_session);

    // The callback should report the local close as operation_aborted.
    expect(future.wait_for(std::chrono::milliseconds(3000)) == std::future_status::ready);

    auto [error_code, response] = future.get();
    expect(error_code == asio::error::operation_aborted);
    expect(response == nullptr);
    client.reset();
    server.reset();

    dispatcher->terminate();
  };

  "unix_domain_stream::server_async_request_peer_closed"_test = [] {
    test_expectations expect;
    std::cout << "TEST_CASE(unix_domain_stream::server_async_request_peer_closed)" << std::endl;

    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);

    prepare_socket_file_path(server_socket_file_path);

    auto options = make_options();
    std::atomic_bool server_bound = false;
    std::atomic_bool client_connected = false;
    std::atomic_size_t client_request_received_count = 0;
    std::atomic<pqrs::unix_domain_stream::peer_id> connected_peer_id = 0;

    // Start the server and remember the peer id assigned to the client.
    std::unique_ptr<pqrs::unix_domain_stream::server> server;
    run_on_dispatcher(dispatcher, [&] {
      server = make_transport<pqrs::unix_domain_stream::server>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = options,
          .handlers = {
              .bound = [&] {
                server_bound = true;
              },
              .session_started = [&](const auto& context,
                                     auto&&) {
                auto peer_id = context.peer.value();
                connected_peer_id = peer_id;
              },
          },
      });
    });

    expect(wait_until([&] {
      return server_bound.load();
    }));

    // Connect one client and count server-side requests that reach it.
    std::unique_ptr<pqrs::unix_domain_stream::client> client;
    run_on_dispatcher(dispatcher, [&] {
      client = make_transport<pqrs::unix_domain_stream::client>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = options,
          .handlers = {
              .session_started = [&](const auto&,
                                     auto&&) {
                client_connected = true;
              },
              .request_received = [&](auto,
                                      auto&&) {
                ++client_request_received_count;
              },
          },
      });
    });

    expect(wait_until([&] {
      return client_connected.load();
    }));
    expect(wait_until([&] {
      return connected_peer_id.load() != 0_i;
    }));

    std::promise<async_request_test_result> promise;
    auto future = promise.get_future();

    // Send a server-side request and leave it pending on the client.
    expect(server->async_request(connected_peer_id,
                                 std::vector<uint8_t>{1},
                                 [&promise](pqrs::unix_domain_stream::request_result completion_result) {
                                   auto [error_code, response] = split_request_result(std::move(completion_result));
                                   promise.set_value({error_code,
                                                      response});
                                 }) == submission_result::accepted);

    // Close the remote peer after it has received the request but before it responds.
    expect(wait_until([&] {
      return client_request_received_count.load() == 1_i;
    }));
    client.reset();

    // The callback should report the remote close as connection_reset.
    expect(future.wait_for(std::chrono::milliseconds(3000)) == std::future_status::ready);

    auto [error_code, response] = future.get();
    expect(error_code == asio::error::connection_reset);
    expect(response == nullptr);
    server.reset();

    dispatcher->terminate();
  };

  "unix_domain_stream::server_async_request_not_connected"_test = [] {
    test_expectations expect;
    std::cout << "TEST_CASE(unix_domain_stream::server_async_request_not_connected)" << std::endl;

    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);

    prepare_socket_file_path(server_socket_file_path);

    auto options = make_options();

    auto server = make_transport<pqrs::unix_domain_stream::server>({
        .dispatcher = dispatcher,
        .socket_file_path = server_socket_file_path,
        .options = options,
    });

    expect(server->async_request(1,
                                 std::vector<uint8_t>{1}, [&expect](pqrs::unix_domain_stream::request_result) {
                                   expect(false) << "a rejected request must not invoke its completion";
                                 }) == submission_result::permanent_failure);

    server.reset();

    dispatcher->terminate();
  };

  "unix_domain_stream::client_reconnect_interval"_test = [] {
    test_expectations expect;
    std::cout << "TEST_CASE(unix_domain_stream::client_reconnect_interval)" << std::endl;

    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);

    prepare_socket_file_path(server_socket_file_path);

    auto options = test_options(test_options::make_parameters(
        {},
        {
            .reconnect_interval = std::chrono::milliseconds(100),
        },
        {
            .bind_retry_interval = std::chrono::milliseconds(100),
        }));

    std::atomic_size_t connect_failed_count = 0;
    std::unique_ptr<pqrs::unix_domain_stream::client> client;
    run_on_dispatcher(dispatcher, [&] {
      client = make_transport<pqrs::unix_domain_stream::client>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = options,
          .handlers = {
              .connect_failed = [&](auto&& error_code) {
                expect(static_cast<bool>(error_code));
                ++connect_failed_count;
              },
          },
      });
    });

    expect(wait_until([&] {
      return connect_failed_count.load() >= 3_i;
    },
                      std::chrono::milliseconds(1000)));

    // A missing server should retry at reconnect_interval pace, not spin in a
    // tight connect_failed loop.
    std::this_thread::sleep_for(std::chrono::milliseconds(250));
    expect(wait_dispatcher_barrier(dispatcher));
    expect(connect_failed_count.load() <= 8_i);

    client.reset();

    dispatcher->terminate();
  };

  "unix_domain_stream::client_reconnect_zero_interval"_test = [] {
    test_expectations expect;
    std::cout << "TEST_CASE(unix_domain_stream::client_reconnect_zero_interval)" << std::endl;

    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);

    prepare_socket_file_path(server_socket_file_path);

    auto options = test_options(test_options::make_parameters(
        {},
        {
            .reconnect_interval = std::chrono::milliseconds(0),
        },
        {
            .bind_retry_interval = std::chrono::milliseconds(100),
        }));

    std::atomic_size_t connect_failed_count = 0;
    std::unique_ptr<pqrs::unix_domain_stream::client> client;
    run_on_dispatcher(dispatcher, [&] {
      client = make_transport<pqrs::unix_domain_stream::client>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = options,
          .handlers = {
              .connect_failed = [&](auto&& error_code) {
                expect(static_cast<bool>(error_code));
                ++connect_failed_count;
              },
          },
      });
    });

    std::this_thread::sleep_for(std::chrono::milliseconds(250));
    expect(wait_dispatcher_barrier(dispatcher));
    expect(connect_failed_count.load() > 0_i);
    expect(connect_failed_count.load() <= 5_i);

    client.reset();

    dispatcher->terminate();
  };

  "unix_domain_stream::client_reconnect"_test = [] {
    test_expectations expect;
    std::cout << "TEST_CASE(unix_domain_stream::client_reconnect)" << std::endl;

    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);

    prepare_socket_file_path(server_socket_file_path);

    auto options = make_options();

    std::atomic<size_t> connected_count = 0;
    std::atomic<size_t> connect_failed_count = 0;

    // Start the client before the server so the first connect attempt fails.
    std::unique_ptr<pqrs::unix_domain_stream::client> client;
    run_on_dispatcher(dispatcher, [&] {
      client = make_transport<pqrs::unix_domain_stream::client>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = options,
          .handlers = {
              .session_started = [&](const auto&,
                                     auto&&) {
                ++connected_count;
              },
              .connect_failed = [&](auto&&) {
                ++connect_failed_count;
              },
          },
      });
    });

    expect(wait_until([&] {
      return connect_failed_count.load() >= 1_i;
    }));
    expect(connected_count.load() == 0_i);

    // After the server appears, the reconnect timer should establish exactly one connection.
    std::atomic_bool server_bound = false;
    std::unique_ptr<pqrs::unix_domain_stream::server> server;
    run_on_dispatcher(dispatcher, [&] {
      server = make_transport<pqrs::unix_domain_stream::server>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = options,
          .handlers = {
              .bound = [&] {
                server_bound = true;
              },
          },
      });
    });

    expect(wait_until([&] {
      return server_bound.load();
    }));

    expect(wait_until([&] {
      return connected_count.load() == 1_i;
    }));
    expect(connected_count.load() == 1_i);
    client.reset();
    server.reset();

    dispatcher->terminate();
  };

  "unix_domain_stream::client_invalidate_connection"_test = [] {
    test_expectations expect;
    std::cout << "TEST_CASE(unix_domain_stream::client_invalidate_connection)" << std::endl;

    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);

    prepare_socket_file_path(server_socket_file_path);

    auto options = make_options();

    std::atomic_bool server_bound = false;
    std::atomic<size_t> client_connected_count = 0;
    std::atomic<size_t> client_received_count = 0;

    // Echo data so the test can verify that the second connection is usable.
    std::unique_ptr<pqrs::unix_domain_stream::server> server;
    run_on_dispatcher(dispatcher, [&] {
      server = make_transport<pqrs::unix_domain_stream::server>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = options,
          .handlers = {
              .bound = [&] {
                server_bound = true;
              },
              .received = [&](auto peer_id,
                              auto&& buffer) {
                expect(server->async_send(peer_id,
                                          *buffer) == submission_result::accepted);
              },
          },
      });
    });

    expect(wait_until([&] {
      return server_bound.load();
    }));

    std::unique_ptr<pqrs::unix_domain_stream::client> client;
    run_on_dispatcher(dispatcher, [&] {
      client = make_transport<pqrs::unix_domain_stream::client>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = options,
          .handlers = {
              .session_started = [&](const auto&,
                                     auto&&) {
                ++client_connected_count;
              },
              .received = [&](auto&& buffer) {
                client_received_count += buffer->size();
              },
          },
      });
    });

    expect(wait_until([&] {
      return client_connected_count.load() == 1_i;
    }));

    // Drop the current peer and let the normal reconnect path establish a new one.
    client->async_invalidate_connection();

    expect(wait_until([&] {
      return client_connected_count.load() >= 2_i;
    }));

    expect(client->async_send(std::vector<uint8_t>(8,
                                                   42)) == submission_result::accepted);

    expect(wait_until([&] {
      return client_received_count.load() == 8_i;
    }));
    expect(client_connected_count.load() >= 2_i);
    expect(client_received_count.load() == 8_i);
    client.reset();
    server.reset();

    dispatcher->terminate();
  };

  "unix_domain_stream::client_invalidate_connection_before_server_start"_test = [] {
    test_expectations expect;
    std::cout << "TEST_CASE(unix_domain_stream::client_invalidate_connection_before_server_start)" << std::endl;

    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);

    prepare_socket_file_path(server_socket_file_path);

    auto options = make_options();

    std::atomic<size_t> connected_count = 0;
    std::atomic<size_t> connect_failed_count = 0;

    std::unique_ptr<pqrs::unix_domain_stream::client> client;
    run_on_dispatcher(dispatcher, [&] {
      client = make_transport<pqrs::unix_domain_stream::client>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = options,
          .handlers = {
              .session_started = [&](const auto&,
                                     auto&&) {
                ++connected_count;
              },
              .connect_failed = [&](auto&&) {
                ++connect_failed_count;
              },
          },
      });
    });

    expect(wait_until([&] {
      return connect_failed_count.load() >= 1_i;
    }));

    // Invalidate while the client is in the reconnect loop before any server exists.
    // The stale connect attempt must not be reused after the server starts.
    client->async_invalidate_connection();
    client->async_invalidate_connection();

    std::atomic_bool server_bound = false;
    std::unique_ptr<pqrs::unix_domain_stream::server> server;
    run_on_dispatcher(dispatcher, [&] {
      server = make_transport<pqrs::unix_domain_stream::server>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = options,
          .handlers = {
              .bound = [&] {
                server_bound = true;
              },
          },
      });
    });

    expect(wait_until([&] {
      return server_bound.load();
    }));

    expect(wait_until([&] {
      return connected_count.load() == 1_i;
    }));

    // Give any duplicate reconnect timer a chance to run.
    std::this_thread::sleep_for(std::chrono::milliseconds(300));
    expect(wait_dispatcher_barrier(dispatcher));
    expect(connected_count.load() == 1_i);
    client.reset();
    server.reset();

    dispatcher->terminate();
  };

  "unix_domain_stream::oversized_submissions_leave_the_connection_open"_test = [] {
    test_expectations expect;
    using namespace pqrs::unix_domain_stream;
    using namespace std::chrono_literals;

    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);
    prepare_socket_file_path(server_socket_file_path);

    const common_options::parameters limits{.max_message_size = 8};
    const std::vector<uint8_t> oversized(9,
                                         1);
    const std::vector<uint8_t> at_limit(8,
                                        2);
    std::atomic<peer_id> connected_peer = 0;
    std::atomic_size_t client_connections = 0;
    std::atomic_size_t server_connections = 0;
    std::atomic_size_t rejected_completions = 0;
    std::promise<async_request_test_result> client_result;
    std::promise<async_request_test_result> server_result;
    auto client_completion = client_result.get_future();
    auto server_completion = server_result.get_future();

    std::unique_ptr<pqrs::unix_domain_stream::server> server;
    std::unique_ptr<pqrs::unix_domain_stream::client> client;
    run_on_dispatcher(dispatcher, [&] {
      server = make_transport<pqrs::unix_domain_stream::server>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = server_options(limits),
          .handlers = {
              .session_started = [&](const auto& context,
                                     const auto&) {
                auto id = context.peer.value();
                connected_peer = id;
                ++server_connections;
              },
              .request_received = [&](auto request,
                                      auto data) {
                expect(server->async_respond(request,
                                             oversized) == submission_result::permanent_failure);
                expect(server->async_respond(request,
                                             *data) == submission_result::accepted);
              },
          },
      });
    });
    run_on_dispatcher(dispatcher, [&] {
      client = make_transport<pqrs::unix_domain_stream::client>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = client_options(limits),
          .handlers = {
              .session_started = [&](const auto&,
                                     const auto&) {
                ++client_connections;
              },
              .request_received = [&](auto request,
                                      auto data) {
                expect(client->async_respond(request,
                                             oversized) == submission_result::permanent_failure);
                expect(client->async_respond(request,
                                             *data) == submission_result::accepted);
              },
          },
      });
    });

    if (expect(wait_until([&] {
          return connected_peer != 0 && client_connections == 1;
        }))) {
      const auto id = connected_peer.load();
      auto rejected = [&](pqrs::unix_domain_stream::request_result) {
        ++rejected_completions;
      };
      expect(client->async_send(oversized) == submission_result::permanent_failure);
      expect(server->async_send(id,
                                oversized) == submission_result::permanent_failure);
      expect(client->async_request(oversized,
                                   rejected) == submission_result::permanent_failure);
      expect(server->async_request(id,
                                   oversized,
                                   rejected) == submission_result::permanent_failure);

      expect(client->async_request(at_limit, [&](pqrs::unix_domain_stream::request_result completion_result) {
        auto [error, data] = split_request_result(std::move(completion_result));
        client_result.set_value({error,
                                 data});
      }) == submission_result::accepted);
      expect(server->async_request(id,
                                   at_limit, [&](pqrs::unix_domain_stream::request_result completion_result) {
                                     auto [error, data] = split_request_result(std::move(completion_result));
                                     server_result.set_value({error,
                                                              data});
                                   }) == submission_result::accepted);
      for (auto* completion : {&client_completion,
                               &server_completion}) {
        if (expect(completion->wait_for(3s) == std::future_status::ready)) {
          auto [error, data] = completion->get();
          expect(!error);
          expect(data && *data == at_limit);
        }
      }
      expect(rejected_completions.load() == 0_u);
      expect(client_connections.load() == 1_u);
      expect(server_connections.load() == 1_u);
      expect(connected_peer.load() == id);
    }

    client.reset();
    server.reset();

    dispatcher->terminate();
  };

  "unix_domain_stream::message_limit_handles_zero_and_size_max"_test = [] {
    test_expectations expect;
    using namespace pqrs::unix_domain_stream;
    using namespace std::chrono_literals;

    for (const auto limit : {size_t{0},
                             std::numeric_limits<size_t>::max()}) {
      auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
      auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);
      prepare_socket_file_path(server_socket_file_path);
      const common_options::parameters common{.max_message_size = limit};
      const auto payload = limit == 0 ? std::vector<uint8_t>{} : std::vector<uint8_t>(16,
                                                                                      42);
      std::promise<std::vector<uint8_t>> received;
      auto message = received.get_future();
      std::promise<async_request_test_result> result;
      auto completion = result.get_future();

      std::unique_ptr<pqrs::unix_domain_stream::server> server;
      run_on_dispatcher(dispatcher, [&] {
        server = make_transport<pqrs::unix_domain_stream::server>({
            .dispatcher = dispatcher,
            .socket_file_path = server_socket_file_path,
            .options = server_options(common),
            .handlers = {
                .received = [&](auto,
                                auto data) {
                  received.set_value(*data);
                },
                .request_received = [&](auto request,
                                        auto data) {
                  expect(server->async_respond(request,
                                               *data) == submission_result::accepted);
                },
            },
        });
      });

      std::unique_ptr<pqrs::unix_domain_stream::client> client;
      std::atomic_bool connected = false;
      run_on_dispatcher(dispatcher, [&] {
        client = make_transport<pqrs::unix_domain_stream::client>({
            .dispatcher = dispatcher,
            .socket_file_path = server_socket_file_path,
            .options = client_options(common),
            .handlers = {
                .session_started = [&](const auto&,
                                       const auto&) {
                  connected = true;
                },
            },
        });
      });

      if (!expect(wait_until([&] {
            return connected.load();
          }))) {
        client.reset();
        server.reset();

        dispatcher->terminate();
        continue;
      }
      expect(client->async_send(payload) == submission_result::accepted);
      expect(client->async_request(payload, [&](pqrs::unix_domain_stream::request_result completion_result) {
        auto [error, response] = split_request_result(std::move(completion_result));
        result.set_value({error,
                          response});
      }) == submission_result::accepted);

      if (expect(message.wait_for(3s) == std::future_status::ready)) {
        expect(message.get() == payload);
      }
      if (expect(completion.wait_for(3s) == std::future_status::ready)) {
        auto [error, response] = completion.get();
        expect(!error);
        expect(response && *response == payload);
      }
      client.reset();
      server.reset();

      dispatcher->terminate();
    }
  };

  "unix_domain_stream::server_ignores_old_accept_completion_after_rebind"_test = [] {
    test_expectations expect;
    using namespace pqrs::unix_domain_stream;
    using access = impl::server_test_access;
    using stream = asio::local::stream_protocol;

    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);
    prepare_socket_file_path(server_socket_file_path);
    std::atomic_size_t bound_count = 0;
    auto server = impl::state_test_access::make<impl::server_state>(
        dispatcher,
        server_socket_file_path,
        make_options().server,
        default_verify_peer,
        {
            .bound = [&] {
              ++bound_count;
            },
        });

    server->start();

    if (expect(wait_until([&] {
          return bound_count.load() == 1;
        }))) {
      auto old_accept = invoke_on_io_context([&] {
        auto completion = access::make_accept_completion(*server);
        // A current accept failure must trigger an automatic rebind.
        completion(asio::error::connection_aborted,
                   stream::socket(impl::runtime_test_access::get_io_context()));
        return completion;
      });
      if (expect(wait_until([&] {
            return bound_count.load() == 2;
          }))) {
        auto listener_open = invoke_on_io_context([&] {
          auto& io = impl::runtime_test_access::get_io_context();
          stream::socket remote(io);
          stream::socket accepted(io);
          asio::local::connect_pair(accepted,
                                    remote);
          old_accept({},
                     std::move(accepted));
          // The stale completion must discard the socket immediately.
          asio::error_code error;
          remote.non_blocking(true,
                              error);
          uint8_t data{};
          remote.read_some(asio::buffer(&data,
                                        sizeof(data)),
                           error);
          expect(error == asio::error::eof);
          old_accept(asio::error::connection_aborted,
                     stream::socket(io));
          return access::acceptor_is_open(*server);
        });
        expect(listener_open);

        if (listener_open) {
          asio::io_context io;
          stream::socket client(io);
          asio::error_code error;
          client.connect(stream::endpoint(server_socket_file_path),
                         error);
          expect(!error);
        }
      }
    }
    server.reset();
  };

  "unix_domain_stream::server_ignores_old_health_check"_test = [] {
    test_expectations expect;
    std::cout << "TEST_CASE(unix_domain_stream::server_ignores_old_health_check)" << std::endl;

    enum class late_event { response,
                            error,
                            closed,
                            timeout };
    using access = pqrs::unix_domain_stream::impl::server_test_access;
    using protocol = asio::local::stream_protocol;
    namespace framing = pqrs::unix_domain_stream::impl::protocol;

    for (bool rebind : {false,
                        true}) {
      for (auto event : {late_event::response,
                         late_event::error,
                         late_event::closed,
                         late_event::timeout}) {
        // Keep automatic deadlines out of the way. Each health check is started
        // explicitly through the same entry point used by the periodic timer.
        auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
        auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);
        prepare_socket_file_path(server_socket_file_path);
        pqrs::unix_domain_stream::server_options options(
            {.heartbeat_timeout = std::chrono::hours(1),
             .read_timeout = std::chrono::hours(1),
             .write_timeout = std::chrono::hours(1)},
            {.socket_path_health_check_interval = std::chrono::hours(1),
             .socket_path_health_check_timeout = std::chrono::hours(1)});
        std::atomic_size_t bound_count = 0;
        auto server = pqrs::unix_domain_stream::impl::state_test_access::make<pqrs::unix_domain_stream::impl::server_state>(
            dispatcher,
            server_socket_file_path,
            options,
            pqrs::unix_domain_stream::default_verify_peer,
            {
                .bound = [&] {
                  ++bound_count;
                },
            });

        server->start();
        expect(wait_until([&] {
          return bound_count.load() == 1;
        }));

        // Replace only the filesystem endpoint with a controllable raw listener.
        // The server keeps its acceptor, while we decide when each probe responds.
        asio::io_context io_ctx;
        protocol::acceptor listener(io_ctx);
        auto replace_listener = [&] {
          if (listener.is_open()) {
            listener.close();
          }
          std::filesystem::remove(server_socket_file_path);
          auto endpoint = protocol::endpoint(server_socket_file_path);
          listener.open(endpoint.protocol());
          listener.bind(endpoint);
          listener.listen();
          listener.non_blocking(true);
        };
        auto start_probe = [&](protocol::socket& socket) {
          server->enqueue_to_dispatcher([&] {
            access::start_socket_path_health_check(*server);
          });
          asio::error_code error_code;
          bool accepted = wait_until([&] {
            listener.accept(socket,
                            error_code);
            return !error_code;
          });
          expect(accepted);
          if (!accepted) {
            return false;
          }
          socket.non_blocking(true);
          auto expected = framing::make_health_check_frame();
          std::vector<uint8_t> frame(expected.size());
          size_t received = 0;
          expect(wait_until([&] {
            received += socket.read_some(asio::buffer(frame.data() + received,
                                                      frame.size() - received),
                                         error_code);
            return received == frame.size();
          }));
          expect(frame == expected);
          return received == frame.size();
        };
        auto finish_probe = [&](protocol::socket& socket) {
          auto response = framing::make_health_check_response_frame();
          asio::error_code error_code;
          asio::write(socket,
                      asio::buffer(response),
                      error_code);
          expect(!error_code);
          expect(wait_until([&] {
            return invoke_on_io_context([&] {
              return !access::socket_path_health_check_in_progress(*server);
            });
          }));
          socket.close();
        };
        replace_listener();
        protocol::socket old_socket(io_ctx);
        auto old_started = start_probe(old_socket);
        auto old_peer = invoke_on_io_context([&] {
          return access::get_socket_path_health_check_peer(*server);
        });
        auto old_timeout = invoke_on_io_context([&] {
          return access::make_socket_path_health_check_timeout(*server);
        });
        expect(old_started && old_peer != nullptr);

        // Keep the old signal slots alive and deliver a late callback after the
        // next probe starts. Cover both normal consecutive probes and rebind.
        if (rebind) {
          invoke_on_io_context([&] {
            access::close_acceptor(*server);
          });
          server->enqueue_to_dispatcher([&] {
            access::bind(*server);
          });
          expect(wait_until([&] {
            return bound_count.load() == 2;
          }));
          replace_listener();
        } else {
          finish_probe(old_socket);
        }
        protocol::socket new_socket(io_ctx);
        auto new_started = start_probe(new_socket);
        auto new_peer = invoke_on_io_context([&] {
          return access::get_socket_path_health_check_peer(*server);
        });
        expect(new_started && new_peer != nullptr && new_peer != old_peer);
        if (old_peer && new_peer) {
          if (event == late_event::timeout) {
            invoke_on_io_context(old_timeout);
          } else if (event == late_event::response) {
            invoke_on_io_context([old_peer] {
              using pqrs::unix_domain_stream::impl::peer_test_access;
              using peer_handlers = pqrs::unix_domain_stream::impl::peer::handlers;
              peer_test_access::emit(*old_peer,
                                     &peer_handlers::health_check_response_received);
            });
          } else {
            server->enqueue_to_dispatcher([old_peer, event] {
              using pqrs::unix_domain_stream::impl::peer_test_access;
              using peer_handlers = pqrs::unix_domain_stream::impl::peer::handlers;
              switch (event) {
                case late_event::error:
                  peer_test_access::emit(*old_peer,
                                         &peer_handlers::error_occurred,
                                         asio::error::connection_reset);
                  break;
                case late_event::closed:
                  peer_test_access::emit(*old_peer,
                                         &peer_handlers::closed,
                                         asio::error::connection_reset);
                  break;
                case late_event::response:
                case late_event::timeout:
                  break;
              }
            });
            expect(wait_dispatcher_barrier(dispatcher));
          }
          bool new_probe_unchanged = invoke_on_io_context([&] {
            return access::get_socket_path_health_check_peer(*server) == new_peer &&
                   access::socket_path_health_check_in_progress(*server) &&
                   access::acceptor_is_open(*server);
          });
          expect(new_probe_unchanged);
          expect(wait_dispatcher_barrier(dispatcher));
          expect(bound_count.load() == (rebind ? 2u : 1u));

          // The new response must still finish its probe, and a subsequent probe
          // must also work. This catches stale active-probe state or a lost acceptor.
          if (new_probe_unchanged && new_started) {
            finish_probe(new_socket);
            protocol::socket next_socket(io_ctx);
            if (start_probe(next_socket)) {
              finish_probe(next_socket);
            }
          }
        }
        old_peer.reset();
        new_peer.reset();
        old_socket.close();
        new_socket.close();
        listener.close();

        server.reset();
        dispatcher->terminate();
      }
    }
  };

  "unix_domain_stream::server_socket_path_health_check"_test = [] {
    test_expectations expect;
    std::cout << "TEST_CASE(unix_domain_stream::server_socket_path_health_check)" << std::endl;

    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);

    prepare_socket_file_path(server_socket_file_path);

    auto options = test_options(test_options::make_parameters(
        {
            .write_timeout = std::chrono::milliseconds(1000),
            .max_send_queue_size = 128,
        },
        {
            .reconnect_interval = std::chrono::milliseconds(100),
        },
        {
            .bind_retry_interval = std::chrono::milliseconds(100),
            .socket_path_health_check_interval = std::chrono::milliseconds(100),
        }));

    std::atomic<size_t> bound_count = 0;
    std::atomic<size_t> peer_connected_count = 0;
    std::atomic<size_t> client_received_count = 0;
    std::atomic<size_t> verify_peer_count = 0;

    // Server health checks are internal and must not look like normal peers.
    std::unique_ptr<pqrs::unix_domain_stream::server> server;
    run_on_dispatcher(dispatcher, [&] {
      server = make_transport<pqrs::unix_domain_stream::server>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = options,
          .handlers = {
              .bound = [&] {
                ++bound_count;
              },
              .session_started = [&](const auto&,
                                     auto&&) {
                ++peer_connected_count;
              },
              .received = [&](auto peer_id,
                              auto&& buffer) {
                expect(server->async_send(peer_id,
                                          *buffer) == submission_result::accepted);
              },
          },
          .verify_peer = [&](auto&&) {
            ++verify_peer_count;
            return true;
          },
      });
    });

    expect(wait_until([&] {
      return bound_count.load() == 1_i;
    }));

    // Remove the socket file to force the periodic health check to fail and rebind.
    std::error_code error_code;
    std::filesystem::remove(server_socket_file_path,
                            error_code);

    expect(wait_until([&] {
      return bound_count.load() >= 2_i;
    }));
    expect(peer_connected_count.load() == 0_i);
    expect(verify_peer_count.load() == 0_i);

    // After rebinding, a real client should still connect and exchange data.
    std::atomic_bool client_connected = false;
    std::unique_ptr<pqrs::unix_domain_stream::client> client;
    run_on_dispatcher(dispatcher, [&] {
      client = make_transport<pqrs::unix_domain_stream::client>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = options,
          .handlers = {
              .session_started = [&](const auto&,
                                     auto&&) {
                client_connected = true;
              },
              .received = [&](auto&& buffer) {
                client_received_count += buffer->size();
              },
          },
      });
    });

    expect(wait_until([&] {
      return client_connected.load();
    }));

    expect(client->async_send(std::vector<uint8_t>(16,
                                                   42)) == submission_result::accepted);

    expect(wait_until([&] {
      return client_received_count.load() == 16_i;
    }));
    expect(peer_connected_count.load() == 1_i);
    expect(verify_peer_count.load() == 1_i);
    client.reset();
    server.reset();

    dispatcher->terminate();
  };

  "unix_domain_stream::read_timeout"_test = [] {
    test_expectations expect;
    std::cout << "TEST_CASE(unix_domain_stream::read_timeout)" << std::endl;

    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);

    prepare_socket_file_path(server_socket_file_path);

    auto options = test_options(test_options::make_parameters(
        {
            .read_timeout = std::chrono::milliseconds(200),
            .write_timeout = std::chrono::milliseconds(1000),
            .max_send_queue_size = 128,
        },
        {
            .reconnect_interval = std::chrono::milliseconds(100),
        },
        {
            .bind_retry_interval = std::chrono::milliseconds(100),
        }));

    std::atomic_bool server_bound = false;
    std::atomic_bool peer_error_occurred = false;
    std::atomic_bool peer_closed = false;

    // Use a raw socket so only the frame header is sent.
    std::unique_ptr<pqrs::unix_domain_stream::server> server;
    run_on_dispatcher(dispatcher, [&] {
      server = make_transport<pqrs::unix_domain_stream::server>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = options,
          .handlers = {
              .bound = [&] {
                server_bound = true;
              },
              .session_ended = [&](const auto&,
                                   const auto&) {
                peer_closed = true;
              },
              .peer_error_occurred = [&](auto,
                                         auto&& error_code) {
                expect(error_code == asio::error::timed_out);
                peer_error_occurred = true;
              },
          },
      });
    });

    expect(wait_until([&] {
      return server_bound.load();
    }));

    asio::io_context io_ctx;
    asio::local::stream_protocol::socket socket(io_ctx);
    socket.connect(asio::local::stream_protocol::endpoint(server_socket_file_path));

    std::array<uint8_t, 4> header{0,
                                  0,
                                  0,
                                  8};
    asio::write(socket,
                asio::buffer(header));

    // The server should time out waiting for the rest of the declared body.
    expect(wait_until([&] {
      return peer_error_occurred.load();
    }));
    expect(wait_until([&] {
      return peer_closed.load();
    }));

    asio::error_code error_code;
    socket.close(error_code);
    server.reset();

    dispatcher->terminate();
  };

  "unix_domain_stream::malformed_frame"_test = [] {
    test_expectations expect;
    std::cout << "TEST_CASE(unix_domain_stream::malformed_frame)" << std::endl;

    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);

    prepare_socket_file_path(server_socket_file_path);

    auto options = test_options(test_options::make_parameters(
        {
            .max_message_size = 8,
            .read_timeout = std::chrono::milliseconds(1000),
            .write_timeout = std::chrono::milliseconds(1000),
            .max_send_queue_size = 128,
        },
        {
            .reconnect_interval = std::chrono::milliseconds(100),
        },
        {
            .bind_retry_interval = std::chrono::milliseconds(100),
        }));

    std::atomic_bool server_bound = false;
    std::atomic_size_t peer_connected_count = 0;
    std::atomic_size_t peer_closed_count = 0;
    std::atomic_size_t message_size_error_count = 0;
    std::atomic_size_t invalid_argument_error_count = 0;

    std::unique_ptr<pqrs::unix_domain_stream::server> server;
    run_on_dispatcher(dispatcher, [&] {
      server = make_transport<pqrs::unix_domain_stream::server>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = options,
          .handlers = {
              .bound = [&] {
                server_bound = true;
              },
              .session_started = [&](const auto&,
                                     auto&&) {
                ++peer_connected_count;
              },
              .session_ended = [&](const auto&,
                                   const auto&) {
                ++peer_closed_count;
              },
              .peer_error_occurred = [&](auto,
                                         auto&& error_code) {
                if (error_code == asio::error::message_size) {
                  ++message_size_error_count;
                } else if (error_code == asio::error::invalid_argument) {
                  ++invalid_argument_error_count;
                }
              },
          },
      });
    });

    expect(wait_until([&] {
      return server_bound.load();
    }));

    auto make_raw_frame = [](uint32_t body_size,
                             const std::vector<uint8_t>& body) {
      // Build intentionally malformed frames without using protocol helpers,
      // since those helpers always produce internally consistent frames.
      std::array<uint8_t, pqrs::unix_domain_stream::impl::protocol::header_size> header;
      pqrs::unix_domain_stream::impl::protocol::encode_uint32(header,
                                                              body_size);

      std::vector<uint8_t> frame;
      frame.insert(frame.end(),
                   header.begin(),
                   header.end());
      frame.insert(frame.end(),
                   body.begin(),
                   body.end());
      return frame;
    };

    struct send_malformed_frame_parameters final {
      std::vector<uint8_t> frame;
      size_t expected_peer_connected_count;
      size_t expected_peer_closed_count;
    };

    auto send_malformed_frame = [&](send_malformed_frame_parameters parameters) {
      // Use a fresh raw connection for each malformed frame. A protocol error
      // closes the peer, so later cases need their own connection.
      asio::io_context io_ctx;
      asio::local::stream_protocol::socket socket(io_ctx);
      socket.connect(asio::local::stream_protocol::endpoint(server_socket_file_path));

      // Wait until the server has exposed this peer. Otherwise an immediate
      // protocol error would be intentionally hidden from public peer signals.
      expect(wait_until([&] {
        return peer_connected_count.load() == parameters.expected_peer_connected_count;
      }));

      asio::write(socket,
                  asio::buffer(parameters.frame));

      expect(wait_until([&] {
        return peer_closed_count.load() == parameters.expected_peer_closed_count;
      }));

      asio::error_code error_code;
      socket.close(error_code);
    };

    // The declared body size must at least contain the message type byte.
    // Otherwise the receiver cannot even decide how to parse the body.
    send_malformed_frame({
        .frame = make_raw_frame(0, {}),
        .expected_peer_connected_count = 1,
        .expected_peer_closed_count = 1,
    });
    expect(message_size_error_count.load() == 1_i);

    // The declared body size must fit within the configured payload limit.
    // This rejects oversized frames before allocating a matching read buffer.
    send_malformed_frame({
        .frame = make_raw_frame(options.server.common_parameters.max_message_size +
                                    pqrs::unix_domain_stream::impl::protocol::type_size +
                                    pqrs::unix_domain_stream::impl::protocol::request_id_size +
                                    1,
                                {}),
        .expected_peer_connected_count = 2,
        .expected_peer_closed_count = 2,
    });
    expect(message_size_error_count.load() == 2_i);

    // Request and response frames must include the request_id field.
    // A body containing only the type byte is structurally invalid for them.
    send_malformed_frame({
        .frame = make_raw_frame(
            pqrs::unix_domain_stream::impl::protocol::type_size,
            {static_cast<uint8_t>(pqrs::unix_domain_stream::impl::protocol::message_type::request)}),
        .expected_peer_connected_count = 3,
        .expected_peer_closed_count = 3,
    });
    expect(message_size_error_count.load() == 3_i);

    send_malformed_frame({
        .frame = make_raw_frame(
            pqrs::unix_domain_stream::impl::protocol::type_size,
            {static_cast<uint8_t>(pqrs::unix_domain_stream::impl::protocol::message_type::response)}),
        .expected_peer_connected_count = 4,
        .expected_peer_closed_count = 4,
    });
    expect(message_size_error_count.load() == 4_i);

    // Unknown message types are protocol errors.
    // They should not be ignored and treated as an empty valid frame.
    send_malformed_frame({
        .frame = make_raw_frame(1, {0xff}),
        .expected_peer_connected_count = 5,
        .expected_peer_closed_count = 5,
    });
    expect(invalid_argument_error_count.load() == 1_i);

    // Control frames contain only the message type.
    namespace protocol = pqrs::unix_domain_stream::impl::protocol;
    size_t expected_peers = 5;
    size_t expected_size_errors = 4;
    for (auto type : {protocol::message_type::heartbeat,
                      protocol::message_type::health_check,
                      protocol::message_type::health_check_response}) {
      ++expected_peers;
      ++expected_size_errors;
      send_malformed_frame({
          .frame = make_raw_frame(protocol::type_size + 1, {std::to_underlying(type),
                                                            0}),
          .expected_peer_connected_count = expected_peers,
          .expected_peer_closed_count = expected_peers,
      });
      expect(message_size_error_count.load() == expected_size_errors);
    }
    server.reset();

    dispatcher->terminate();
  };

  "unix_domain_stream::heartbeat_timeout"_test = [] {
    test_expectations expect;
    std::cout << "TEST_CASE(unix_domain_stream::heartbeat_timeout)" << std::endl;

    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);

    prepare_socket_file_path(server_socket_file_path);

    auto options = test_options(test_options::make_parameters(
        {
            .heartbeat_interval = std::chrono::milliseconds(1000),
            .heartbeat_timeout = std::chrono::milliseconds(300),
            .read_timeout = std::chrono::milliseconds(1000),
            .write_timeout = std::chrono::milliseconds(1000),
            .max_send_queue_size = 128,
        },
        {
            .reconnect_interval = std::chrono::milliseconds(100),
        },
        {
            .bind_retry_interval = std::chrono::milliseconds(100),
        }));

    std::atomic_bool server_bound = false;
    std::atomic_bool peer_connected = false;
    std::atomic_bool peer_error_occurred = false;
    std::atomic_bool peer_closed = false;

    // Connect a raw socket that never sends any frames or heartbeats.
    std::unique_ptr<pqrs::unix_domain_stream::server> server;
    run_on_dispatcher(dispatcher, [&] {
      server = make_transport<pqrs::unix_domain_stream::server>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = options,
          .handlers = {
              .bound = [&] {
                server_bound = true;
              },
              .session_started = [&](const auto&,
                                     auto&&) {
                peer_connected = true;
              },
              .session_ended = [&](const auto&,
                                   const auto&) {
                peer_closed = true;
              },
              .peer_error_occurred = [&](auto,
                                         auto&& error_code) {
                expect(error_code == asio::error::timed_out);
                peer_error_occurred = true;
              },
          },
      });
    });

    expect(wait_until([&] {
      return server_bound.load();
    }));

    asio::io_context io_ctx;
    asio::local::stream_protocol::socket socket(io_ctx);
    socket.connect(asio::local::stream_protocol::endpoint(server_socket_file_path));

    expect(wait_until([&] {
      return peer_connected.load();
    }));
    // Once the peer is considered ready, missing heartbeats should close it.
    expect(wait_until([&] {
      return peer_error_occurred.load();
    }));
    expect(wait_until([&] {
      return peer_closed.load();
    }));

    asio::error_code error_code;
    socket.close(error_code);
    server.reset();

    dispatcher->terminate();
  };

  "unix_domain_stream::heartbeat"_test = [] {
    test_expectations expect;
    std::cout << "TEST_CASE(unix_domain_stream::heartbeat)" << std::endl;

    auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);

    prepare_socket_file_path(server_socket_file_path);

    auto options = test_options(test_options::make_parameters(
        {
            .heartbeat_interval = std::chrono::milliseconds(50),
            .heartbeat_timeout = std::chrono::milliseconds(300),
            .write_timeout = std::chrono::milliseconds(1000),
            .max_send_queue_size = 128,
        },
        {
            .reconnect_interval = std::chrono::milliseconds(100),
        },
        {
            .bind_retry_interval = std::chrono::milliseconds(100),
        }));

    std::atomic<size_t> server_received_count = 0;
    std::atomic<size_t> client_received_count = 0;
    std::atomic_bool server_bound = false;
    std::atomic_bool client_connected = false;

    // Echo user data while both sides are also exchanging heartbeat frames.
    std::unique_ptr<pqrs::unix_domain_stream::server> server;
    run_on_dispatcher(dispatcher, [&] {
      server = make_transport<pqrs::unix_domain_stream::server>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = options,
          .handlers = {
              .bound = [&] {
                server_bound = true;
              },
              .received = [&](auto peer_id,
                              auto&& buffer) {
                server_received_count += buffer->size();
                expect(server->async_send(peer_id,
                                          *buffer) == submission_result::accepted);
              },
          },
      });
    });

    expect(wait_until([&] {
      return server_bound.load();
    }));

    std::unique_ptr<pqrs::unix_domain_stream::client> client;
    run_on_dispatcher(dispatcher, [&] {
      client = make_transport<pqrs::unix_domain_stream::client>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = options,
          .handlers = {
              .session_started = [&](const auto&,
                                     auto&&) {
                client_connected = true;
              },
              .received = [&](auto&& buffer) {
                client_received_count += buffer->size();
              },
          },
      });
    });

    expect(wait_until([&] {
      return client_connected.load();
    }));

    // Let several heartbeat intervals pass before sending user data.
    std::this_thread::sleep_for(std::chrono::milliseconds(500));

    expect(client->async_send(std::vector<uint8_t>(16,
                                                   42)) == submission_result::accepted);

    expect(wait_until([&] {
      return client_received_count.load() == 16_i;
    }));
    expect(server_received_count.load() == 16_i);
    expect(client_received_count.load() == 16_i);
    client.reset();
    server.reset();

    dispatcher->terminate();
  };

  "unix_domain_stream::session_guards_reject_stale_submissions"_test = [] {
    test_expectations expect;
    using namespace pqrs::unix_domain_stream;
    auto clock = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(clock);
    prepare_socket_file_path(server_socket_file_path);
    std::atomic<peer_id> id{0};
    std::atomic<session_id> server_session{0}, client_session{0};
    std::atomic_size_t deliveries{0}, completions{0};
    std::unique_ptr<server> listener;
    std::unique_ptr<client> connection;
    run_on_dispatcher(dispatcher, [&] {
      listener = make_transport<server>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .handlers = {
              .session_started = [&](const auto& context,
                                     const auto&) {
                id = context.peer.value();
                server_session = context.session;
              },
              .received = [&](auto,
                              auto) {
                ++deliveries;
              },
              .request_received = [&](auto request,
                                      auto data) {
                expect(listener->async_respond(request,
                                               *data) == submission_result::accepted);
              },
          },
      });
      connection = make_transport<client>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .handlers = {
              .session_started = [&](const auto& context,
                                     const auto&) {
                client_session = context.session;
              },
              .received = [&](auto) {
                ++deliveries;
              },
              .request_received = [&](auto request,
                                      auto data) {
                expect(connection->async_respond(request,
                                                 *data) == submission_result::accepted);
              },
          },
      });
    });
    expect(wait_until([&] {
      return id != 0 && client_session != 0;
    })) << fatal;
    const auto old_client_session = client_session.load();
    const auto old_server_session = server_session.load();
    connection->async_invalidate_connection();
    expect(wait_until([&] {
      return client_session != old_client_session && server_session != old_server_session;
    })) << fatal;
    auto completion = [&](request_result result) {
      expect(static_cast<bool>(result));
      ++completions;
    };
    auto with_context = [&](request_result result,
                            auto) {
      expect(static_cast<bool>(result));
      ++completions;
    };
    const auto peer = id.load();
    expect(connection->async_send({1},
                                  old_client_session) == submission_result::session_mismatch);
    expect(listener->async_send(peer, {1},
                                old_server_session) == submission_result::session_mismatch);
    expect(connection->async_request({1},
                                     completion,
                                     old_client_session) == submission_result::session_mismatch);
    expect(listener->async_request(peer, {1},
                                   std::chrono::seconds(3),
                                   completion,
                                   old_server_session) == submission_result::session_mismatch);
    expect(connection->async_request_with_context({1},
                                                  std::chrono::seconds(3),
                                                  with_context,
                                                  old_client_session) == submission_result::session_mismatch);
    expect(listener->async_request_with_context(peer, {1},
                                                with_context,
                                                old_server_session) == submission_result::session_mismatch);
    expect(connection->async_send({1},
                                  client_session) == submission_result::accepted);
    expect(listener->async_send(peer, {1},
                                server_session) == submission_result::accepted);
    expect(connection->async_request({1},
                                     std::chrono::seconds(3),
                                     completion,
                                     client_session) == submission_result::accepted);
    expect(listener->async_request_with_context(peer, {1},
                                                std::chrono::seconds(3),
                                                with_context,
                                                server_session) == submission_result::accepted);
    expect(wait_until([&] {
      return deliveries == 2 && completions == 2;
    })) << fatal;
    connection.reset();
    listener.reset();
    dispatcher->terminate();
  };

  "unix_domain_stream::callback_exceptions_stop_only_the_affected_transport"_test = [] {
    test_expectations expect;
    using namespace pqrs::unix_domain_stream;
    for (bool server_fails : {false,
                              true}) {
      for (bool completion_throws : {false,
                                     true}) {
        auto clock = std::make_shared<pqrs::dispatcher::hardware_time_source>();
        auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(clock);
        prepare_socket_file_path(server_socket_file_path);
        std::atomic<peer_id> id{0};
        std::atomic_bool connected{false};
        std::atomic_size_t failures{0}, other_failures{0}, received_notifications{0};
        std::unique_ptr<server> listener;
        std::unique_ptr<client> connection;
        auto report_failure = [&](std::exception_ptr error) {
          expect(dispatcher->dispatcher_thread());
          try {
            std::rethrow_exception(error);
          } catch (const std::runtime_error& exception) {
            expect(std::string(exception.what()) == "callback failed");
          }
          ++failures;
          throw std::runtime_error("failure reporter failed");
        };
        run_on_dispatcher(dispatcher, [&] {
          listener = make_transport<server>({
              .dispatcher = dispatcher,
              .socket_file_path = server_socket_file_path,
              .handlers = {
                  .transport_failed = [&](auto error) {
                    if (server_fails) {
                      report_failure(error);
                    } else {
                      ++other_failures;
                    }
                  },
                  .session_started = [&](const auto& context,
                                         const auto&) {
                    id = context.peer.value();
                  },
                  .received = [&](auto,
                                  auto) {
                    if (server_fails) {
                      ++received_notifications;
                      throw std::runtime_error("callback failed");
                    }
                  },
                  .request_received = [&](auto request,
                                          auto data) {
                    expect(listener->async_respond(request,
                                                   *data) == submission_result::accepted);
                  },
              },
          });
          connection = make_transport<client>({
              .dispatcher = dispatcher,
              .socket_file_path = server_socket_file_path,
              .handlers = {
                  .transport_failed = [&](auto error) {
                    if (!server_fails) {
                      report_failure(error);
                    } else {
                      ++other_failures;
                    }
                  },
                  .session_started = [&](const auto&,
                                         const auto&) {
                    connected = true;
                  },
                  .received = [&](auto) {
                    if (!server_fails) {
                      ++received_notifications;
                      throw std::runtime_error("callback failed");
                    }
                  },
                  .request_received = [&](auto request,
                                          auto data) {
                    expect(connection->async_respond(request,
                                                     *data) == submission_result::accepted);
                  },
              },
          });
        });
        expect(wait_until([&] {
          return connected && id != 0;
        })) << fatal;
        if (completion_throws) {
          const auto callback = [&expect](request_result result) {
            expect(static_cast<bool>(result));
            throw std::runtime_error("callback failed");
          };
          expect((server_fails ? listener->async_request(id, {42},
                                                         callback)
                               : connection->async_request({42},
                                                           callback)) == submission_result::accepted);
        } else {
          expect((server_fails ? connection->async_send({42}) : listener->async_send(id, {42})) == submission_result::accepted);
        }
        expect(wait_until([&] {
          return failures == 1;
        })) << fatal;
        expect(other_failures.load() == 0_u);
        expect(received_notifications.load() == (completion_throws ? 0u : 1u));
        expect((server_fails ? listener->async_send(id, {42}) : connection->async_send({42})) == submission_result::permanent_failure);
        auto completion = [&expect](request_result) {
          expect(false) << "failed transports must not deliver requests";
        };
        expect((server_fails ? listener->async_request(id, {42},
                                                       completion)
                             : connection->async_request({42},
                                                         completion)) == submission_result::permanent_failure);
        expect(wait_dispatcher_barrier(dispatcher));
        expect(failures.load() == 1_u);
        connection.reset();
        listener.reset();
        dispatcher->terminate();
      }
    }
  };

  "unix_domain_stream::probe_contention_defers_one_accept_and_shutdown_closes_it"_test = [] {
    test_expectations expect;
    using namespace pqrs::unix_domain_stream;
    using namespace pqrs::unix_domain_stream::impl;
    for (bool resume : {false,
                        true}) {
      for (bool finishing_probe : {false,
                                   true}) {
        auto clock = std::make_shared<pqrs::dispatcher::hardware_time_source>();
        auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(clock);
        auto owner = state_test_access::make<server_state>(
            dispatcher,
            server_socket_file_path,
            server_options({}, {.max_peer_count = 1}),
            default_verify_peer);
        run_on_dispatcher(dispatcher, [&] {
          server_test_access::start_notifications(*owner);
        });
        using observed = std::pair<std::array<bool, 3>, std::vector<asio::local::stream_protocol::socket>>;
        auto work = std::make_shared<std::packaged_task<observed()>>([&] {
          std::vector<asio::local::stream_protocol::socket> remotes;
          auto checks = server_test_access::exercise_probe_contention(*owner,
                                                                      resume,
                                                                      finishing_probe,
                                                                      remotes);
          return observed{checks,
                          std::move(remotes)};
        });
        auto result = work->get_future();
        asio::post(runtime_test_access::get_io_context(), [work] {
          (*work)();
        });
        auto [checks, remotes] = result.get();
        for (bool passed : checks) {
          expect(passed) << "resume=" << resume << " finishing_probe=" << finishing_probe;
        }
        owner.reset();
        for (auto& remote : remotes) {
          std::array<uint8_t, 1> buffer;
          asio::error_code error;
          expect(remote.read_some(asio::buffer(buffer),
                                  error) == 0);
          expect(error == asio::error::eof || error == asio::error::connection_reset);
        }
        dispatcher->terminate();
      }
    }
  };

  "unix_domain_stream::peer_limit_preserves_existing_connections_and_health_checks"_test = [] {
    test_expectations expect;
    using namespace pqrs::unix_domain_stream;
    using namespace std::chrono_literals;
    expect(!server_options({}, {.max_peer_count = 0}).validate());
    expect(server_options{}.server_parameters.max_peer_count == 1024_u);
    auto clock = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(clock);
    prepare_socket_file_path(server_socket_file_path);
    std::atomic_size_t bound{0}, admitted{0}, first_ready{0}, deliveries{0};
    std::unique_ptr<server> listener;
    std::unique_ptr<client> first, second;
    const server_options options({}, {.socket_path_health_check_interval = 100ms,
                                      .socket_path_health_check_timeout = 100ms,
                                      .max_peer_count = 1});
    run_on_dispatcher(dispatcher, [&] {
      listener = make_transport<server>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = options,
          .handlers = {
              .bound = [&] {
                ++bound;
              },
              .session_started = [&](const auto&,
                                     const auto&) {
                ++admitted;
              },
              .received = [&](auto,
                              auto) {
                ++deliveries;
              },
          },
      });
      first = make_transport<client>({
          .dispatcher = dispatcher,
          .socket_file_path = server_socket_file_path,
          .options = client_options({}, {.reconnect_interval = 100ms}),
          .handlers = {
              .session_started = [&](const auto&,
                                     const auto&) {
                ++first_ready;
              },
          },
      });
    });
    expect(wait_until([&] {
      return first_ready != 0 && admitted == 1;
    })) << fatal;
    const auto first_connections = first_ready.load();
    second = make_transport<client>({
        .dispatcher = dispatcher,
        .socket_file_path = server_socket_file_path,
        .options = client_options({}, {.reconnect_interval = 100ms}),
    });
    // Span several health probes and reconnect attempts at the one-peer limit.
    std::this_thread::sleep_for(450ms);
    expect(bound.load() == 1_u);
    expect(first_ready.load() == first_connections);
    expect(admitted.load() == 1_u);
    expect(first->async_send({42}) == submission_result::accepted);
    expect(wait_until([&] {
      return deliveries == 1;
    })) << fatal;
    first.reset();
    expect(wait_until([&] {
      return admitted == 2;
    })) << fatal;
    expect(second->async_send({42}) == submission_result::accepted);
    expect(wait_until([&] {
      return deliveries == 2;
    })) << fatal;
    second.reset();
    listener.reset();
    dispatcher->terminate();
  };

  "unix_domain_stream::runtime_survives_global_owners_and_joins_off_io_thread"_test = [&] {
    test_expectations expect;
    auto executable = std::filesystem::absolute(argv[0]).parent_path() / "runtime_lifetime";
    for (const auto mode : {"client",
                            "server",
                            "global",
                            "caller",
                            "dispatcher",
                            "late-create",
                            "late-create-live"}) {
      auto path = server_socket_file_path.parent_path() / (std::string("runtime-") + mode + ".sock");
      prepare_socket_file_path(path);
      std::string command = executable.string(), argument = mode, socket_path = path.string();
      char* arguments[]{command.data(),
                        argument.data(),
                        socket_path.data(),
                        nullptr};
      pid_t pid{};
      expect(posix_spawn(&pid,
                         command.c_str(),
                         nullptr,
                         nullptr,
                         arguments,
                         environ) == 0)
          << fatal;
      int status = 0;
      bool finished = false;
      const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
      while (std::chrono::steady_clock::now() < deadline) {
        const auto result = waitpid(pid,
                                    &status,
                                    WNOHANG);
        if (result == pid) {
          finished = true;
          break;
        }
        if (result < 0) {
          break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
      }
      if (!finished) {
        kill(pid,
             SIGKILL);
        waitpid(pid,
                &status,
                0);
      }
      expect(finished) << mode;
      expect(WIFEXITED(status) && WEXITSTATUS(status) == 0) << mode;
      expect(!std::filesystem::exists(path)) << mode;
      std::filesystem::remove(path);
    }
  };

  "unix_domain_stream::factory_rejects_unavailable_dispatchers"_test = [] {
    test_expectations expect;
    using namespace pqrs::unix_domain_stream;
    static_assert(std::is_aggregate_v<client::make_parameters>);
    static_assert(std::is_aggregate_v<server::make_parameters>);
    using dispatcher_type = pqrs::dispatcher::dispatcher;
    auto clock = std::make_shared<pqrs::dispatcher::hardware_time_source>();
    std::weak_ptr<dispatcher_type> expired;
    {
      auto retired = std::make_shared<dispatcher_type>(clock);
      expired = retired;
    }
    auto stopped = std::make_shared<dispatcher_type>(clock);
    stopped->terminate();
    const auto path = server_socket_file_path.parent_path() / "unavailable-dispatcher.sock";
    prepare_socket_file_path(path);
    std::atomic_size_t callbacks{0};
    for (const auto& target : std::array{std::weak_ptr<dispatcher_type>{},
                                         expired,
                                         std::weak_ptr<dispatcher_type>{stopped}}) {
      auto connection = client::make({
          .dispatcher = target,
          .socket_file_path = path,
          .handlers = {.connect_failed = [&](const auto&) {
            ++callbacks;
          }},
      });
      auto listener = server::make({
          .dispatcher = target,
          .socket_file_path = path,
          .handlers = {.bound = [&] {
            ++callbacks;
          }},
      });
      expect(!connection);
      expect(!listener);
      if (!connection) {
        expect(connection.error() == make_error::dispatcher_unavailable);
      }
      if (!listener) {
        expect(listener.error() == make_error::dispatcher_unavailable);
      }
    }
    expect(callbacks.load() == 0_u);
    expect(!std::filesystem::exists(path));
  };

  return 0;
}
