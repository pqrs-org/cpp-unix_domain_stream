#pragma once

// (C) Copyright Takayama Fumihiko 2026.
// Distributed under the Boost Software License, Version 1.0.
// (See https://www.boost.org/LICENSE_1_0.txt)

#include <chrono>
#include <cstddef>
#include <optional>

namespace pqrs::unix_domain_stream {

namespace impl {
[[nodiscard]] inline std::chrono::milliseconds normalize_scheduling_interval(std::chrono::milliseconds value) noexcept {
  constexpr auto minimum_interval = std::chrono::milliseconds(100);

  if (value < minimum_interval) {
    return minimum_interval;
  }

  return value;
}
} // namespace impl

struct common_options {
  struct parameters final {
    // Maximum application payload size in bytes.
    // Oversized outgoing submissions return submission_result::permanent_failure.
    size_t max_message_size{32 * 1024};

    // Maximum number of frames queued or being written per connection.
    // Saturation closes the connection with asio::error::no_buffer_space.
    size_t max_send_queue_size{1024};

    // Interval used to send heartbeat frames to the peer.
    std::chrono::milliseconds heartbeat_interval{3000};

    // Maximum idle time allowed without receiving any frame from the peer.
    // Heartbeat, health-check and user-data frames all refresh this deadline.
    std::chrono::milliseconds heartbeat_timeout{10000};

    // Maximum time allowed for one async read operation.
    std::chrono::milliseconds read_timeout{5000};

    // Maximum time allowed for one async write operation.
    std::chrono::milliseconds write_timeout{5000};

    // Whether a request timeout closes the connection after its write starts.
    // A request that expires while waiting to be written always closes it.
    bool invalidate_connection_on_request_error{true};

    // Per client or server, limit the send, response and request payloads
    // waiting for the I/O thread, independently of the per-peer write queue.
    // A zero count rejects all submissions; a zero byte limit allows empty payloads.
    size_t max_pending_send_count{4096};
    size_t max_pending_send_bytes{64 * 1024 * 1024};

    // Per connection, limit outgoing requests awaiting completion.
    // At capacity, the new request completes with asio::error::no_buffer_space
    // and the connection closes. A zero limit disables outgoing requests.
    size_t max_pending_request_count{128};

    // Per connection, bound received messages, requests, and matched replies waiting for dispatch.
    // Saturation closes the connection with asio::error::no_buffer_space.
    // A queue slot is released after delivery to the dispatcher callback finishes.
    size_t max_pending_receive_count{1024};

    // Per client or server, bound the same deliveries across all peers,
    // including deliveries queued before a disconnect. Saturation closes only
    // the peer whose delivery exceeds the limit with asio::error::no_buffer_space.
    size_t max_total_pending_receive_count{4096};

    // Default deadline from request submission through response receipt.
    // An explicit async_request timeout takes precedence. nullopt uses read_timeout.
    std::optional<std::chrono::milliseconds> request_timeout{};
  };

  common_options() = default;

  explicit common_options(const parameters& parameters)
      : common_parameters(parameters) {
  }

  parameters common_parameters;
};

struct client_options final : public common_options {
  struct parameters final {
    // Interval used to retry client connect after a failure.
    std::chrono::milliseconds reconnect_interval{1000};
  };

  client_options() = default;
  explicit client_options(const common_options::parameters& common_parameters);
  client_options(const common_options::parameters& common_parameters,
                 const parameters& parameters);

  parameters client_parameters;
};

struct server_options final : public common_options {
  struct parameters final {
    // Interval used to retry server bind after a failure.
    std::chrono::milliseconds bind_retry_interval{1000};

    // Interval used by the server to verify that its socket path is still
    // connectable and that the accepted connection can exchange an internal
    // health-check frame.
    std::chrono::milliseconds socket_path_health_check_interval{3000};

    // Maximum time allowed for one socket path health check.
    std::chrono::milliseconds socket_path_health_check_timeout{1000};
  };

  server_options() = default;
  explicit server_options(const common_options::parameters& common_parameters);
  server_options(const common_options::parameters& common_parameters,
                 const parameters& parameters);

  parameters server_parameters;
};

inline client_options::client_options(const common_options::parameters& common_parameters)
    : client_options(common_parameters,
                     parameters{}) {
}

inline client_options::client_options(const common_options::parameters& common_parameters,
                                      const parameters& parameters)
    : common_options(common_parameters),
      client_parameters(parameters) {
}

inline server_options::server_options(const common_options::parameters& common_parameters)
    : server_options(common_parameters,
                     parameters{}) {
}

inline server_options::server_options(const common_options::parameters& common_parameters,
                                      const parameters& parameters)
    : common_options(common_parameters),
      server_parameters(parameters) {
}

} // namespace pqrs::unix_domain_stream
