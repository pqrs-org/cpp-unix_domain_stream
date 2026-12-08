#pragma once

// (C) Copyright Takayama Fumihiko 2026.
// Distributed under the Boost Software License, Version 1.0.
// (See https://www.boost.org/LICENSE_1_0.txt)

#include "../options.hpp"
#include "asio_helper.hpp"
#include "handler_signal.hpp"
#include "operation_deadline.hpp"
#include "protocol.hpp"
#include <algorithm>
#include <atomic>
#include <deque>
#include <functional>
#include <limits>
#include <pqrs/dispatcher.hpp>
#include <pqrs/gsl.hpp>

namespace pqrs::unix_domain_stream::impl {

class peer final : public dispatcher::extra::dispatcher_client,
                   public std::enable_shared_from_this<peer> {
private:
  // Keep the guard first so member initialization failures also detach.
  pqrs::dispatcher::extra::dispatcher_client_constructor_exception_guard dispatcher_client_constructor_exception_guard_{*this};

public:
  struct handlers final {
    std::function<void()> ready{};
    std::function<void(not_null_shared_ptr_t<const std::vector<uint8_t>>)> received{};
    std::function<void(uint64_t, not_null_shared_ptr_t<const std::vector<uint8_t>>)> request_received{};
    // These internal callbacks run on the socket executor to settle I/O deadlines.
    std::function<void(uint64_t, not_null_shared_ptr_t<std::vector<uint8_t>>)> response_received{};
    std::function<void()> health_check_response_received{};
    std::function<void(const asio::error_code&)> transport_closed{};
    std::function<void(const asio::error_code&)> error_occurred{};
    std::function<void()> closed{};
  };

  void set_handlers(handlers&& callbacks) {
    subscription_ = notifications_.connect(std::move(callbacks));
  }

  peer(const peer&) = delete;

  peer(std::weak_ptr<dispatcher::dispatcher> weak_dispatcher,
       asio::local::stream_protocol::socket socket,
       const common_options& options)
      : dispatcher_client(weak_dispatcher),
        socket_(std::move(socket)),
        options_(options) {
    dispatcher_client_constructor_exception_guard_.initialize();
  }

  // The owner must call async_close before releasing the last shared_ptr so
  // socket and timer state is closed on `socket_.get_executor()`.
  ~peer() override {
    if (!closed_on_executor_.load()) {
      abort();
    }

    detach_from_dispatcher();
  }

  void stop_notifications() noexcept {
    notifications_.close();
  }

  void async_start() {
    asio::post(
        socket_.get_executor(),
        [self = shared_from_this()] {
          self->start_ready_deadline();
          self->start_heartbeat_timer();
          self->refresh_heartbeat_deadline();
          self->read_header();
        });
  }

  // The completion runs on the socket executor after the socket is closed.
  void async_close(std::function<void()> completion = nullptr) {
    asio::post(
        socket_.get_executor(),
        [self = shared_from_this(), completion = std::move(completion)] {
          self->close();
          if (completion) {
            completion();
          }
        });
  }

  // Called on the socket executor by the client or server.
  [[nodiscard]] bool is_open() const noexcept {
    return socket_.is_open();
  }

  // Called on the socket executor by the client or server.
  void send(const std::vector<uint8_t>& data) {
    push_frame([&] {
      return protocol::make_user_data_frame(data);
    },
               data.size());
  }

  void send_request(uint64_t request_id,
                    const std::vector<uint8_t>& data) {
    push_frame([&] {
      return protocol::make_request_frame(request_id, data);
    },
               data.size(), request_body_prefix_size);
  }

  void send_response(uint64_t request_id,
                     const std::vector<uint8_t>& data) {
    push_frame([&] {
      return protocol::make_response_frame(request_id, data);
    },
               data.size(), request_body_prefix_size);
  }

  void async_send_health_check() {
    asio::post(socket_.get_executor(), [self = shared_from_this()] {
      self->push_frame(protocol::make_health_check_frame);
    });
  }

private:
  friend class peer_test_access;

  static constexpr size_t request_body_prefix_size = protocol::type_size + protocol::request_id_size;

  handler_signal<handlers,
                 &handlers::ready,
                 &handlers::received,
                 &handlers::request_received,
                 &handlers::response_received,
                 &handlers::health_check_response_received,
                 &handlers::transport_closed,
                 &handlers::error_occurred,
                 &handlers::closed>
      notifications_;
  signal_slot::scoped_connection subscription_;

  // This method is executed in `io_ctx_thread_`.
  void start_heartbeat_timer() {
    heartbeat_timer_.expires_after(normalize_scheduling_interval(options_.common_parameters.heartbeat_interval));

    heartbeat_timer_.async_wait([self = shared_from_this()](const auto& error_code) {
      if (!error_code &&
          self->socket_.is_open()) {
        self->push_frame(protocol::make_heartbeat_frame);
        if (self->socket_.is_open()) {
          self->start_heartbeat_timer();
        }
      }
    });
  }

  // This method is executed in `io_ctx_thread_`.
  void refresh_heartbeat_deadline() {
    heartbeat_deadline_.start(options_.common_parameters.heartbeat_timeout, [self = shared_from_this()] {
      self->handle_error(asio::error::timed_out);
    });
  }

  // This method is executed in `io_ctx_thread_`.
  void start_ready_deadline() {
    ready_deadline_.start(std::chrono::milliseconds(100), [self = shared_from_this()] {
      self->ensure_ready();
    });
  }

  // This method is executed in `io_ctx_thread_`.
  void ensure_ready() {
    if (ready_) {
      return;
    }

    ready_ = true;
    ready_deadline_.cancel();

    enqueue_to_dispatcher([this] {
      notifications_.emit(&handlers::ready);
    });
  }

  // This method is executed in `io_ctx_thread_`.
  void read_header() {
    if (!socket_.is_open()) {
      return;
    }

    start_read_deadline();

    asio::async_read(
        socket_,
        asio::buffer(read_header_),
        [self = shared_from_this()](auto&& error_code,
                                    auto bytes_transferred) {
          if (!self->socket_.is_open()) {
            return;
          }
          self->read_deadline_.cancel();

          if (error_code) {
            if (error_code == asio::error::eof &&
                bytes_transferred == 0) {
              self->close();
              return;
            }

            self->handle_error(error_code);
            return;
          }

          if (bytes_transferred != protocol::header_size) {
            self->handle_error(asio::error::message_size);
            return;
          }

          const auto body_size = protocol::decode_uint32(self->read_header_);
          const auto max_payload_size = self->options_.common_parameters.max_message_size;
          if (body_size < protocol::type_size ||
              (body_size > request_body_prefix_size && body_size - request_body_prefix_size > max_payload_size)) {
            self->handle_error(asio::error::message_size);
            return;
          }

          self->read_body_.resize(body_size);
          self->read_body();
        });
  }

  // This method is executed in `io_ctx_thread_`.
  void read_body() {
    start_read_deadline();

    asio::async_read(
        socket_,
        asio::buffer(read_body_),
        [self = shared_from_this()](auto&& error_code,
                                    auto bytes_transferred) {
          if (!self->socket_.is_open()) {
            return;
          }
          self->read_deadline_.cancel();

          if (error_code) {
            self->handle_error(error_code);
            return;
          }

          if (bytes_transferred != self->read_body_.size()) {
            self->handle_error(asio::error::message_size);
            return;
          }

          self->refresh_heartbeat_deadline();

          auto type = static_cast<protocol::message_type>(self->read_body_[0]);
          switch (type) {
            case protocol::message_type::heartbeat:
              break;

            case protocol::message_type::user_data: {
              self->ensure_ready();

              if (self->read_body_.size() - protocol::type_size > self->options_.common_parameters.max_message_size) {
                self->handle_error(asio::error::message_size);
                return;
              }

              not_null_shared_ptr_t<const std::vector<uint8_t>> v(std::make_shared<const std::vector<uint8_t>>(std::begin(self->read_body_) + protocol::type_size,
                                                                                                               std::end(self->read_body_)));
              self->enqueue_to_dispatcher([p = self.get(), v] {
                p->notifications_.emit(&handlers::received, v);
              });
              break;
            }

            case protocol::message_type::request:
            case protocol::message_type::response: {
              self->ensure_ready();

              if (self->read_body_.size() < request_body_prefix_size ||
                  self->read_body_.size() - request_body_prefix_size > self->options_.common_parameters.max_message_size) {
                self->handle_error(asio::error::message_size);
                return;
              }

              auto request_id = protocol::decode_uint64(self->read_body_,
                                                        protocol::type_size);
              auto begin = std::begin(self->read_body_) + request_body_prefix_size;
              auto end = std::end(self->read_body_);

              if (type == protocol::message_type::request) {
                not_null_shared_ptr_t<const std::vector<uint8_t>> v(std::make_shared<const std::vector<uint8_t>>(begin, end));
                self->enqueue_to_dispatcher([p = self.get(), request_id, v] {
                  p->notifications_.emit(&handlers::request_received, request_id,
                                         v);
                });
              } else {
                not_null_shared_ptr_t<std::vector<uint8_t>> v(std::make_shared<std::vector<uint8_t>>(begin, end));
                self->notifications_.emit(&handlers::response_received, request_id, v);
              }
              break;
            }

            case protocol::message_type::health_check:
              if (self->ready_) {
                self->handle_error(asio::error::operation_not_supported);
              } else {
                self->close_after_write_ = true;
                self->push_frame(protocol::make_health_check_response_frame);
              }
              return;

            case protocol::message_type::health_check_response:
              self->notifications_.emit(&handlers::health_check_response_received);
              break;

            default:
              self->handle_error(asio::error::invalid_argument);
              return;
          }

          self->read_header();
        });
  }

  // This method is executed in `io_ctx_thread_`.
  void start_read_deadline() {
    read_deadline_.start(options_.common_parameters.read_timeout, [self = shared_from_this()] {
      self->handle_error(asio::error::timed_out);
    });
  }

  // This method is executed in `io_ctx_thread_`.
  template <typename MakeFrame>
  void push_frame(MakeFrame make_frame, size_t payload_size = 0, size_t body_prefix_size = protocol::type_size) {
    if (!socket_.is_open()) {
      return;
    }

    // The length field covers the body. Check before encoding or copying the payload.
    constexpr auto max_body_size = std::min<size_t>(std::numeric_limits<uint32_t>::max(),
                                                    std::numeric_limits<size_t>::max() - protocol::header_size);
    if (payload_size > options_.common_parameters.max_message_size ||
        payload_size > max_body_size - body_prefix_size ||
        write_queue_.size() >= options_.common_parameters.max_send_queue_size) {
      handle_error(asio::error::no_buffer_space);
      return;
    }

    auto was_empty = write_queue_.empty();
    write_queue_.push_back(make_frame());

    if (was_empty) {
      write();
    }
  }

  // This method is executed in `io_ctx_thread_`.
  void write() {
    if (!socket_.is_open() ||
        write_queue_.empty()) {
      return;
    }

    write_deadline_.start(options_.common_parameters.write_timeout, [self = shared_from_this()] {
      self->handle_error(asio::error::timed_out);
    });

    asio::async_write(
        socket_,
        asio::buffer(write_queue_.front()),
        [self = shared_from_this()](auto&& error_code,
                                    auto) {
          self->write_deadline_.cancel();

          if (error_code) {
            self->handle_error(error_code);
            return;
          }

          self->write_queue_.pop_front();

          if (self->write_queue_.empty() &&
              self->close_after_write_) {
            self->close();
            return;
          }

          self->write();
        });
  }

  // This method is executed in `io_ctx_thread_`.
  void handle_error(const asio::error_code& error_code) {
    if (!socket_.is_open() || error_code == asio::error::operation_aborted) {
      return;
    }

    enqueue_to_dispatcher([this, error_code] {
      notifications_.emit(&handlers::error_occurred, error_code);
    });

    close(error_code);
  }

  // This method is executed in `io_ctx_thread_`.
  void close(const asio::error_code& request_error = asio::error::connection_reset) {
    const auto socket_was_open = socket_.is_open();

    // Cancel the timers even if the socket has already been closed.
    // Otherwise, the io_context can remain alive until a timer such as the
    // heartbeat deadline expires, causing client/server destruction to block
    // while joining the io_context thread.
    close_socket();

    if (socket_was_open) {
      notifications_.emit(&handlers::transport_closed, request_error);
      enqueue_to_dispatcher([this] {
        notifications_.emit(&handlers::closed);
      });
    }
  }

  // This method is executed in `io_ctx_thread_`.
  void close_socket() {
    closed_on_executor_ = true;

    asio::error_code error_code;
    ready_deadline_.cancel();
    heartbeat_timer_.cancel();
    heartbeat_deadline_.cancel();
    read_deadline_.cancel();
    write_deadline_.cancel();
    socket_.cancel(error_code);
    socket_.close(error_code);
  }

  asio::local::stream_protocol::socket socket_;
  common_options options_;

  std::atomic_bool closed_on_executor_{false};
  bool ready_{false};
  bool close_after_write_{false};
  operation_deadline ready_deadline_{socket_.get_executor()};
  asio::steady_timer heartbeat_timer_{socket_.get_executor()};
  operation_deadline heartbeat_deadline_{socket_.get_executor()};
  operation_deadline read_deadline_{socket_.get_executor()};
  operation_deadline write_deadline_{socket_.get_executor()};
  std::array<uint8_t, protocol::header_size> read_header_;
  std::vector<uint8_t> read_body_;
  std::deque<std::vector<uint8_t>> write_queue_;
};

} // namespace pqrs::unix_domain_stream::impl
