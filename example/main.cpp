#include <atomic>
#include <csignal>
#include <filesystem>
#include <iostream>
#include <pqrs/unix_domain_stream.hpp>
#include <pthread.h>
#include <string_view>
#include <system_error>
#include <utility>

namespace {
class example_app final {
public:
  example_app(pqrs::not_null_shared_ptr_t<pqrs::dispatcher::dispatcher> dispatcher,
              const std::filesystem::path& server_socket_file_path,
              const pqrs::unix_domain_stream::server_options& server_options,
              const pqrs::unix_domain_stream::client_options& client_options) {
    auto server_result = pqrs::unix_domain_stream::server::make(
        dispatcher.get(),
        server_socket_file_path,
        server_options,
        [](const auto& credentials) {
          std::cout << "server verify_peer" << std::endl;
          example_app::output_peer_credentials(credentials);
          return true;
        });
    if (!server_result) {
      return;
    }
    server_ = std::move(*server_result);

    auto client_result = pqrs::unix_domain_stream::client::make(dispatcher.get(),
                                                                 server_socket_file_path,
                                                                 client_options);
    if (!client_result) {
      return;
    }
    client_ = std::move(*client_result);

    server_subscription_ = server_->connect({
        .bound = [this] {
          std::cout << "server bound" << std::endl;
          client_->async_start();
        },
        .bind_failed = [](auto&& error_code) {
          std::cout << "server bind_failed:" << error_code.message() << std::endl;
        },
        .session_started = [](const auto& context, auto&& credentials) {
          auto peer_id = context.peer.value();
          std::cout << "server session started peer_id:" << peer_id << " session_id:" << context.session << std::endl;
          example_app::output_peer_credentials(credentials);
        },
        .session_ended = [](const auto& context, const auto& error) {
          std::cout << "server session ended peer_id:" << context.peer.value()
                    << " session_id:" << context.session << " " << error.message() << std::endl;
        },
        .peer_error_occurred = [](auto peer_id, auto&& error_code) {
          std::cout << "server peer_error_occurred peer_id:" << peer_id << " " << error_code.message() << std::endl;
        },
        .received = [this](auto peer_id, auto&& buffer) {
          std::cout << "server received peer_id:" << peer_id << " size:" << buffer->size() << std::endl;
          output_received_data(*buffer);

          report_submission("server async_send", server_->async_send(peer_id, *buffer));
        },
        .request_received = [this](auto peer_id, auto request_id, auto&& buffer) {
          std::cout << "server request_received peer_id:" << peer_id << " request_id:" << request_id << " size:" << buffer->size() << std::endl;
          output_received_data(*buffer);

          auto response = make_buffer("response for ");
          response.insert(std::end(response), std::begin(*buffer), std::end(*buffer));
          report_submission("server async_respond", server_->async_respond(peer_id, request_id, response));
        },
    });

    client_subscription_ = client_->connect({
        .session_started = [this](const auto& context, const auto& credentials) {
          std::cout << "client session started session_id:" << context.session << std::endl;
          output_peer_credentials(credentials);

          if (initial_messages_sent_.exchange(true)) {
            return;
          }

          {
            std::vector<uint8_t> buffer;
            buffer.push_back('1');
            report_submission("client async_send", client_->async_send(buffer));
          }
          {
            std::vector<uint8_t> buffer;
            buffer.push_back('1');
            buffer.push_back('2');
            report_submission("client async_send", client_->async_send(buffer));
          }
          {
            std::vector<uint8_t> buffer(30 * 1024, '3');
            report_submission("client async_send", client_->async_send(buffer));
          }
          {
            report_submission("client async_send", client_->async_send(make_buffer("Type control-c to quit.")));
          }
          {
            report_submission("client async_request 1",
                              client_->async_request(make_buffer("request 1"),
                                                     [](const auto& error_code, auto response) {
                                                       output_async_request_result("client async_request 1", error_code, response);
                                                     }));
            report_submission("client async_request 2",
                              client_->async_request(make_buffer("request 2"),
                                                     [](const auto& error_code, auto response) {
                                                       output_async_request_result("client async_request 2", error_code, response);
                                                     }));
          }
        },
        .peer_verification_failed = [](auto&& credentials) {
          std::cout << "client peer_verification_failed" << std::endl;
          example_app::output_peer_credentials(credentials);
        },
        .connect_failed = [](auto&& error_code) {
          std::cout << "client connect_failed:" << error_code.message() << std::endl;
        },
        .session_ended = [](const auto& context, const auto& error) {
          std::cout << "client session ended session_id:" << context.session << " " << error.message() << std::endl;
        },
        .error_occurred = [](auto&& error_code) {
          std::cout << "client error_occurred:" << error_code.message() << std::endl;
        },
        .received = [](auto&& buffer) {
          std::cout << "client received size:" << buffer->size() << std::endl;
          example_app::output_received_data(*buffer);
        },
        .request_received = [this](auto request, auto&& buffer) {
          std::cout << "client request_received request_id:" << request.id() << " size:" << buffer->size() << std::endl;
          output_received_data(*buffer);

          auto response = make_buffer("response for ");
          response.insert(std::end(response), std::begin(*buffer), std::end(*buffer));
          report_submission("client async_respond", client_->async_respond(request, response));
        },
    });
  }

  ~example_app() {
    server_subscription_.reset();
    client_subscription_.reset();
    server_ = nullptr;
    client_ = nullptr;
  }

  [[nodiscard]] bool valid() const {
    return server_ && client_;
  }

  void async_start() {
    server_->async_start();
  }

private:
  static void report_submission(std::string_view operation, pqrs::unix_domain_stream::submission_result result) {
    using pqrs::unix_domain_stream::submission_result;

    switch (result) {
      case submission_result::accepted:
        break;
      case submission_result::retryable:
        std::cerr << operation << " can be retried after reconnecting" << std::endl;
        break;
      case submission_result::permanent_failure:
        std::cerr << operation << " was permanently rejected" << std::endl;
        break;
    }
  }

  static void output_received_data(const std::vector<uint8_t>& buffer) {
    if (!buffer.empty()) {
      std::cout << "buffer: `";
      int count = 0;
      for (const auto& c : buffer) {
        std::cout << c;
        ++count;
        if (count > 40) {
          std::cout << "... (" << buffer.size() << "bytes)";
          break;
        }
      }
      std::cout << "`";
      std::cout << std::endl;
    }
  }

  static void output_peer_credentials(const pqrs::unix_domain_stream::peer_credentials& credentials) {
    std::cout << "peer_pid: " << credentials.pid.value_or(-1) << std::endl;
    std::cout << "peer_uid: " << credentials.uid.value_or(-1) << std::endl;
    std::cout << "peer_gid: " << credentials.gid.value_or(-1) << std::endl;
  }

  static std::vector<uint8_t> make_buffer(const std::string& string) {
    return std::vector<uint8_t>(std::begin(string), std::end(string));
  }

  static void output_async_request_result(const std::string& label,
                                          const asio::error_code& error_code,
                                          std::shared_ptr<std::vector<uint8_t>> response) {
    if (error_code) {
      std::cout << label << " failed: " << error_code.message() << std::endl;
      return;
    }

    std::cout << label << " response size:" << response->size() << std::endl;
    output_received_data(*response);
  }

  std::unique_ptr<pqrs::unix_domain_stream::server> server_;
  std::unique_ptr<pqrs::unix_domain_stream::client> client_;
  std::atomic_bool initial_messages_sent_ = false;
  pqrs::signal_slot::scoped_connection server_subscription_;
  pqrs::signal_slot::scoped_connection client_subscription_;
};
} // namespace

int main() {
  // Block SIGINT before creating worker threads so the main thread can wait for it.
  sigset_t signals;
  sigemptyset(&signals);
  sigaddset(&signals, SIGINT);
  if (const auto error = pthread_sigmask(SIG_BLOCK, &signals, nullptr); error != 0) {
    std::cerr << "Could not block SIGINT: " << std::error_code(error, std::generic_category()).message() << std::endl;
    return 1;
  }

  auto time_source = std::make_shared<pqrs::dispatcher::hardware_time_source>();
  auto dispatcher = std::make_shared<pqrs::dispatcher::dispatcher>(time_source);

  std::filesystem::path server_socket_file_path("tmp/server.sock");
  std::error_code error_code;
  std::filesystem::create_directories(server_socket_file_path.parent_path(), error_code);

  pqrs::unix_domain_stream::server_options server_options{
      {
          .max_send_queue_size = 128,
      },
      {},
  };

  pqrs::unix_domain_stream::client_options client_options{
      {
          .max_send_queue_size = 128,
      },
      {},
  };

  auto app = std::make_unique<example_app>(dispatcher,
                                           server_socket_file_path,
                                           server_options,
                                           client_options);
  if (!app->valid()) {
    std::cerr << "Invalid stream options or peer verifier" << std::endl;
    app.reset();
    dispatcher->terminate();
    return 1;
  }
  app->async_start();

  int received_signal;
  const auto wait_error = sigwait(&signals, &received_signal);

  app = nullptr;

  dispatcher->terminate();
  dispatcher = nullptr;

  if (wait_error != 0) {
    std::cerr << "Could not wait for SIGINT: " << std::error_code(wait_error, std::generic_category()).message() << std::endl;
    return 1;
  }

  std::cout << "finished" << std::endl;

  return 0;
}
