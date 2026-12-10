#pragma once

// (C) Copyright Takayama Fumihiko 2026.
// Distributed under the Boost Software License, Version 1.0.
// (See https://www.boost.org/LICENSE_1_0.txt)

#include <cstdint>
#include <functional>
#include <memory>
#include <system_error>
#include <vector>

namespace pqrs::unix_domain_stream {

// An accepted operation entered the local submission queue. Requests report
// subsequent send or response failures through their completion handler.
enum class submission_result {
  accepted,
  // A client send or request has no active connection, or pending
  // submissions have filled the queue or triggered a pending disconnect.
  // Retry after reconnecting, using the new peer ID on a server.
  retryable,

  // Examples include a payload above the message or frame limit, a payload
  // too large for an empty submission queue, or a request when
  // max_pending_request_count is zero. An unavailable server-side peer ID
  // and a reply whose original connection is unavailable or congested are
  // also permanent failures for that submission.
  permanent_failure,
};

using peer_id = uint64_t;
using request_id = uint64_t;
using async_request_callback = std::function<void(const std::error_code&,
                                                  std::shared_ptr<std::vector<uint8_t>>)>;

} // namespace pqrs::unix_domain_stream
