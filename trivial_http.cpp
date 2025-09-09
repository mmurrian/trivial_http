/*
 * This work is dedicated to the public domain under the Creative Commons Zero
 * v1.0 Universal (CC0 1.0) Public Domain Dedication. To the extent possible
 * under law, the author(s) have waived all copyright and related or neighboring
 * rights to this work. You may use, copy, modify, distribute, and perform this
 * work for any purpose without restriction, even for commercial purposes,
 * without asking permission. The work is provided "as is" with no warranties of
 * any kind, express or implied, including but not limited to fitness for a
 * particular purpose or non-infringement. The author(s) disclaim all liability
 * for any damages, losses, or consequences arising from the use of this work,
 * to the fullest extent permitted by law. For full CC0 1.0 details, see:
 * https://creativecommons.org/publicdomain/zero/1.0/
 */

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <unistd.h>

#include <array>
#include <atomic>
#include <cerrno>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <span>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

struct BookTicker {
  // In actual application, these can't be std::string_view because the data
  // wouldn't actually be populated with static strings! But app-rust does the
  // Rust-equivalent to this, so fair is fair.
  std::string_view symbol;
  std::string_view bidPrice;
  std::string_view bidQty;
  std::string_view askPrice;
  std::string_view askQty;
};

// A full third-party JSON library isn't needed to serialize simple, static data
// structures.
void to_json(const std::vector<BookTicker>& data_array, std::string& json) {
  json.assign("[");
  for (size_t i = 0; i < data_array.size(); ++i) {
    if (i > 0) json.append(", ");
    const auto& data = data_array[i];
    json.append(R"({ "symbol": ")")
        .append(data.symbol)
        .append(R"(", "bidPrice": ")")
        .append(data.bidPrice)
        .append(R"(", "bidQty": ")")
        .append(data.bidQty)
        .append(R"(", "askPrice": ")")
        .append(data.bidPrice)
        .append(R"(", "askQty": ")")
        .append(data.askQty)
        .append(R"(" })");
  }
  json.append("]");
}

#define SYSCALL_NO_INTR(command)              \
  [&]() {                                     \
    int retval;                               \
    do {                                      \
      retval = command;                       \
    } while (retval == -1 && errno == EINTR); \
    return retval;                            \
  }()

[[nodiscard]] bool accept_pending_clients(const int listen_socket_fd,
                                          const int epoll_fd) {
  for (;;) {
    const int client_socket_fd =
        SYSCALL_NO_INTR(accept(listen_socket_fd, nullptr, nullptr));
    if (client_socket_fd == -1) {
      if (errno == EAGAIN || errno == EWOULDBLOCK) break;

      perror("accept");
      return false;
    }

    const int flags_prior =
        SYSCALL_NO_INTR(fcntl(client_socket_fd, F_GETFL, 0));
    if (flags_prior == -1) {
      perror("fcntl F_GETFL");
      return false;
    }

    const int success = SYSCALL_NO_INTR(
        fcntl(client_socket_fd, F_SETFL, flags_prior | O_NONBLOCK));
    if (success != 0) {
      perror("fctnl F_SETFL");
      return false;
    }

    struct epoll_event event {};
    event.events = EPOLLIN | EPOLLET;
    event.data.fd = client_socket_fd;
    if (epoll_ctl(epoll_fd, EPOLL_CTL_ADD, client_socket_fd, &event) == -1) {
      perror("epoll_ctl EPOLL_CTL_ADD client_socket_fd");
      SYSCALL_NO_INTR(close(client_socket_fd));
    }
  }

  return true;
}

void drop_client(const int epoll_fd, const int client_socket_fd) {
  epoll_ctl(epoll_fd, EPOLL_CTL_DEL, client_socket_fd, nullptr);
  SYSCALL_NO_INTR(close(client_socket_fd));
}

void handle_http_request(const std::string_view request, bool& keep_alive,
                         std::string& body, std::string& response) {
  keep_alive = true;
  if (request.find("HTTP/1.0") != std::string::npos) {
    keep_alive = request.find("Connection: keep-alive") != std::string::npos;
  } else if (request.find("Connection: close") != std::string::npos) {
    keep_alive = false;
  }

  static const std::string_view expected_request =
      "GET /api/v3/ticker/bookTicker";
  if (request.substr(0, expected_request.size()) == expected_request) {
    // I kept this equivalent to app-rust. This would obviously be different (in
    // several ways) in actual application.
    std::vector<BookTicker> data_array;
    data_array.reserve(2);
    data_array.push_back(
        {"LTCBTC", "4.00000000", "431.00000000", "4.00000200", "9.00000000"});
    data_array.push_back({"ETHBTC", "0.07946700", "49.00000000",
                          "100000.00000000", "1000.00000000"});

    to_json(data_array, body);
    response
        .assign(
            "HTTP/1.1 200 OK\r\n"
            "Content-Type: application/json\r\n"
            "Content-Length: ")
        .append(std::to_string(body.size()))
        .append(keep_alive ? "\r\nConnection: keep-alive\r\n\r\n"
                           : "\r\nConnection: close\r\n\r\n")
        .append(body);
  } else {
    static const std::string_view not_found = "Not Found";
    response
        .assign(
            "HTTP/1.1 404 Not Found\r\n"
            "Content-Type: text/plain\r\n"
            "Content-Length: ")
        .append(std::to_string(not_found.size()))
        .append(keep_alive ? "\r\nConnection: keep-alive\r\n\r\n"
                           : "\r\nConnection: close\r\n\r\n")
        .append(not_found);
  }
}

void write_to_client(const int epoll_fd, const int client_socket_fd,
                     const std::string& response) {
  size_t bytes_sent_total = 0;
  while (bytes_sent_total < response.size()) {
    const int bytes_sent = SYSCALL_NO_INTR(
        send(client_socket_fd, response.data() + bytes_sent_total,
             response.size() - bytes_sent_total, MSG_NOSIGNAL));
    if (bytes_sent == -1) {
      if (errno == EAGAIN || errno == EWOULDBLOCK) continue;

      perror("send");
      drop_client(epoll_fd, client_socket_fd);
      return;
    }

    bytes_sent_total += bytes_sent;
  }
}

template <size_t extent>
[[nodiscard]] std::string_view read_from_client(
    const int epoll_fd, const int client_socket_fd,
    std::span<char, extent> read_buf) {
  int bytes_read = SYSCALL_NO_INTR(
      read(client_socket_fd, read_buf.data(), read_buf.size() * sizeof(char)));
  if (bytes_read == -1) {
    if (errno != EAGAIN && errno != EWOULDBLOCK) {
      drop_client(epoll_fd, client_socket_fd);
    }
    bytes_read = 0;
  } else if (bytes_read == 0) {
    // End of file signifies a clean disconnection
    drop_client(epoll_fd, client_socket_fd);
  }
  return {read_buf.data(), static_cast<size_t>(bytes_read)};
}

static std::atomic_flag g_stop_flag;
void signal_handler(int /*sig_num*/) { g_stop_flag.test_and_set(); }

void event_loop(const int listen_socket_fd, const int epoll_fd) {
  constexpr int BUFFER_SIZE = 65536;
  std::vector<char> read_buffer(BUFFER_SIZE);
  std::span<char, BUFFER_SIZE> read_buffer_span(read_buffer.data(),
                                                BUFFER_SIZE);
  std::array<epoll_event, 64> events{};
  std::string scratch;
  std::string response;

  while (!g_stop_flag.test()) {
    const int num_events = SYSCALL_NO_INTR(
        epoll_wait(epoll_fd, events.data(), events.size(), 100));
    if (num_events < 0) {
      perror("epoll_wait");
      return;
    }

    for (const auto& event :
         std::span{events.data(), static_cast<size_t>(num_events)}) {
      if (event.data.fd != listen_socket_fd) [[likely]] {
        if (event.events & (EPOLLERR | EPOLLHUP)) [[unlikely]] {
          drop_client(epoll_fd, event.data.fd);
        } else if (event.events & EPOLLIN) [[likely]] {
          const int client_socket_fd = event.data.fd;
          const std::string_view request =
              read_from_client(epoll_fd, client_socket_fd, read_buffer_span);
          if (request.empty()) [[unlikely]]
            continue;

          bool keep_alive = false;
          handle_http_request(request, keep_alive, scratch, response);
          write_to_client(epoll_fd, client_socket_fd, response);
          if (!keep_alive) drop_client(epoll_fd, client_socket_fd);
        }
      } else if (!accept_pending_clients(listen_socket_fd, epoll_fd)) {
        return;
      }
    }
  }
}

int main(int /*argc*/, char* /*argv*/[]) {
  std::signal(SIGTERM, signal_handler);
  std::signal(SIGINT, signal_handler);
  std::signal(SIGHUP, signal_handler);

  const int epoll_fd = epoll_create1(0);
  if (epoll_fd == -1) {
    perror("epoll_create1");
    return EXIT_FAILURE;
  }

  const int listen_socket_fd = socket(AF_INET, SOCK_STREAM, 0);

  struct sockaddr_in serv_addr {};
  serv_addr.sin_family = AF_INET;
  serv_addr.sin_addr.s_addr = htonl(INADDR_ANY);
  serv_addr.sin_port = htons(8080);

  if (bind(listen_socket_fd, (struct sockaddr*)&serv_addr, sizeof(serv_addr)) ==
      -1) {
    perror("bind");
    return EXIT_FAILURE;
  }

  if (listen(listen_socket_fd, SOMAXCONN) == -1) {
    perror("listen");
    return EXIT_FAILURE;
  }

  if (const int enable = 1;
      setsockopt(listen_socket_fd, SOL_SOCKET, SO_REUSEADDR, &enable,
                 sizeof(int)) == -1) {
    perror("setsetopt");
    return EXIT_FAILURE;
  }

  const int flags_prior = SYSCALL_NO_INTR(fcntl(listen_socket_fd, F_GETFL, 0));
  if (flags_prior == -1) {
    perror("fcntl F_GETFL");
    return EXIT_FAILURE;
  }
  if (SYSCALL_NO_INTR(
          fcntl(listen_socket_fd, F_SETFL, flags_prior | O_NONBLOCK)) != 0) {
    perror("fcntl F_SETFL");
    return EXIT_FAILURE;
  }

  struct epoll_event event {};
  event.events = EPOLLIN | EPOLLET;
  event.data.fd = listen_socket_fd;
  if (epoll_ctl(epoll_fd, EPOLL_CTL_ADD, listen_socket_fd, &event) == -1) {
    perror("epoll_ctl");
    return EXIT_FAILURE;
  }

  std::vector<std::thread> threads;
  for (size_t i = 0; i < 2; ++i) {
    threads.emplace_back([listen_socket_fd, epoll_fd]() {
      event_loop(listen_socket_fd, epoll_fd);
    });
  }

  for (auto& thread : threads)
    if (thread.joinable()) thread.join();

  return EXIT_SUCCESS;
}