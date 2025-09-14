#include <client.h>
#include <tools/logger/logger_storage.h>
#include <spdlog/spdlog.h>
#include <iostream>
#include <thread>
#include <csignal>

std::shared_ptr<Client> client;
asio::io_context io_context;

void signal_handler(const asio::error_code& /*ec*/, int /*signo*/)
{
  if(client) {
    client->disconnect();
  }
  io_context.stop();
  spdlog::default_logger()->warn("Client shutdown initiated");
}

void init()
{
  tools::logger_storage::build_logs(spdlog::level::level_enum::trace);
  spdlog::default_logger()->info("{}: {}", PROJECT_NAME, PROJECT_VERSION);
  spdlog::default_logger()->info("Developed by {} - {}", PROJECT_COMPANY, PROJECT_AUTHOR);
}

int main(int argc, char* argv[]) {
  if (argc != 3) {
    std::cerr << "Usage: " << argv[0] << " <host> <port>" << std::endl;
    return 1;
  }

  init();

  asio::signal_set signals(io_context, SIGINT, SIGTERM);
  signals.async_wait([](auto, auto) {
    if (client) client->disconnect();
    io_context.stop();
  });

  try {
    client = std::make_shared<Client>(io_context, argv[1], argv[2]);

    client->set_message_handler([](const std::string& msg) {
      std::cout << "Server response: " << msg << std::endl;
    });

    client->set_error_handler([](const std::string& error) {
      std::cerr << "ERROR: " << error << std::endl;
    });

    // Обработчик отключения
    client->set_disconnect_handler([]() {
      std::cout << "Disconnected from server" << std::endl;
    });

    client->connect();

    std::thread io_thread([&]() {
      try {
        io_context.run();
      } catch (const std::exception& e) {
        std::cerr << "IO context error: " << e.what() << std::endl;
      }
    });

    std::string input;
    while (true) {
      std::cout << "> ";
      if (!std::getline(std::cin, input)) break; // Проверка EOF

      if (input == "exit") break;
      if (!input.empty()) {
        client->send(input);
      }
    }

    if (client) client->disconnect();
    io_context.stop();
    if (io_thread.joinable()) io_thread.join();

  } catch (const std::exception& e) {
    std::cerr << "Exception: " << e.what() << std::endl;
    return 1;
  }

  return 0;
}