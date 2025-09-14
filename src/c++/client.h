#pragma once

#include <asio.hpp>
#include <memory>
#include <functional>
#include <queue>
#include <string>
#include <atomic> // Добавлено для std::atomic

class Client : public std::enable_shared_from_this<Client>
{
 public:
  using MessageHandler = std::function<void(const std::string&)>;
  using ErrorHandler = std::function<void(const std::string&)>;
  using DisconnectHandler = std::function<void()>; // Добавлен обработчик отключения

  Client(asio::io_context& io_context, const std::string& host, const std::string& port);

  void connect();
  void send(const std::string& message);
  void set_message_handler(MessageHandler handler);
  void set_error_handler(ErrorHandler handler);
  void set_disconnect_handler(DisconnectHandler handler); // Новый метод
  void disconnect();

 private:
  void on_resolve(const asio::error_code& ec, asio::ip::tcp::resolver::results_type results);
  void on_connect(const asio::error_code& ec);
  void read();
  void write();

  asio::io_context& io_context_;
  asio::ip::tcp::resolver resolver_;
  asio::ip::tcp::socket socket_;

  std::string host_;
  std::string port_;

  MessageHandler message_handler_;
  ErrorHandler error_handler_;
  DisconnectHandler disconnect_handler_; // Новый обработчик

  std::queue<std::string> write_queue_;
  bool is_writing_ = false;

  static constexpr size_t buffer_size = 1024;
  char data_[buffer_size];

  std::atomic<bool> connected_{false}; // Флаг состояния подключения
  std::atomic<bool> disconnecting_{false}; // Флаг процесса отключения
};