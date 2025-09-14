#include "client.h"
#include <tools/logger/logger_storage.h>
#include <spdlog/spdlog.h>
#include <cstring>

Client::Client(asio::io_context& io_context, const std::string& host, const std::string& port)
  : io_context_(io_context)
  , resolver_(io_context)
  , socket_(io_context)
  , host_(host)
  , port_(port)
{}

void Client::connect()
{
  resolver_.async_resolve(host_, port_, [self = shared_from_this()](auto ec, auto results) {
    self->on_resolve(ec, results);
  });
}

void Client::on_resolve(const asio::error_code& ec, asio::ip::tcp::resolver::results_type results)
{
  if(ec) {
    if(error_handler_)
      error_handler_("Resolve error: " + ec.message());
    return;
  }

  asio::async_connect(socket_, results, [self = shared_from_this()](auto ec, auto) {
    self->on_connect(ec);
  });
}

void Client::on_connect(const asio::error_code& ec)
{
  if(ec) {
    if(error_handler_)
      error_handler_("Connect error: " + ec.message());
    return;
  }

  connected_ = true;
  spdlog::get("Client")->info("Connected to {}:{}", host_, port_);
  read();
}

void Client::send(const std::string& message) {
  asio::post(io_context_, [self = shared_from_this(), message]() {
    if (!self->connected_ || self->disconnecting_) {
      spdlog::get("Client")->warn("Trying to send when disconnected or disconnecting");
      return;
    }

    self->write_queue_.push(message);
    if (!self->is_writing_) {
      self->write();
    }
  });
}

void Client::write() {
  if (write_queue_.empty()) {
    is_writing_ = false;
    return;
  }

  if (!connected_ || disconnecting_) {
    spdlog::get("Client")->debug("Aborting write - not connected");
    while (!write_queue_.empty()) write_queue_.pop();
    is_writing_ = false;
    return;
  }

  is_writing_ = true;
  const std::string& message = write_queue_.front();

  asio::async_write(socket_, asio::buffer(message),
                    [self = shared_from_this()](auto ec, size_t bytes_written) {
                      if (ec) {
                        if (!self->disconnecting_) {
                          if (self->error_handler_) {
                            self->error_handler_("Write error: " + ec.message());
                          }
                          self->disconnect();
                        }
                        return;
                      }

                      spdlog::get("Client")->debug("Sent {} bytes", bytes_written);
                      self->write_queue_.pop();

                      if (self->connected_ && !self->disconnecting_) {
                        self->write();
                      } else {
                        self->is_writing_ = false;
                      }
                    });
}

void Client::read() {
  auto self(shared_from_this());
  socket_.async_read_some(asio::buffer(data_, buffer_size),
                          [this, self](asio::error_code ec, size_t bytes_read) {
                            if (disconnecting_) return;

                            if (!ec) {
                              std::string message(data_, bytes_read);
                              spdlog::get("Client")->debug("Received {} bytes", bytes_read);

                              if (message_handler_) {
                                message_handler_(message);
                              }

                              if (connected_ && !disconnecting_) {
                                read();
                              }
                            } else {
                              if (ec != asio::error::eof && !disconnecting_) {
                                if (error_handler_) {
                                  error_handler_("Read error: " + ec.message());
                                }
                              }
                              disconnect();
                            }
                          });
}

void Client::disconnect()
{
  if (disconnecting_.exchange(true)) {
    return; // Уже в процессе отключения
  }

  asio::post(io_context_, [self = shared_from_this()]() {
    if (!self->connected_) return;

    self->connected_ = false;
    asio::error_code ec;

    // Отмена всех асинхронных операций
    self->socket_.cancel(ec);

    if (self->socket_.is_open()) {
      self->socket_.shutdown(asio::ip::tcp::socket::shutdown_both, ec);
      self->socket_.close(ec);
    }

    // Очистка очереди сообщений
    while (!self->write_queue_.empty()) {
      self->write_queue_.pop();
    }

    self->is_writing_ = false;

    spdlog::get("Client")->info("Disconnected");

    if (self->disconnect_handler_) {
      self->disconnect_handler_();
    }
  });
}

void Client::set_message_handler(MessageHandler handler) {
  message_handler_ = handler;
}

void Client::set_error_handler(ErrorHandler handler) {
  error_handler_ = handler;
}

void Client::set_disconnect_handler(DisconnectHandler handler) {
  disconnect_handler_ = handler;
}