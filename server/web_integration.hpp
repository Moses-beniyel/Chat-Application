#pragma once

// HTTP + WebSocket adapter for the existing C++ chat server.
// Include this file in main.cpp AFTER the existing authentication, Kafka,
// Redis, MySQL and TCP chat functions, and BEFORE main().
// Requires Boost.Beast, Boost.Asio and nlohmann/json.hpp.

#include <boost/beast/core.hpp>
#include <boost/beast/http.hpp>
#include <boost/beast/websocket.hpp>
#include <boost/asio.hpp>
#include <nlohmann/json.hpp>
#include <memory>
#include <random>
#include <unordered_set>

namespace chatweb
{
    namespace beast = boost::beast;
    namespace http = beast::http;
    namespace websocket = beast::websocket;
    namespace net = boost::asio;
    using tcp = net::ip::tcp;
    using json = nlohmann::json;

    struct WebClient
    {
        std::string username;
        websocket::stream<tcp::socket> stream;
        std::mutex writeMutex;
        std::atomic<bool> alive{true};
        explicit WebClient(tcp::socket &&socket) : stream(std::move(socket)) {}

        bool send(const json &value)
        {
            std::lock_guard<std::mutex> lock(writeMutex);
            if (!alive)
                return false;
            try
            {
                stream.text(true);
                stream.write(net::buffer(value.dump()));
                return true;
            }
            catch (...)
            {
                alive = false;
                return false;
            }
        }
    };

    struct BrowserSession
    {
        std::string username;
        std::chrono::system_clock::time_point expires;
    };

    inline std::mutex clientsMutex;
    inline std::vector<std::shared_ptr<WebClient>> clients;
    inline std::mutex sessionsMutex;
    inline std::unordered_map<std::string, BrowserSession> sessions;
    inline std::atomic<bool> running{true};
    inline std::unique_ptr<net::io_context> ioc;
    inline std::unique_ptr<tcp::acceptor> acceptor;

    inline std::string makeToken()
    {
        std::array<unsigned char, 32> bytes{};
        if (BCryptGenRandom(nullptr, bytes.data(), static_cast<ULONG>(bytes.size()),
                            BCRYPT_USE_SYSTEM_PREFERRED_RNG) < 0)
            return {};
        return toHex(bytes.data(), bytes.size());
    }

    inline void saveSession(const std::string &token, const std::string &username)
    {
        {
            std::lock_guard<std::mutex> lock(sessionsMutex);
            sessions[token] = {username, std::chrono::system_clock::now() + std::chrono::hours(24)};
        }
        std::lock_guard<std::mutex> lock(redisMutex);
        if (redisClient && !redisClient->err)
        {
            redisReply *r = static_cast<redisReply *>(redisCommand(
                redisClient, "SETEX chatapp:session:%s 86400 %s", token.c_str(), username.c_str()));
            if (r)
                freeReplyObject(r);
        }
    }

    inline std::string getSessionUser(const std::string &token)
    {
        if (token.empty())
            return {};
        {
            std::lock_guard<std::mutex> lock(redisMutex);
            if (redisClient && !redisClient->err)
            {
                redisReply *r = static_cast<redisReply *>(redisCommand(
                    redisClient, "GET chatapp:session:%s", token.c_str()));
                if (r)
                {
                    std::string user;
                    if (r->type == REDIS_REPLY_STRING)
                        user.assign(r->str, r->len);
                    freeReplyObject(r);
                    if (!user.empty())
                        return user;
                }
            }
        }
        std::lock_guard<std::mutex> lock(sessionsMutex);
        auto it = sessions.find(token);
        if (it == sessions.end())
            return {};
        if (it->second.expires < std::chrono::system_clock::now())
        {
            sessions.erase(it);
            return {};
        }
        return it->second.username;
    }

    inline void deleteSession(const std::string &token)
    {
        {
            std::lock_guard<std::mutex> lock(sessionsMutex);
            sessions.erase(token);
        }
        std::lock_guard<std::mutex> lock(redisMutex);
        if (redisClient && !redisClient->err)
        {
            redisReply *r = static_cast<redisReply *>(redisCommand(
                redisClient, "DEL chatapp:session:%s", token.c_str()));
            if (r)
                freeReplyObject(r);
        }
    }

    inline std::string cookieValue(const std::string &cookieHeader, const std::string &name)
    {
        std::istringstream in(cookieHeader);
        std::string part;
        while (std::getline(in, part, ';'))
        {
            auto first = part.find_first_not_of(' ');
            if (first == std::string::npos)
                continue;
            part.erase(0, first);
            const std::string prefix = name + "=";
            if (part.rfind(prefix, 0) == 0)
                return part.substr(prefix.size());
        }
        return {};
    }

    inline http::response<http::string_body> response(
        http::status status, unsigned version, const json &body,
        const std::string &extraHeader = {})
    {
        http::response<http::string_body> res{status, version};
        res.set(http::field::server, "ChatApplication-Cpp");
        res.set(http::field::content_type, "application/json; charset=utf-8");
        res.keep_alive(false);
        res.body() = body.dump();
        if (!extraHeader.empty())
            res.insert(http::field::set_cookie, extraHeader);
        res.prepare_payload();
        return res;
    }

    inline bool authenticateBrowser(const std::string &action,
                                    const std::string &username,
                                    const std::string &password,
                                    std::string &error)
    {
        if (!validAuthFields(username, password))
        {
            error = "Username or password format is invalid. Password must be 8-64 characters.";
            return false;
        }
        std::string record;
        bool exists = false;
        if (action == "register")
        {
            bool redisExists = redisGetPasswordRecord(username, record);
            bool dbOk = mysqlGetPasswordRecord(username, record, exists);
            if (redisExists || (dbOk && exists))
            {
                error = "Username already exists.";
                return false;
            }
            if (!makePasswordRecord(password, record))
            {
                error = "Password hashing failed.";
                return false;
            }
            if (!mysqlInsertUser(username, record))
            {
                error = "Account creation failed. Check MySQL/ODBC.";
                return false;
            }
            redisSetPasswordRecord(username, record);
            return true;
        }
        if (action != "login")
        {
            error = "Unsupported authentication action.";
            return false;
        }
        if (!redisGetPasswordRecord(username, record))
        {
            if (!mysqlGetPasswordRecord(username, record, exists) || !exists)
            {
                error = "Invalid username or password.";
                return false;
            }
            redisSetPasswordRecord(username, record);
        }
        if (!verifyPasswordRecord(password, record))
        {
            error = "Invalid username or password.";
            return false;
        }
        return true;
    }

    inline std::string sessionFromRequest(const http::request<http::string_body> &req)
    {
        const auto cookieHeader = req[http::field::cookie];

        const std::string cookieString(
            cookieHeader.data(),
            cookieHeader.size());

        return cookieValue(cookieString, "chat_session");
    }

    inline void sendJsonError(tcp::socket &socket, unsigned version,
                              http::status status, const std::string &message)
    {
        auto res = response(status, version, json{{"success", false}, {"error", message}});
        http::write(socket, res);
    }

    inline json loadRecentMessages()
    {
        SQLHENV env = SQL_NULL_HENV;
        SQLHDBC dbc = SQL_NULL_HDBC;
        SQLHSTMT stmt = SQL_NULL_HSTMT;
        json rows = json::array();
        bool connected = false;
        do
        {
            if (SQLAllocHandle(SQL_HANDLE_ENV, SQL_NULL_HANDLE, &env) != SQL_SUCCESS)
                break;
            if (SQLSetEnvAttr(env, SQL_ATTR_ODBC_VERSION, (SQLPOINTER)SQL_OV_ODBC3, 0) != SQL_SUCCESS)
                break;
            if (SQLAllocHandle(SQL_HANDLE_DBC, env, &dbc) != SQL_SUCCESS)
                break;
            SQLCHAR out[1024]{};
            SQLSMALLINT outLen = 0;
            std::string connection = "DSN=" + getEnvOr("CHATAPP_DSN", "ChatAppDSN") + ";";
            if (!SQL_SUCCEEDED(SQLDriverConnectA(dbc, nullptr, (SQLCHAR *)connection.c_str(), SQL_NTS,
                                                 out, sizeof(out), &outLen, SQL_DRIVER_NOPROMPT)))
                break;
            connected = true;
            if (SQLAllocHandle(SQL_HANDLE_STMT, dbc, &stmt) != SQL_SUCCESS)
                break;
            const char *query = "SELECT UserId, Timestamp, ChatMessage FROM tbl_chatdetails ORDER BY UniqueId DESC LIMIT 100";
            if (!SQL_SUCCEEDED(SQLExecDirectA(stmt, (SQLCHAR *)query, SQL_NTS)))
                break;
            while (SQL_SUCCEEDED(SQLFetch(stmt)))
            {
                char user[64]{}, timestamp[64]{}, message[2048]{};
                SQLLEN userLen = 0, timeLen = 0, messageLen = 0;
                if (!SQL_SUCCEEDED(SQLGetData(stmt, 1, SQL_C_CHAR, user, sizeof(user), &userLen)))
                    continue;
                SQLGetData(stmt, 2, SQL_C_CHAR, timestamp, sizeof(timestamp), &timeLen);
                SQLGetData(stmt, 3, SQL_C_CHAR, message, sizeof(message), &messageLen);
                rows.push_back({{"username", user}, {"timestamp", timestamp}, {"content", message}});
            }
        } while (false);
        if (stmt != SQL_NULL_HSTMT)
            SQLFreeHandle(SQL_HANDLE_STMT, stmt);
        if (dbc != SQL_NULL_HDBC)
        {
            if (connected)
                SQLDisconnect(dbc);
            SQLFreeHandle(SQL_HANDLE_DBC, dbc);
        }
        if (env != SQL_NULL_HENV)
            SQLFreeHandle(SQL_HANDLE_ENV, env);
        std::reverse(rows.begin(), rows.end());
        return rows;
    }

    inline json loadPresence()
    {
        json users = json::array();
        std::lock_guard<std::mutex> lock(presenceMutex);
        for (const auto &item : presenceState)
            users.push_back({{"username", item.first}, {"online", item.second}});
        return users;
    }

    inline void handleHttp(tcp::socket socket)
    {
        beast::flat_buffer buffer;
        http::request<http::string_body> req;
        beast::error_code ec;
        http::read(socket, buffer, req, ec);
        if (ec)
            return;
        const auto target = req.target();
        const std::string path(target.data(), target.size());
        const unsigned version = req.version();

        if (websocket::is_upgrade(req))
        {
            if (path != "/ws")
            {
                sendJsonError(socket, version, http::status::not_found, "Unknown WebSocket route");
                return;
            }
            // const std::string origin = req[http::field::origin].to_string();
            const auto originHeader = req[http::field::origin];

            const std::string origin(
                originHeader.data(),
                originHeader.size());
            const std::string allowedOrigin = getEnvOr("CHATAPP_ALLOWED_ORIGIN", "http://localhost:5173");
            if (origin != allowedOrigin)
            {
                sendJsonError(socket, version, http::status::forbidden, "WebSocket origin is not allowed");
                return;
            }
            const std::string token = sessionFromRequest(req);
            const std::string username = getSessionUser(token);
            if (username.empty())
            {
                sendJsonError(socket, version, http::status::unauthorized, "Login required");
                return;
            }
            auto client = std::make_shared<WebClient>(std::move(socket));
            client->username = username;
            client->stream.set_option(websocket::stream_base::timeout::suggested(beast::role_type::server));
            client->stream.accept(req, ec);
            if (ec)
                return;
            {
                std::lock_guard<std::mutex> lock(clientsMutex);
                clients.push_back(client);
            }
            client->send(json{{"type", "CHAT_READY"}, {"username", username}});
            markUserOnline(username);
            deliverPendingWebMessages(username, [&client, &username](const std::string &sender,
                                                                      const std::string &content)
            {
                return client->send(json{{"type", "DIRECT_MESSAGE_RECEIVED"},
                                         {"username", sender},
                                         {"recipient", username},
                                         {"content", content}});
            });
            beast::flat_buffer incoming;
            while (running && client->alive)
            {
                incoming.clear();
                client->stream.read(incoming, ec);
                if (ec)
                    break;
                std::string raw = beast::buffers_to_string(incoming.data());
                try
                {
                    json event = json::parse(raw);
                    const std::string type = event.value("type", "");
                    if (type == "DIRECT_MESSAGE")
                    {
                        const auto payload = event.value("payload", json::object());
                        const std::string recipient = payload.value("recipient", "");
                        const std::string content = payload.value("content", "");
                        const std::string requestId = event.value("requestId", "");
                        if (!isValidUsername(recipient) || recipient == username ||
                            content.empty() || content.size() > MAX_MESSAGE_LENGTH ||
                            content.find('|') != std::string::npos ||
                            content.find('\n') != std::string::npos ||
                            content.find('\r') != std::string::npos)
                        {
                            client->send(json{{"type", "ERROR"}, {"requestId", requestId},
                                              {"message", "Invalid direct message"}});
                            continue;
                        }
                        if (!sendDirectMessage(username, recipient, content))
                        {
                            client->send(json{{"type", "ERROR"}, {"requestId", requestId},
                                              {"message", "Direct message could not be delivered"}});
                            continue;
                        }
                        client->send(json{{"type", "MESSAGE_ACK"}, {"requestId", requestId},
                                          {"status", "ACCEPTED"}});
                    }
                    else if (type == "MESSAGE_SEND")
                    {
                        const auto payload = event.value("payload", json::object());
                        const std::string content = payload.value("content", "");
                        const std::string requestId = event.value("requestId", "");
                        if (content.empty() || content.size() > MAX_MESSAGE_LENGTH ||
                            content.find('\n') != std::string::npos || content.find('\r') != std::string::npos)
                        {
                            client->send(json{{"type", "ERROR"}, {"requestId", requestId}, {"message", "Invalid message"}});
                            continue;
                        }
                        if (!publishToKafka(username, content))
                        {
                            client->send(json{{"type", "ERROR"}, {"requestId", requestId}, {"message", "Message could not be queued"}});
                            continue;
                        }
                        broadcastMessage(username, content);
                        client->send(json{{"type", "MESSAGE_ACK"}, {"requestId", requestId}, {"status", "ACCEPTED"}});
                    }
                    else if (type == "PING")
                    {
                        markUserOnline(username);
                        client->send(json{{"type", "PONG"}});
                    }
                    else if (type == "TYPING_START" || type == "TYPING_STOP")
                    {
                        const auto payload = event.value("payload", json::object());
                        const std::string conversationId = payload.value("conversationId", "general");
                        std::lock_guard<std::mutex> lock(clientsMutex);
                        for (const auto &other : clients)
                            if (other != client && other->alive)
                                other->send(json{{"type", "TYPING_UPDATE"}, {"username", username}, {"typing", type == "TYPING_START"}, {"conversationId", conversationId}});
                    }
                }
                catch (const std::exception &)
                {
                    client->send(json{{"type", "ERROR"}, {"message", "Malformed JSON event"}});
                }
            }
            client->alive = false;
            {
                std::lock_guard<std::mutex> lock(clientsMutex);
                clients.erase(std::remove(clients.begin(), clients.end(), client), clients.end());
            }
            bool stillConnected = false;
            {
                std::lock_guard<std::mutex> lock(clientsMutex);
                for (const auto &other : clients)
                    if (other->username == username)
                        stillConnected = true;
            }
            {
                std::lock_guard<std::mutex> lock(::clientsMutex);
                for (const auto &tcpClient : connectedClients)
                    if (tcpClient.username == username)
                        stillConnected = true;
            }
            if (!stillConnected)
                markUserOffline(username);
            return;
        }

        if (req.method() == http::verb::get && path == "/api/health")
        {
            auto res = response(http::status::ok, version,
                                json{{"status", "running"}, {"server", "C++ Chat Server"}, {"http", true}, {"websocket", true}, {"legacyTcpPort", PORT}, {"legacyUdpPort", UDP_PORT}});
            http::write(socket, res);
        }
        else if (req.method() == http::verb::post &&
                 (path == "/api/auth/login" || path == "/api/auth/register"))
        {
            try
            {
                json body = json::parse(req.body());
                const std::string username = body.value("username", "");
                const std::string password = body.value("password", "");
                std::string error;
                const std::string action = path == "/api/auth/login" ? "login" : "register";
                if (!authenticateBrowser(action, username, password, error))
                {
                    auto res = response(http::status::unauthorized, version,
                                        json{{"success", false}, {"error", error}});
                    http::write(socket, res);
                }
                else
                {
                    const std::string token = makeToken();
                    if (token.empty())
                    {
                        sendJsonError(socket, version, http::status::internal_server_error, "Session creation failed");
                        return;
                    }
                    saveSession(token, username);
                    const bool secureCookie = getEnvOr("CHATAPP_COOKIE_SECURE", "0") == "1";
                    const std::string cookie = "chat_session=" + token + "; Path=/; HttpOnly; SameSite=Lax; Max-Age=86400" + (secureCookie ? "; Secure" : "");
                    auto res = response(http::status::ok, version,
                                        json{{"success", true}, {"username", username}}, cookie);
                    http::write(socket, res);
                }
            }
            catch (...)
            {
                sendJsonError(socket, version, http::status::bad_request, "Invalid JSON body");
            }
        }
        else if (req.method() == http::verb::post && path == "/api/auth/logout")
        {
            deleteSession(sessionFromRequest(req));
            auto res = response(http::status::ok, version, json{{"success", true}});
            res.insert(http::field::set_cookie, "chat_session=; Path=/; HttpOnly; SameSite=Lax; Max-Age=0");
            http::write(socket, res);
        }
        else if (req.method() == http::verb::get && path == "/api/users/me")
        {
            const std::string username = getSessionUser(sessionFromRequest(req));
            if (username.empty())
                sendJsonError(socket, version, http::status::unauthorized, "Login required");
            else
            {
                auto res = response(http::status::ok, version, json{{"username", username}});
                http::write(socket, res);
            }
        }
        else if (req.method() == http::verb::get && path == "/api/conversations")
        {
            const std::string username = getSessionUser(sessionFromRequest(req));
            if (username.empty())
                sendJsonError(socket, version, http::status::unauthorized, "Login required");
            else
            {
                json conversations = json::array();
                conversations.push_back(json{{"id", "general"}, {"name", "General"}, {"type", "group"}});
                auto res = response(http::status::ok, version, json{{"conversations", conversations}});
                http::write(socket, res);
            }
        }
        else if (req.method() == http::verb::get && path == "/api/messages")
        {
            const std::string username = getSessionUser(sessionFromRequest(req));
            if (username.empty())
                sendJsonError(socket, version, http::status::unauthorized, "Login required");
            else
            {
                auto res = response(http::status::ok, version, json{{"messages", loadRecentMessages()}});
                http::write(socket, res);
            }
        }
        else if (req.method() == http::verb::get && path == "/api/presence")
        {
            const std::string username = getSessionUser(sessionFromRequest(req));
            if (username.empty())
                sendJsonError(socket, version, http::status::unauthorized, "Login required");
            else
            {
                auto res = response(http::status::ok, version, json{{"users", loadPresence()}});
                http::write(socket, res);
            }
        }
        else
        {
            sendJsonError(socket, version, http::status::not_found, "Route not found");
        }
        socket.shutdown(tcp::socket::shutdown_both, ec);
        socket.close(ec);
    }

    inline void runHttpServer(unsigned short port = 8081)
    {
        try
        {
            net::io_context context{1};
            tcp::acceptor listener{context, tcp::endpoint(tcp::v4(), port)};
            listener.set_option(net::socket_base::reuse_address(true));
            std::cout << "HTTP/WebSocket server listening on port " << port << "\n";
            while (running && serverRunning)
            {
                tcp::socket socket{context};
                beast::error_code ec;
                listener.accept(socket, ec);
                if (ec)
                {
                    if (running && serverRunning)
                        std::cerr << "Web accept: " << ec.message() << '\n';
                    continue;
                }
                std::thread(handleHttp, std::move(socket)).detach();
            }
        }
        catch (const std::exception &e)
        {
            std::cerr << "HTTP server failed: " << e.what() << '\n';
        }
    }

    inline void broadcast(const std::string &username, const std::string &message)
    {
        json event{{"type", "MESSAGE_RECEIVED"}, {"username", username}, {"content", message}};
        std::vector<std::shared_ptr<WebClient>> snapshot;
        {
            std::lock_guard<std::mutex> lock(clientsMutex);
            snapshot = clients;
        }
        for (const auto &client : snapshot)
            if (client->alive)
                client->send(event);
    }

    inline void broadcastPresence(const std::string &username, bool online)
    {
        json event{{"type", online ? "USER_ONLINE" : "USER_OFFLINE"}, {"username", username}};
        std::vector<std::shared_ptr<WebClient>> snapshot;
        {
            std::lock_guard<std::mutex> lock(clientsMutex);
            snapshot = clients;
        }
        for (const auto &client : snapshot)
            if (client->alive)
                client->send(event);
    }

} // namespace chatweb

// Call this from existing broadcastMessage() and broadcastPresence() functions.
inline void broadcastWebClients(const std::string &username, const std::string &message)
{
    chatweb::broadcast(username, message);
}
inline void broadcastWebPresence(const std::string &username, bool online)
{
    chatweb::broadcastPresence(username, online);
}
inline bool sendWebDirectMessage(const std::string &sender,
                                 const std::string &recipient,
                                 const std::string &message)
{
    const auto event = chatweb::json{{"type", "DIRECT_MESSAGE_RECEIVED"},
                                     {"username", sender},
                                     {"recipient", recipient},
                                     {"content", message}};
    std::vector<std::shared_ptr<chatweb::WebClient>> snapshot;
    {
        std::lock_guard<std::mutex> lock(chatweb::clientsMutex);
        for (const auto &client : chatweb::clients)
            if (client->username == recipient && client->alive)
                snapshot.push_back(client);
    }

    bool delivered = false;
    for (const auto &client : snapshot)
        delivered = client->send(event) || delivered;
    return delivered;
}
