
#include <iostream>
#include <algorithm>
#include <string>
#include <queue>
#include <vector>
#include <thread>
#include <mutex>
#include <condition_variable>
#include <unordered_map>
#include <chrono>
#include <atomic>
#include <cstring>
#include <fstream>
#include <sstream>
#include <cstdio>

// Winsock 2 must be included before windows.h.
#include <winsock2.h>
#include <ws2tcpip.h>
#include <windows.h>
#include <librdkafka/rdkafka.h>
#include <hiredis/hiredis.h>
#include <sql.h>
#include <sqlext.h>
#include <bcrypt.h>
#include <cstdlib>
#include <iomanip>
#include <array>
#include <functional>

constexpr int PORT = 9090;
constexpr int UDP_PORT = 9091;
constexpr int HEARTBEAT_INTERVAL_SECONDS = 5;
constexpr int OFFLINE_TIMEOUT_SECONDS = 15;
constexpr int WORKER_COUNT = 3;
constexpr int MAX_USERNAME_LENGTH = 20;
constexpr int MAX_MESSAGE_LENGTH = 1000;
constexpr int MAX_PASSWORD_LENGTH = 64;
constexpr ULONG PBKDF2_ITERATIONS = 150000;

constexpr const char* KAFKA_BROKER = "localhost:9092";
constexpr const char* KAFKA_TOPIC = "chat-messages";
constexpr const char* KAFKA_OFFLINE_TOPIC = "offline-direct-messages";

// --------------------------------------------------
// Incoming connection queue
// --------------------------------------------------
std::queue<SOCKET> clientQueue;
std::mutex queueMutex;
std::condition_variable queueCondition;

// --------------------------------------------------
// Connected clients for group chat
// --------------------------------------------------
struct ChatClient
{
    SOCKET socket;
    std::string username;
};

std::vector<ChatClient> connectedClients;
std::mutex clientsMutex;

// Persistent offline messages: recipient|sender|message per line.
const char* OFFLINE_MESSAGE_FILE = "server/offline_messages.txt";
std::mutex offlineMessagesMutex;

// UDP presence: timestamps are refreshed by authenticated TCP users' heartbeats.
std::mutex presenceMutex;
std::unordered_map<std::string, std::chrono::steady_clock::time_point> lastHeartbeat;
std::unordered_map<std::string, bool> presenceState;
std::atomic<bool> serverRunning{true};
SOCKET udpSocket = INVALID_SOCKET;

// Implemented by the HTTP/WebSocket adapter included near the bottom.
void broadcastWebClients(const std::string& username, const std::string& message);
void broadcastWebPresence(const std::string& username, bool online);
bool hasWebSocketConnection(const std::string& username);
bool sendWebDirectMessage(const std::string& sender,
                          const std::string& recipient,
                          const std::string& message);


// --------------------------------------------------
// Kafka producer
// --------------------------------------------------
rd_kafka_t* kafkaProducer = nullptr;
std::mutex kafkaMutex;

// --------------------------------------------------
// Username validation
// --------------------------------------------------
bool isValidUsername(const std::string& username)
{
    if (username.length() < 3 ||
        username.length() > MAX_USERNAME_LENGTH)
    {
        return false;
    }

    auto isLetter = [](char c)
    {
        return (c >= 'A' && c <= 'Z') ||
               (c >= 'a' && c <= 'z');
    };

    if (!isLetter(username[0]))
        return false;

    for (char c : username)
    {
        bool allowed = isLetter(c) ||
                       (c >= '0' && c <= '9') ||
                       c == '_';

        if (!allowed)
            return false;
    }

    return true;
}

// --------------------------------------------------
// Receive one line ending with newline
// --------------------------------------------------
bool receiveLine(
    SOCKET clientSocket,
    std::string& line,
    size_t maxLength)
{
    line.clear();
    char ch;

    while (true)
    {
        int received = recv(clientSocket, &ch, 1, 0);

        if (received <= 0)
            return false;

        if (ch == '\n')
        {
            if (!line.empty() && line.back() == '\r')
                line.pop_back();

            return true;
        }

        if (line.size() >= maxLength)
            return false;

        line += ch;
    }
}

// --------------------------------------------------
// Send the complete response
// --------------------------------------------------
bool sendResponse(
    SOCKET clientSocket,
    const std::string& response)
{
    size_t totalSent = 0;

    while (totalSent < response.size())
    {
        int remaining =
            static_cast<int>(response.size() - totalSent);

        int sent = send(
            clientSocket,
            response.data() + totalSent,
            remaining,
            0
        );

        if (sent == SOCKET_ERROR || sent == 0)
            return false;

        totalSent += static_cast<size_t>(sent);
    }

    return true;
}


// --------------------------------------------------
// Authentication: MySQL is permanent storage; Redis is a cache.
// Password format: pbkdf2$iterations$salt_hex$hash_hex
// Configure CHATAPP_DSN (default ChatAppDSN), REDIS_HOST and REDIS_PORT.
// --------------------------------------------------
std::mutex redisMutex;
redisContext* redisClient = nullptr;

std::string getEnvOr(const char* name, const char* fallback) {
    const char* value = std::getenv(name);
    return (value && *value) ? value : fallback;
}

std::string toHex(const unsigned char* data, size_t length) {
    std::ostringstream out;
    out << std::hex << std::setfill('0');
    for (size_t i = 0; i < length; ++i) out << std::setw(2) << (unsigned int)data[i];
    return out.str();
}

bool fromHex(const std::string& text, std::vector<unsigned char>& bytes) {
    if (text.empty() || text.size() % 2) return false;
    bytes.clear();
    for (size_t i = 0; i < text.size(); i += 2) {
        unsigned int value = 0;
        std::istringstream in(text.substr(i, 2));
        in >> std::hex >> value;
        if (in.fail() || value > 255) return false;
        bytes.push_back(static_cast<unsigned char>(value));
    }
    return true;
}

bool derivePasswordHash(const std::string& password, const std::vector<unsigned char>& salt,
                        ULONG iterations, std::vector<unsigned char>& hash) {
    BCRYPT_ALG_HANDLE algorithm = nullptr;
    if (BCryptOpenAlgorithmProvider(&algorithm, BCRYPT_SHA256_ALGORITHM, nullptr,
                                    BCRYPT_ALG_HANDLE_HMAC_FLAG) < 0) return false;
    hash.resize(32);
    NTSTATUS status = BCryptDeriveKeyPBKDF2(algorithm,
        reinterpret_cast<PUCHAR>(const_cast<char*>(password.data())),
        static_cast<ULONG>(password.size()),
        const_cast<PUCHAR>(salt.data()), static_cast<ULONG>(salt.size()),
        iterations, hash.data(), static_cast<ULONG>(hash.size()), 0);
    BCryptCloseAlgorithmProvider(algorithm, 0);
    return status >= 0;
}

bool makePasswordRecord(const std::string& password, std::string& record) {
    std::vector<unsigned char> salt(16), hash;
    if (BCryptGenRandom(nullptr, salt.data(), static_cast<ULONG>(salt.size()),
                        BCRYPT_USE_SYSTEM_PREFERRED_RNG) < 0) return false;
    if (!derivePasswordHash(password, salt, PBKDF2_ITERATIONS, hash)) return false;
    record = "pbkdf2$" + std::to_string(PBKDF2_ITERATIONS) + "$" +
             toHex(salt.data(), salt.size()) + "$" + toHex(hash.data(), hash.size());
    return true;
}

bool verifyPasswordRecord(const std::string& password, const std::string& record) {
    std::istringstream in(record);
    std::string algorithm, iterationsText, saltText, hashText;
    if (!std::getline(in, algorithm, '$') || !std::getline(in, iterationsText, '$') ||
        !std::getline(in, saltText, '$') || !std::getline(in, hashText, '$') || algorithm != "pbkdf2") return false;
    ULONG iterations = 0;
    try { iterations = static_cast<ULONG>(std::stoul(iterationsText)); } catch (...) { return false; }
    if (iterations < 10000 || iterations > 2000000) return false;
    std::vector<unsigned char> salt, expected, actual;
    if (!fromHex(saltText, salt) || !fromHex(hashText, expected) || expected.size() != 32) return false;
    if (!derivePasswordHash(password, salt, iterations, actual)) return false;
    unsigned char difference = 0;
    for (size_t i = 0; i < expected.size(); ++i) difference |= expected[i] ^ actual[i];
    return difference == 0;
}

bool initializeRedis() {
    const std::string host = getEnvOr("REDIS_HOST", "127.0.0.1");
    int port = 6379;
    try { port = std::stoi(getEnvOr("REDIS_PORT", "6379")); } catch (...) { return false; }
    redisContext* context = redisConnect(host.c_str(), port);
    if (!context || context->err) {
        std::cerr << "Redis connection failed: " << (context ? context->errstr : "out of memory") << '\n';
        if (context) redisFree(context);
        return false;
    }
    redisClient = context;
    std::cout << "Redis connected at " << host << ':' << port << "\n";
    return true;
}

bool redisGetPasswordRecord(const std::string& username, std::string& record) {
    std::lock_guard<std::mutex> lock(redisMutex);
    if (!redisClient || redisClient->err) return false;
    redisReply* reply = static_cast<redisReply*>(redisCommand(redisClient, "GET chatapp:user:%s", username.c_str()));
    if (!reply) return false;
    bool found = reply->type == REDIS_REPLY_STRING;
    if (found) record.assign(reply->str, reply->len);
    freeReplyObject(reply);
    return found;
}

void redisSetPasswordRecord(const std::string& username, const std::string& record) {
    std::lock_guard<std::mutex> lock(redisMutex);
    if (!redisClient || redisClient->err) return;
    redisReply* reply = static_cast<redisReply*>(redisCommand(redisClient, "SET chatapp:user:%s %b", username.c_str(), record.data(), record.size()));
    if (reply) freeReplyObject(reply);
}

bool mysqlGetPasswordRecord(const std::string& username, std::string& record, bool& exists) {
    exists = false;
    SQLHENV env = SQL_NULL_HENV; SQLHDBC dbc = SQL_NULL_HDBC; SQLHSTMT stmt = SQL_NULL_HSTMT;
    bool ok = false;
    do {
        if (SQLAllocHandle(SQL_HANDLE_ENV, SQL_NULL_HANDLE, &env) != SQL_SUCCESS) break;
        if (SQLSetEnvAttr(env, SQL_ATTR_ODBC_VERSION, (SQLPOINTER)SQL_OV_ODBC3, 0) != SQL_SUCCESS) break;
        if (SQLAllocHandle(SQL_HANDLE_DBC, env, &dbc) != SQL_SUCCESS) break;
        SQLCHAR out[1024]{}; SQLSMALLINT outLen = 0;
        std::string connection = "DSN=" + getEnvOr("CHATAPP_DSN", "ChatAppDSN") + ";";
        SQLRETURN rc = SQLDriverConnectA(dbc, nullptr, (SQLCHAR*)connection.c_str(), SQL_NTS, out, sizeof(out), &outLen, SQL_DRIVER_NOPROMPT);
        if (!SQL_SUCCEEDED(rc)) break;
        if (SQLAllocHandle(SQL_HANDLE_STMT, dbc, &stmt) != SQL_SUCCESS) break;
        const char* query = "SELECT Password FROM tbl_userdetails WHERE UserId = ?";
        if (!SQL_SUCCEEDED(SQLPrepareA(stmt, (SQLCHAR*)query, SQL_NTS))) break;
        SQLLEN indicator = SQL_NTS;
        if (!SQL_SUCCEEDED(SQLBindParameter(stmt, 1, SQL_PARAM_INPUT, SQL_C_CHAR, SQL_VARCHAR,
            50, 0, (SQLPOINTER)username.c_str(), static_cast<SQLLEN>(username.size() + 1), &indicator))) break;
        if (!SQL_SUCCEEDED(SQLExecute(stmt))) break;
        SQLRETURN fetch = SQLFetch(stmt);
        if (fetch == SQL_NO_DATA) { exists = false; ok = true; break; }
        if (!SQL_SUCCEEDED(fetch)) break;
        char passwordRecord[512]{}; SQLLEN length = 0;
        if (!SQL_SUCCEEDED(SQLGetData(stmt, 1, SQL_C_CHAR, passwordRecord, sizeof(passwordRecord), &length))) break;
        record = passwordRecord; exists = true; ok = true;
    } while (false);
    if (stmt != SQL_NULL_HSTMT) SQLFreeHandle(SQL_HANDLE_STMT, stmt);
    if (dbc != SQL_NULL_HDBC) { SQLDisconnect(dbc); SQLFreeHandle(SQL_HANDLE_DBC, dbc); }
    if (env != SQL_NULL_HENV) SQLFreeHandle(SQL_HANDLE_ENV, env);
    return ok;
}

bool mysqlInsertUser(const std::string& username, const std::string& passwordRecord) {
    SQLHENV env = SQL_NULL_HENV; SQLHDBC dbc = SQL_NULL_HDBC; SQLHSTMT stmt = SQL_NULL_HSTMT;
    bool ok = false;
    do {
        if (SQLAllocHandle(SQL_HANDLE_ENV, SQL_NULL_HANDLE, &env) != SQL_SUCCESS) break;
        if (SQLSetEnvAttr(env, SQL_ATTR_ODBC_VERSION, (SQLPOINTER)SQL_OV_ODBC3, 0) != SQL_SUCCESS) break;
        if (SQLAllocHandle(SQL_HANDLE_DBC, env, &dbc) != SQL_SUCCESS) break;
        SQLCHAR out[1024]{}; SQLSMALLINT outLen = 0;
        std::string connection = "DSN=" + getEnvOr("CHATAPP_DSN", "ChatAppDSN") + ";";
        if (!SQL_SUCCEEDED(SQLDriverConnectA(dbc, nullptr, (SQLCHAR*)connection.c_str(), SQL_NTS, out, sizeof(out), &outLen, SQL_DRIVER_NOPROMPT))) break;
        if (SQLAllocHandle(SQL_HANDLE_STMT, dbc, &stmt) != SQL_SUCCESS) break;
        const char* query = "INSERT INTO tbl_userdetails (UserId, Password) VALUES (?, ?)";
        if (!SQL_SUCCEEDED(SQLPrepareA(stmt, (SQLCHAR*)query, SQL_NTS))) break;
        SQLLEN userLen = SQL_NTS, passLen = SQL_NTS;
        if (!SQL_SUCCEEDED(SQLBindParameter(stmt, 1, SQL_PARAM_INPUT, SQL_C_CHAR, SQL_VARCHAR, 50, 0,
            (SQLPOINTER)username.c_str(), static_cast<SQLLEN>(username.size() + 1), &userLen))) break;
        if (!SQL_SUCCEEDED(SQLBindParameter(stmt, 2, SQL_PARAM_INPUT, SQL_C_CHAR, SQL_VARCHAR, 255, 0,
            (SQLPOINTER)passwordRecord.c_str(), static_cast<SQLLEN>(passwordRecord.size() + 1), &passLen))) break;
        ok = SQL_SUCCEEDED(SQLExecute(stmt));
    } while (false);
    if (stmt != SQL_NULL_HSTMT) SQLFreeHandle(SQL_HANDLE_STMT, stmt);
    if (dbc != SQL_NULL_HDBC) { SQLDisconnect(dbc); SQLFreeHandle(SQL_HANDLE_DBC, dbc); }
    if (env != SQL_NULL_HENV) SQLFreeHandle(SQL_HANDLE_ENV, env);
    return ok;
}

bool validAuthFields(const std::string& username, const std::string& password) {
    return isValidUsername(username) && password.size() >= 8 && password.size() <= MAX_PASSWORD_LENGTH &&
        username.find('|') == std::string::npos && password.find_first_of("|\r\n") == std::string::npos;
}

// First request on every TCP connection: REGISTER|username|password or LOGIN|username|password.
// On success this same socket remains open and becomes the chat connection.
bool authenticateClient(SOCKET socket, std::string& username) {
    std::string request;
    if (!receiveLine(socket, request, 256)) { sendResponse(socket, "AUTH_FAILED|Invalid request\n"); return false; }
    const size_t a = request.find('|');
    const size_t b = (a == std::string::npos) ? std::string::npos : request.find('|', a + 1);
    if (a == std::string::npos || b == std::string::npos || request.find('|', b + 1) != std::string::npos) {
        sendResponse(socket, "AUTH_FAILED|Malformed request\n"); return false;
    }
    const std::string action = request.substr(0, a);
    username = request.substr(a + 1, b - a - 1);
    const std::string password = request.substr(b + 1);
    if (!validAuthFields(username, password)) {
        sendResponse(socket, "AUTH_FAILED|Username or password format is invalid (password 8-64 chars)\n"); return false;
    }

    std::string record;
    bool exists = false;
    if (action == "REGISTER") {
        if (redisGetPasswordRecord(username, record) || mysqlGetPasswordRecord(username, record, exists) && exists) {
            sendResponse(socket, "AUTH_FAILED|Username already exists\n"); return false;
        }
        if (!makePasswordRecord(password, record)) { sendResponse(socket, "AUTH_FAILED|Password hashing failed\n"); return false; }
        if (!mysqlInsertUser(username, record)) { sendResponse(socket, "AUTH_FAILED|Could not create account; check MySQL/ODBC\n"); return false; }
        redisSetPasswordRecord(username, record);
        return sendResponse(socket, "REGISTER_SUCCESS|Account created\n");
    }
    if (action != "LOGIN") { sendResponse(socket, "AUTH_FAILED|Unknown action\n"); return false; }

    if (!redisGetPasswordRecord(username, record)) {
        if (!mysqlGetPasswordRecord(username, record, exists) || !exists) {
            sendResponse(socket, "AUTH_FAILED|Invalid username or password\n"); return false;
        }
        redisSetPasswordRecord(username, record);
    }
    if (!verifyPasswordRecord(password, record)) {
        sendResponse(socket, "AUTH_FAILED|Invalid username or password\n"); return false;
    }
    return sendResponse(socket, "LOGIN_SUCCESS|Welcome\n");
}

void broadcastPresence(const std::string& username, bool online)
{
    const std::string event = std::string("PRESENCE ") + username +
        (online ? " ONLINE\n" : " OFFLINE\n");
    std::lock_guard<std::mutex> lock(clientsMutex);
    for (const auto& client : connectedClients)
    {
        if (!sendResponse(client.socket, event))
            std::cerr << "Failed to send presence update to " << client.username << '\n';
    }
    broadcastWebPresence(username, online);
}

void markUserOnline(const std::string& username)
{
    bool changed = false;
    {
        std::lock_guard<std::mutex> lock(presenceMutex);
        auto it = presenceState.find(username);
        if (it == presenceState.end() || !it->second)
            changed = true;
        presenceState[username] = true;
        lastHeartbeat[username] = std::chrono::steady_clock::now();
    }
    if (changed)
    {
        std::cout << "[PRESENCE] " << username << " ONLINE\n";
        broadcastPresence(username, true);
    }
}

void markUserOffline(const std::string& username)
{
    // A user remains online while either a legacy TCP client or a browser
    // WebSocket session is still connected.
    if (hasWebSocketConnection(username)) return;
    bool changed = false;
    {
        std::lock_guard<std::mutex> lock(presenceMutex);
        auto it = presenceState.find(username);
        if (it != presenceState.end() && it->second)
            changed = true;
        presenceState[username] = false;
        lastHeartbeat.erase(username);
    }
    if (changed)
    {
        std::cout << "[PRESENCE] " << username << " OFFLINE\n";
        broadcastPresence(username, false);
    }
}

// Accept a heartbeat only for a username with an active TCP connection.
// UDP packet format: HEARTBEAT|username
void udpHeartbeatListener()
{
    char buffer[256];
    while (serverRunning)
    {
        sockaddr_in sender{};
        int senderLength = sizeof(sender);
        int received = recvfrom(udpSocket, buffer, sizeof(buffer) - 1, 0,
            reinterpret_cast<sockaddr*>(&sender), &senderLength);
        if (received == SOCKET_ERROR)
        {
            if (!serverRunning) break;
            std::cerr << "UDP recvfrom failed: " << WSAGetLastError() << '\n';
            continue;
        }
        buffer[received] = '\0';
        const std::string packet(buffer);
        const std::string prefix = "HEARTBEAT|";
        if (packet.rfind(prefix, 0) != 0) continue;
        const std::string username = packet.substr(prefix.size());
        if (!isValidUsername(username)) continue;

        bool tcpUserExists = false;
        {
            std::lock_guard<std::mutex> lock(clientsMutex);
            for (const auto& client : connectedClients)
                if (client.username == username) { tcpUserExists = true; break; }
        }
        if (!tcpUserExists) continue;

        // Refresh timestamp and restore ONLINE if the user timed out before.
        markUserOnline(username);
    }
}

void presenceTimeoutMonitor()
{
    while (serverRunning)
    {
        std::this_thread::sleep_for(std::chrono::seconds(1));
        std::vector<std::string> timedOut;
        const auto now = std::chrono::steady_clock::now();
        {
            std::lock_guard<std::mutex> lock(presenceMutex);
            for (const auto& entry : lastHeartbeat)
            {
                if (std::chrono::duration_cast<std::chrono::seconds>(now - entry.second).count()
                    >= OFFLINE_TIMEOUT_SECONDS)
                    timedOut.push_back(entry.first);
            }
        }
        for (const auto& username : timedOut)
            markUserOffline(username);
    }
}

// Called by librdkafka when a message succeeds or permanently fails delivery.
void kafkaDeliveryReport(rd_kafka_t*, const rd_kafka_message_t* message, void*)
{
    if (message->err != RD_KAFKA_RESP_ERR_NO_ERROR) {
        std::cerr << "[KAFKA DELIVERY FAILED] " << rd_kafka_message_errstr(message)
                  << '\n';
    } else {
        std::cout << "[KAFKA DELIVERY CONFIRMED] topic="
                  << rd_kafka_topic_name(message->rkt)
                  << " partition=" << message->partition
                  << " offset=" << message->offset << '\n';
    }
}

// --------------------------------------------------
// Initialize Kafka producer
// --------------------------------------------------
bool initializeKafka()
{
    char errorBuffer[512];

    rd_kafka_conf_t* config = rd_kafka_conf_new();

    if (rd_kafka_conf_set(
            config,
            "bootstrap.servers",
            KAFKA_BROKER,
            errorBuffer,
            sizeof(errorBuffer)) != RD_KAFKA_CONF_OK)
    {
        std::cerr << "Kafka configuration error: "
                  << errorBuffer << '\n';

        rd_kafka_conf_destroy(config);
        return false;
    }

    if (rd_kafka_conf_set(
            config,
            "acks",
            "all",
            errorBuffer,
            sizeof(errorBuffer)) != RD_KAFKA_CONF_OK)
    {
        std::cerr << "Kafka acks configuration error: "
                  << errorBuffer << '\n';

        rd_kafka_conf_destroy(config);
        return false;
    }

    rd_kafka_conf_set_dr_msg_cb(config, kafkaDeliveryReport);

    // Fail queued messages rather than silently treating local enqueue as delivery.
    if (rd_kafka_conf_set(config, "message.timeout.ms", "10000",
                          errorBuffer, sizeof(errorBuffer)) != RD_KAFKA_CONF_OK) {
        std::cerr << "Kafka timeout configuration error: " << errorBuffer << '\n';
        rd_kafka_conf_destroy(config);
        return false;
    }

    kafkaProducer = rd_kafka_new(
        RD_KAFKA_PRODUCER,
        config,
        errorBuffer,
        sizeof(errorBuffer)
    );

    if (kafkaProducer == nullptr)
    {
        std::cerr << "Kafka producer creation failed: "
                  << errorBuffer << '\n';
        return false;
    }

    std::cout << "Kafka producer initialized.\n";
    return true;
}

// --------------------------------------------------
// Publish a message to Kafka
// --------------------------------------------------
bool publishToKafka(
    const std::string& username,
    const std::string& message)
{
    if (kafkaProducer == nullptr)
        return false;

    // Temporary format; coordinate with the consumer developer.
    std::string payload = username + "|" + message;

    std::lock_guard<std::mutex> lock(kafkaMutex);

    rd_kafka_resp_err_t result = rd_kafka_producev(
        kafkaProducer,
        RD_KAFKA_V_TOPIC(KAFKA_TOPIC),
        RD_KAFKA_V_MSGFLAGS(RD_KAFKA_MSG_F_COPY),
        RD_KAFKA_V_VALUE(
            const_cast<char*>(payload.data()),
            payload.size()
        ),
        RD_KAFKA_V_END
    );

    if (result != RD_KAFKA_RESP_ERR_NO_ERROR)
    {
        std::cerr << "Kafka enqueue failed: "
                  << rd_kafka_err2str(result) << '\n';
        return false;
    }

    rd_kafka_poll(kafkaProducer, 0);

    std::cout << "Kafka accepted message into the local producer queue (delivery not yet confirmed): "
              << username << '\n';

    return true;
}

// --------------------------------------------------
// Broadcast a message to connected clients
// --------------------------------------------------
void broadcastMessage(
    const std::string& username,
    const std::string& message)
{
    const std::string outgoing = username + ": " + message + "\n";

    // Keep the client list stable while sending. This simple version
    // serializes broadcasts; a slow client can delay other broadcasts.
    std::lock_guard<std::mutex> lock(clientsMutex);

    std::cout << "[BROADCAST] From: " << username
              << " | Connected clients: "
              << connectedClients.size() << '\n';

    for (const auto& client : connectedClients)
    {
        std::cout << "[BROADCAST] Sending to: "
                  << client.username << '\n';

        if (sendResponse(client.socket, outgoing))
        {
            std::cout << "[BROADCAST] Sent successfully to: "
                      << client.username << '\n';
        }
        else
        {
            std::cerr << "[BROADCAST] Send failed for: "
                      << client.username
                      << " | Winsock error: "
                      << WSAGetLastError() << '\n';
        }
    }
    broadcastWebClients(username, message);
}

// --------------------------------------------------
// Offline-message storage and direct messaging
// Client command format: /msg recipient message
// Ordinary messages continue to be broadcast to the group.
// --------------------------------------------------
bool saveOfflineMessage(const std::string& recipient,
                        const std::string& sender,
                        const std::string& message)
{
    // Keep the simple line-based storage unambiguous.
    if (recipient.find('|') != std::string::npos ||
        sender.find('|') != std::string::npos ||
        message.find('|') != std::string::npos ||
        message.find('\n') != std::string::npos ||
        message.find('\r') != std::string::npos)
        return false;

    std::lock_guard<std::mutex> lock(offlineMessagesMutex);
    std::ofstream file(OFFLINE_MESSAGE_FILE, std::ios::app);
    if (!file) {
        std::cerr << "Cannot open offline message file: "
                  << OFFLINE_MESSAGE_FILE << '\n';
        return false;
    }
    file << recipient << '|' << sender << '|' << message << '\n';
    return static_cast<bool>(file);
}

// Replace the queue file only after a complete temporary file has been written.
// MoveFileExA with REPLACE_EXISTING avoids truncating the original first.
bool rewriteOfflineQueue(const std::vector<std::string>& lines)
{
    const std::string tempPath = std::string(OFFLINE_MESSAGE_FILE) + ".tmp";
    {
        std::ofstream output(tempPath, std::ios::trunc | std::ios::binary);
        if (!output) {
            std::cerr << "Cannot open temporary offline queue: " << tempPath << '\n';
            return false;
        }
        for (const auto& item : lines) output << item << '\n';
        output.flush();
        if (!output) {
            std::cerr << "Failed writing temporary offline queue; original preserved.\n";
            return false;
        }
    }
    if (!MoveFileExA(tempPath.c_str(), OFFLINE_MESSAGE_FILE,
                     MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH)) {
        std::cerr << "Could not replace offline queue. Windows error: "
                  << GetLastError() << '\n';
        std::remove(tempPath.c_str());
        return false;
    }
    return true;
}

void deliverPendingMessages(const std::string& username, SOCKET socket)
{
    std::lock_guard<std::mutex> lock(offlineMessagesMutex);
    std::ifstream input(OFFLINE_MESSAGE_FILE, std::ios::binary);
    if (!input) return; // No queue file yet.

    std::vector<std::string> keep;
    std::string line;
    bool deliveryFailed = false;
    while (std::getline(input, line)) {
        const size_t first = line.find('|');
        const size_t second = first == std::string::npos
            ? std::string::npos : line.find('|', first + 1);
        if (first == std::string::npos || second == std::string::npos) {
            keep.push_back(line); // Preserve malformed records for diagnosis.
            continue;
        }
        const std::string recipient = line.substr(0, first);
        const std::string sender = line.substr(first + 1, second - first - 1);
        const std::string message = line.substr(second + 1);
        if (recipient == username && !deliveryFailed) {
            const std::string outgoing = "[OFFLINE MESSAGE] " + sender + ": " + message + "\n";
            if (!sendResponse(socket, outgoing)) {
                keep.push_back(line);
                deliveryFailed = true;
            } else {
                std::cout << "[OFFLINE DELIVERY] " << sender << " -> " << username
                          << " bytes accepted by socket; client acknowledgement is not implemented.\n";
            }
        } else {
            keep.push_back(line);
        }
    }
    const bool readOk = input.eof() && !input.bad();
    input.close();
    if (!readOk) {
        std::cerr << "Failed reading offline queue; original file preserved.\n";
        return;
    }
    // If rewrite fails, the original file is preserved. This favors no-loss over
    // avoiding duplicates; a crash after socket send can still cause redelivery.
    rewriteOfflineQueue(keep);
}

void deliverPendingWebMessages(
    const std::string& username,
    const std::function<bool(const std::string&, const std::string&)>& deliver)
{
    std::lock_guard<std::mutex> lock(offlineMessagesMutex);
    std::ifstream input(OFFLINE_MESSAGE_FILE, std::ios::binary);
    if (!input) return;

    std::vector<std::string> keep;
    std::string line;
    bool deliveryFailed = false;
    while (std::getline(input, line)) {
        const size_t first = line.find('|');
        const size_t second = first == std::string::npos
            ? std::string::npos : line.find('|', first + 1);
        if (first == std::string::npos || second == std::string::npos) {
            keep.push_back(line);
            continue;
        }

        const std::string recipient = line.substr(0, first);
        const std::string sender = line.substr(first + 1, second - first - 1);
        const std::string message = line.substr(second + 1);
        if (recipient == username && !deliveryFailed) {
            if (deliver(sender, message)) {
                std::cout << "[OFFLINE DELIVERY] " << sender << " -> " << username
                          << " delivered to browser socket.\n";
            } else {
                keep.push_back(line);
                deliveryFailed = true;
            }
        } else {
            keep.push_back(line);
        }
    }

    const bool readOk = input.eof() && !input.bad();
    input.close();
    if (!readOk) {
        std::cerr << "Failed reading offline queue; original file preserved.\n";
        return;
    }
    rewriteOfflineQueue(keep);
}

bool sendDirectMessage(const std::string& sender,
                       const std::string& recipient,
                       const std::string& message)
{
    if (!isValidUsername(recipient) || recipient == sender ||
        message.empty() || message.size() > MAX_MESSAGE_LENGTH ||
        message.find('|') != std::string::npos ||
        message.find('\n') != std::string::npos ||
        message.find('\r') != std::string::npos)
        return false;
    SOCKET recipientSocket = INVALID_SOCKET;
    {
        std::lock_guard<std::mutex> lock(clientsMutex);
        for (const auto& client : connectedClients) {
            if (client.username == recipient) {
                recipientSocket = client.socket;
                break;
            }
        }
    }

    if (recipientSocket != INVALID_SOCKET) {
        const std::string outgoing = "[DIRECT] " + sender + ": " + message + "\n";
        if (sendResponse(recipientSocket, outgoing)) {
            std::cout << "[DIRECT] " << sender << " -> " << recipient << " delivered live.\n";
            return true;
        }
    }

    if (sendWebDirectMessage(sender, recipient, message)) {
        std::cout << "[DIRECT] " << sender << " -> " << recipient
                  << " delivered to browser.\n";
        return true;
    }

    if (saveOfflineMessage(recipient, sender, message)) {
        std::cout << "[OFFLINE QUEUE] Saved message for " << recipient << '\n';
        return true;
    }
    return false;
}

// --------------------------------------------------
// Process one client connection
// --------------------------------------------------
void handleClient(SOCKET clientSocket)
{
    std::string username;

    // 1. Authenticate first. Only authenticated sockets enter connectedClients.
    if (!authenticateClient(clientSocket, username)) {
        shutdown(clientSocket, SD_BOTH);
        closesocket(clientSocket);
        return;
    }

    // 3. Atomically reject duplicate active usernames and register this client.
    {
        std::lock_guard<std::mutex> lock(clientsMutex);
        for (const auto& client : connectedClients) {
            if (client.username == username) {
                sendResponse(clientSocket, "REJECTED: Username is already connected.\n");
                shutdown(clientSocket, SD_BOTH);
                closesocket(clientSocket);
                return;
            }
        }
        connectedClients.push_back(ChatClient{clientSocket, username});
    }

    // 4. Welcome the registered client.
    if (!sendResponse(clientSocket,
            "CHAT_READY|Welcome, " + username + "\n"))
    {
        {
            std::lock_guard<std::mutex> lock(clientsMutex);
            connectedClients.erase(std::remove_if(connectedClients.begin(), connectedClients.end(),
                [clientSocket](const ChatClient& c) { return c.socket == clientSocket; }),
                connectedClients.end());
        }
        shutdown(clientSocket, SD_BOTH);
        closesocket(clientSocket);
        return;
    }

    std::cout << username << " connected.\n";
    markUserOnline(username);
    deliverPendingMessages(username, clientSocket);

    // 5. Receive messages, publish to Kafka and broadcast
    std::string message;

    while (true)
    {
        if (!receiveLine(
                clientSocket,
                message,
                MAX_MESSAGE_LENGTH))
        {
            break;
        }
        std::cout << "[RECEIVED LINE] username=[" << username
          << "] message=[" << message << "]\n";

        if (message.empty())
            continue;

        std::cout << username << ": " << message << '\n';

        // Direct message: /msg recipient message
        if (message.rfind("/msg ", 0) == 0) {
            std::istringstream command(message.substr(5));
            std::string recipient;
            command >> recipient;
            std::string directText;
            std::getline(command, directText);
            if (!directText.empty() && directText.front() == ' ')
                directText.erase(0, 1);
            if (recipient.empty() || directText.empty()) {
                sendResponse(clientSocket, "USAGE: /msg username message\n");
                continue;
            }
            if (!sendDirectMessage(username, recipient, directText))
                sendResponse(clientSocket, "ERROR: Could not queue or deliver direct message.\n");
            else
                sendResponse(clientSocket, "[INFO] Message accepted for " + recipient + "\n");
            // Publish direct messages to Kafka too, preserving existing integration.
            if (!publishToKafka(username, "/msg " + recipient + " " + directText))
                std::cerr << "Warning: Kafka enqueue failed for " << username << '\n';
            continue;
        }

        // Preserve existing group-chat behavior for ordinary messages.
        if (!publishToKafka(username, message)) {
            std::cerr << "Warning: Kafka enqueue failed for " << username << '\n';
        }
        broadcastMessage(username, message);
    }

    // 6. Remove this client before closing its socket
    {
        std::lock_guard<std::mutex> lock(clientsMutex);

        for (auto it = connectedClients.begin();
             it != connectedClients.end(); )
        {
            if (it->socket == clientSocket)
            {
                it = connectedClients.erase(it);
            }
            else
            {
                ++it;
            }
        }
    }

    markUserOffline(username);
    std::cout << username << " disconnected.\n";

    shutdown(clientSocket, SD_BOTH);
    closesocket(clientSocket);
}

// --------------------------------------------------
// Worker thread
// --------------------------------------------------
void workerThread()
{
    while (true)
    {
        SOCKET clientSocket;

        {
            std::unique_lock<std::mutex> lock(queueMutex);

            queueCondition.wait(lock, [] {
                return !clientQueue.empty() || !serverRunning;
            });
            if (!serverRunning && clientQueue.empty()) return;
            clientSocket = clientQueue.front();
            clientQueue.pop();
        }

        handleClient(clientSocket);
    }
}

// HTTP/WebSocket adapter shares the authentication, Kafka, Redis and message
// functions defined above. Keep it in this translation unit for this first
// integration step so the legacy server does not need a broad refactor.
#include "web_integration.hpp"

bool hasWebSocketConnection(const std::string& username) {
    std::lock_guard<std::mutex> lock(chatweb::clientsMutex);
    for (const auto& client : chatweb::clients)
        if (client->username == username && client->alive) return true;
    return false;
}

// --------------------------------------------------
// Main
// --------------------------------------------------
int main()
{
    // 0. Initialize Redis cache (MySQL remains authoritative).
    if (!initializeRedis())
        std::cerr << "Warning: Redis unavailable; authentication will use MySQL only.\n";

    // 1. Initialize Kafka
    if (!initializeKafka())
    {
        std::cerr << "Failed to initialize Kafka.\n";
        return 1;
    }

    // 2. Initialize Winsock
    WSADATA wsaData;

    int result = WSAStartup(MAKEWORD(2, 2), &wsaData);

    if (result != 0)
    {
        std::cerr << "Winsock initialization failed: "
                  << result << '\n';

        rd_kafka_destroy(kafkaProducer);
        kafkaProducer = nullptr;
        return 1;
    }

    // 3. Start the additional HTTP + WebSocket listener. The legacy TCP/UDP
    // listeners remain on 9090/9091 and are not replaced.
    std::thread webServerThread(chatweb::runHttpServer, 8181);
    webServerThread.detach();

    // 4. Create existing TCP socket
    SOCKET serverSocket = socket(
        AF_INET,
        SOCK_STREAM,
        IPPROTO_TCP
    );

    if (serverSocket == INVALID_SOCKET)
    {
        std::cerr << "Socket creation failed: "
                  << WSAGetLastError() << '\n';

        WSACleanup();
        rd_kafka_destroy(kafkaProducer);
        kafkaProducer = nullptr;
        return 1;
    }

    // 4. Configure server address
    sockaddr_in address{};

    address.sin_family = AF_INET;
    address.sin_port = htons(PORT);
    address.sin_addr.s_addr = htonl(INADDR_ANY);

    // 5. Bind socket
    if (bind(
            serverSocket,
            reinterpret_cast<sockaddr*>(&address),
            sizeof(address)) == SOCKET_ERROR)
    {
        std::cerr << "Bind failed: "
                  << WSAGetLastError() << '\n';

        closesocket(serverSocket);
        WSACleanup();
        rd_kafka_destroy(kafkaProducer);
        kafkaProducer = nullptr;
        return 1;
    }

    // 6. Listen for connections
    if (listen(serverSocket, SOMAXCONN) == SOCKET_ERROR)
    {
        std::cerr << "Listen failed: "
                  << WSAGetLastError() << '\n';

        closesocket(serverSocket);
        WSACleanup();
        rd_kafka_destroy(kafkaProducer);
        kafkaProducer = nullptr;
        return 1;
    }

    // 7. Create and bind UDP heartbeat socket
    udpSocket = socket(AF_INET, SOCK_DGRAM, IPPROTO_UDP);
    if (udpSocket == INVALID_SOCKET)
    {
        std::cerr << "UDP socket creation failed: " << WSAGetLastError() << '\n';
        closesocket(serverSocket);
        WSACleanup();
        rd_kafka_destroy(kafkaProducer);
        kafkaProducer = nullptr;
        return 1;
    }

    sockaddr_in udpAddress{};
    udpAddress.sin_family = AF_INET;
    udpAddress.sin_port = htons(UDP_PORT);
    udpAddress.sin_addr.s_addr = htonl(INADDR_ANY);
    if (bind(udpSocket, reinterpret_cast<sockaddr*>(&udpAddress), sizeof(udpAddress)) == SOCKET_ERROR)
    {
        std::cerr << "UDP bind failed: " << WSAGetLastError() << '\n';
        closesocket(udpSocket);
        closesocket(serverSocket);
        WSACleanup();
        rd_kafka_destroy(kafkaProducer);
        kafkaProducer = nullptr;
        return 1;
    }

    // 8. Start dedicated UDP listener and heartbeat timeout monitor
    std::thread udpThread(udpHeartbeatListener);
    std::thread presenceThread(presenceTimeoutMonitor);

    // 9. Start worker threads
    std::vector<std::thread> workers;

    for (int i = 0; i < WORKER_COUNT; ++i)
    {
        workers.emplace_back(workerThread);
    }

    std::cout << "Chat server listening on port "
              << PORT << '\n';

    std::cout << "Worker threads: "
              << WORKER_COUNT << '\n';
    std::cout << "UDP heartbeat listener on port " << UDP_PORT
              << " (heartbeat every " << HEARTBEAT_INTERVAL_SECONDS
              << " seconds, offline after " << OFFLINE_TIMEOUT_SECONDS << " seconds).\n";

    std::cout << "Kafka topic: "
              << KAFKA_TOPIC << '\n';

    // 8. Accept connections and queue them for workers
    while (true)
    {
        SOCKET clientSocket = accept(
            serverSocket,
            nullptr,
            nullptr
        );

        if (clientSocket == INVALID_SOCKET)
        {
            if (!serverRunning) break;
            std::cerr << "Accept failed: "
                      << WSAGetLastError() << '\n';
            continue;
        }

        {
            std::lock_guard<std::mutex> lock(queueMutex);
            // Workers block for the lifetime of each connected client. Keep the
            // pending queue bounded so overload does not consume unlimited memory.
            if (clientQueue.size() >= 30) {
                sendResponse(clientSocket, "SERVER BUSY: Try again later.\n");
                closesocket(clientSocket);
                continue;
            }
            clientQueue.push(clientSocket);
        }

        queueCondition.notify_one();
    }

    serverRunning = false;
    closesocket(udpSocket);
    udpThread.join();
    presenceThread.join();
    for (auto& worker : workers) if (worker.joinable()) worker.join();
    closesocket(serverSocket);
    WSACleanup();
    if (redisClient) { redisFree(redisClient); redisClient = nullptr; }
    if (kafkaProducer) {
        rd_kafka_flush(kafkaProducer, 10000);
        rd_kafka_destroy(kafkaProducer);
        kafkaProducer = nullptr;
    }
    return 0;
}
