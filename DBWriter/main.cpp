
#include <iostream>
#include <string>
#include <cstring>

#include <librdkafka/rdkafka.h>

#include <sql.h>
#include <sqlext.h>

const char* KAFKA_BROKER = "localhost:9092";
const char* KAFKA_TOPIC = "chat-messages";
const char* KAFKA_GROUP = "chatapp-dbwriter-v1";
const char* DB_DSN = "ChatAppDSN";

// Connect to MySQL through the existing ODBC DSN.
bool connectDatabase(SQLHENV& env, SQLHDBC& dbc)
{
    if (!SQL_SUCCEEDED(
        SQLAllocHandle(SQL_HANDLE_ENV, SQL_NULL_HANDLE, &env)))
        return false;

    if (!SQL_SUCCEEDED(
        SQLSetEnvAttr(env, SQL_ATTR_ODBC_VERSION,
                      (SQLPOINTER)SQL_OV_ODBC3, 0)))
        return false;

    if (!SQL_SUCCEEDED(
        SQLAllocHandle(SQL_HANDLE_DBC, env, &dbc)))
        return false;

    std::string connection = std::string("DSN=") + DB_DSN + ";";
    SQLCHAR output[1024]{};
    SQLSMALLINT outputLength = 0;

    SQLRETURN result = SQLDriverConnectA(
        dbc,
        nullptr,
        (SQLCHAR*)connection.c_str(),
        SQL_NTS,
        output,
        sizeof(output),
        &outputLength,
        SQL_DRIVER_NOPROMPT
    );

    if (!SQL_SUCCEEDED(result))
    {
        std::cerr << "MySQL ODBC connection failed.\n";
        return false;
    }

    std::cout << "Connected to MySQL through " << DB_DSN << '\n';
    return true;
}

// Insert one Kafka message into tbl_chatdetails.
bool insertChatMessage(
    SQLHDBC dbc,
    const std::string& username,
    const std::string& message)
{
    if (username.empty() || username.size() > 50 || message.empty())
    {
        std::cerr << "Invalid username or empty message.\n";
        return false;
    }

    SQLHSTMT stmt = SQL_NULL_HSTMT;

    if (!SQL_SUCCEEDED(
        SQLAllocHandle(SQL_HANDLE_STMT, dbc, &stmt)))
        return false;

    const char* query =
        "INSERT INTO tbl_chatdetails (UserId, ChatMessage) "
        "VALUES (?, ?)";

    if (!SQL_SUCCEEDED(
        SQLPrepareA(stmt, (SQLCHAR*)query, SQL_NTS)))
    {
        SQLFreeHandle(SQL_HANDLE_STMT, stmt);
        return false;
    }

    SQLLEN usernameLength = (SQLLEN)username.size();
    SQLLEN messageLength = (SQLLEN)message.size();

    SQLRETURN result = SQLBindParameter(
        stmt, 1, SQL_PARAM_INPUT,
        SQL_C_CHAR, SQL_VARCHAR,
        50, 0,
        (SQLPOINTER)username.c_str(),
        0, &usernameLength
    );

    if (SQL_SUCCEEDED(result))
    {
        result = SQLBindParameter(
            stmt, 2, SQL_PARAM_INPUT,
            SQL_C_CHAR, SQL_LONGVARCHAR,
            (SQLULEN)message.size(), 0,
            (SQLPOINTER)message.c_str(),
            (SQLLEN)message.size() + 1,
            &messageLength
        );
    }

    if (SQL_SUCCEEDED(result))
        result = SQLExecute(stmt);

    if (!SQL_SUCCEEDED(result))
    {
        std::cerr << "MySQL INSERT failed.\n";

        SQLCHAR state[6]{};
        SQLCHAR error[1024]{};
        SQLINTEGER nativeError = 0;
        SQLSMALLINT errorLength = 0;

        if (SQL_SUCCEEDED(SQLGetDiagRecA(
            SQL_HANDLE_STMT, stmt, 1,
            state, &nativeError, error,
            sizeof(error), &errorLength)))
        {
            std::cerr << "ODBC error: " << error << '\n';
        }

        SQLFreeHandle(SQL_HANDLE_STMT, stmt);
        return false;
    }

    SQLFreeHandle(SQL_HANDLE_STMT, stmt);
    std::cout << "[MYSQL] Saved message from " << username << '\n';
    return true;
}

int main()
{
    // 1. Connect to MySQL.
    SQLHENV env = SQL_NULL_HENV;
    SQLHDBC dbc = SQL_NULL_HDBC;

    if (!connectDatabase(env, dbc))
    {
        std::cerr << "Cannot start DBWriter without MySQL.\n";
        if (dbc != SQL_NULL_HDBC)
            SQLFreeHandle(SQL_HANDLE_DBC, dbc);
        if (env != SQL_NULL_HENV)
            SQLFreeHandle(SQL_HANDLE_ENV, env);
        return 1;
    }

    // 2. Configure Kafka consumer.
    char errorBuffer[512]{};
    rd_kafka_conf_t* config = rd_kafka_conf_new();

    rd_kafka_conf_set(
        config, "bootstrap.servers",
        KAFKA_BROKER, errorBuffer, sizeof(errorBuffer));

    rd_kafka_conf_set(
        config, "group.id",
        KAFKA_GROUP, errorBuffer, sizeof(errorBuffer));

    // Start with new messages. Do not replay old chat history.
    rd_kafka_conf_set(
        config, "auto.offset.reset",
        "latest", errorBuffer, sizeof(errorBuffer));

    // Commit only after a successful database insert.
    rd_kafka_conf_set(
        config, "enable.auto.commit",
        "false", errorBuffer, sizeof(errorBuffer));

    rd_kafka_conf_set(
        config, "enable.auto.offset.store",
        "false", errorBuffer, sizeof(errorBuffer));

    rd_kafka_t* consumer = rd_kafka_new(
        RD_KAFKA_CONSUMER,
        config,
        errorBuffer,
        sizeof(errorBuffer));

    if (!consumer)
    {
        std::cerr << "Kafka consumer creation failed: "
                  << errorBuffer << '\n';
        SQLDisconnect(dbc);
        SQLFreeHandle(SQL_HANDLE_DBC, dbc);
        SQLFreeHandle(SQL_HANDLE_ENV, env);
        return 1;
    }

    rd_kafka_poll_set_consumer(consumer);

    // 3. Subscribe to chat-messages.
    rd_kafka_topic_partition_list_t* topics =
        rd_kafka_topic_partition_list_new(1);

    rd_kafka_topic_partition_list_add(
        topics, KAFKA_TOPIC, RD_KAFKA_PARTITION_UA);

    rd_kafka_resp_err_t subscribeResult =
        rd_kafka_subscribe(consumer, topics);

    rd_kafka_topic_partition_list_destroy(topics);

    if (subscribeResult != RD_KAFKA_RESP_ERR_NO_ERROR)
    {
        std::cerr << "Kafka subscription failed: "
                  << rd_kafka_err2str(subscribeResult) << '\n';
        rd_kafka_destroy(consumer);
        SQLDisconnect(dbc);
        SQLFreeHandle(SQL_HANDLE_DBC, dbc);
        SQLFreeHandle(SQL_HANDLE_ENV, env);
        return 1;
    }

    std::cout << "DBWriter is listening to topic: "
              << KAFKA_TOPIC << '\n';

    // 4. Consume messages continuously.
    while (true)
    {
        rd_kafka_message_t* kafkaMessage =
            rd_kafka_consumer_poll(consumer, 1000);

        if (!kafkaMessage)
            continue;

        if (kafkaMessage->err)
        {
            if (kafkaMessage->err != RD_KAFKA_RESP_ERR__PARTITION_EOF)
                std::cerr << "Kafka error: "
                          << rd_kafka_message_errstr(kafkaMessage)
                          << '\n';

            rd_kafka_message_destroy(kafkaMessage);
            continue;
        }

        std::string payload(
            static_cast<const char*>(kafkaMessage->payload),
            kafkaMessage->len
        );

        // 5. Split username|message at the FIRST delimiter.
        size_t delimiter = payload.find('|');

        if (delimiter == std::string::npos)
        {
            std::cerr << "Invalid Kafka payload: "
                      << payload << '\n';
            rd_kafka_message_destroy(kafkaMessage);
            continue;
        }

        std::string username = payload.substr(0, delimiter);
        std::string message = payload.substr(delimiter + 1);

        std::cout << "[KAFKA] Received message from "
                  << username << '\n';

        // 6. Save to MySQL, then commit the Kafka offset.
        if (insertChatMessage(dbc, username, message))
        {
            rd_kafka_resp_err_t commitResult =
                rd_kafka_commit_message(
                    consumer, kafkaMessage, 0);

            if (commitResult != RD_KAFKA_RESP_ERR_NO_ERROR)
            {
                std::cerr << "Kafka offset commit failed: "
                          << rd_kafka_err2str(commitResult) << '\n';
            }
        }
        else
        {
            std::cerr << "Database insert failed. "
                      << "Kafka message will not be committed.\n";
        }

        rd_kafka_message_destroy(kafkaMessage);
    }

    // Normally reached only if the loop is later changed to stop.
    rd_kafka_consumer_close(consumer);
    rd_kafka_destroy(consumer);
    SQLDisconnect(dbc);
    SQLFreeHandle(SQL_HANDLE_DBC, dbc);
    SQLFreeHandle(SQL_HANDLE_ENV, env);

    return 0;
}
