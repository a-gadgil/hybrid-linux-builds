#include <hiredis/hiredis.h>
#include <libpq-fe.h>

#include <atomic>
#include <csignal>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <sstream>
#include <string>
#include <thread>
#include <chrono>

namespace fs = std::filesystem;

namespace {
std::atomic<bool> g_shutdown{false};

void handle_signal(int /*signum*/) {
    // Async-signal-safe: only flip an atomic flag
    g_shutdown.store(true, std::memory_order_relaxed);
}

std::string env_or(const char* key, const std::string& fallback) {
    const char* val = std::getenv(key);
    return (val && val[0] != '\0') ? std::string(val) : fallback;
}

void split_host_port(const std::string& addr, std::string& host, int& port) {
    auto pos = addr.rfind(':');
    if (pos == std::string::npos) {
        host = addr;
        port = 6379;
        return;
    }
    host = addr.substr(0, pos);
    port = std::stoi(addr.substr(pos + 1));
}

bool ensure_consumer_group(redisContext* r, const std::string& stream, const std::string& group) {
    auto* reply = static_cast<redisReply*>(
        redisCommand(r, "XGROUP CREATE %s %s $ MKSTREAM", stream.c_str(), group.c_str()));
    if (!reply) {
        std::cerr << "redis XGROUP CREATE error: " << r->errstr << "\n";
        return false;
    }
    bool ok = true;
    if (reply->type == REDIS_REPLY_ERROR) {
        std::string err(reply->str, reply->len);
        // Group already exists is fine (idempotent startup)
        if (err.find("BUSYGROUP") == std::string::npos) {
            std::cerr << "XGROUP CREATE failed: " << err << "\n";
            ok = false;
        }
    }
    freeReplyObject(reply);
    return ok;
}

bool update_job_status(PGconn* pg,
                       const std::string& job_id,
                       const std::string& status,
                       const std::string& worker_id,
                       const std::string& result_path,
                       const std::string& error_msg) {
    const char* sql =
        "UPDATE jobs "
        "SET status = $1, worker_id = $2, result_path = NULLIF($3, ''), "
        "    error_msg = NULLIF($4, ''), updated_at = NOW() "
        "WHERE id = $5::uuid";

    const char* params[5] = {
        status.c_str(),
        worker_id.c_str(),
        result_path.c_str(),
        error_msg.c_str(),
        job_id.c_str()
    };

    PGresult* res = PQexecParams(pg, sql, 5, nullptr, params, nullptr, nullptr, 0);
    if (!res) {
        std::cerr << "PQexecParams returned null\n";
        return false;
    }
    ExecStatusType st = PQresultStatus(res);
    if (st != PGRES_COMMAND_OK) {
        std::cerr << "DB update failed for " << job_id << ": " << PQerrorMessage(pg) << "\n";
        PQclear(res);
        return false;
    }
    PQclear(res);
    return true;
}

std::string process_job(const std::string& job_id,
                        const std::string& type,
                        const std::string& payload,
                        const std::string& blob_dir,
                        const std::string& worker_id) {
    if (type == "sleep_test") {
        // Useful for testing SIGTERM draining & PEL recovery
        std::this_thread::sleep_for(std::chrono::seconds(3));
    }

    fs::create_directories(blob_dir);
    fs::path out_path = fs::path(blob_dir) / (job_id + ".result.txt");

    std::ofstream out(out_path);
    if (!out) {
        throw std::runtime_error("failed to open output file: " + out_path.string());
    }
    out << "job_id=" << job_id << "\n"
        << "type=" << type << "\n"
        << "worker_id=" << worker_id << "\n"
        << "payload=" << payload << "\n";
    out.close();

    return out_path.string();
}

}  // namespace

int main() {
    struct sigaction sa {};
    sa.sa_handler = handle_signal;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = 0;  // Do not restart syscalls; let blocking reads wake on signal
    sigaction(SIGTERM, &sa, nullptr);
    sigaction(SIGINT, &sa, nullptr);

    const std::string redis_addr = env_or("REDIS_ADDR", "127.0.0.1:6379");
    const std::string db_url     = env_or("DATABASE_URL", "postgres://postgres:postgres@127.0.0.1:5432/jobs?sslmode=disable");
    const std::string worker_id  = env_or("WORKER_ID", "worker-1");
    const std::string blob_dir   = env_or("BLOB_DIR", "/var/lib/jobs/blobs");
    const std::string stream     = env_or("STREAM_KEY", "jobs:stream");
    const std::string group      = env_or("CONSUMER_GROUP", "workers");

    std::string redis_host;
    int redis_port = 6379;
    split_host_port(redis_addr, redis_host, redis_port);

    redisContext* r = redisConnect(redis_host.c_str(), redis_port);
    if (!r || r->err) {
        std::cerr << "redis connect failed: " << (r ? r->errstr : "alloc error") << "\n";
        if (r) redisFree(r);
        return 1;
    }

    PGconn* pg = PQconnectdb(db_url.c_str());
    if (PQstatus(pg) != CONNECTION_OK) {
        std::cerr << "postgres connect failed: " << PQerrorMessage(pg) << "\n";
        PQfinish(pg);
        redisFree(r);
        return 1;
    }

    if (!ensure_consumer_group(r, stream, group)) {
        PQfinish(pg);
        redisFree(r);
        return 1;
    }

    std::cout << "job-worker (" << worker_id << ") listening on " << redis_addr
              << " stream=" << stream << " group=" << group
              << " blobs=" << blob_dir << std::endl;

    while (!g_shutdown.load(std::memory_order_relaxed)) {
        // BLOCK 2000ms so SIGTERM is noticed promptly even when idle
        auto* reply = static_cast<redisReply*>(redisCommand(
            r, "XREADGROUP GROUP %s %s COUNT 1 BLOCK 2000 STREAMS %s >",
            group.c_str(), worker_id.c_str(), stream.c_str()));

        if (!reply) {
            if (g_shutdown.load(std::memory_order_relaxed)) break;
            std::cerr << "redis read error: " << r->errstr << "\n";
            std::this_thread::sleep_for(std::chrono::seconds(1));
            continue;
        }

        if (reply->type == REDIS_REPLY_NIL || reply->type != REDIS_REPLY_ARRAY || reply->elements == 0) {
            freeReplyObject(reply);
            continue;
        }

        // XREADGROUP structure: [ [ stream_name, [ [ entry_id, [k1, v1, k2, v2, ...] ] ] ] ]
        redisReply* stream_arr = reply->element[0];
        redisReply* entries = stream_arr->element[1];
        for (size_t i = 0; i < entries->elements; ++i) {
            redisReply* entry = entries->element[i];
            std::string entry_id(entry->element[0]->str, entry->element[0]->len);
            redisReply* fields = entry->element[1];

            std::string job_id, type, payload = "{}";
            for (size_t j = 0; j + 1 < fields->elements; j += 2) {
                std::string k(fields->element[j]->str, fields->element[j]->len);
                std::string v(fields->element[j + 1]->str, fields->element[j + 1]->len);
                if (k == "job_id") job_id = v;
                else if (k == "type") type = v;
                else if (k == "payload") payload = v;
            }

            if (job_id.empty()) {
                std::cerr << "skipping entry " << entry_id << " with empty job_id\n";
                auto* ack = static_cast<redisReply*>(
                    redisCommand(r, "XACK %s %s %s", stream.c_str(), group.c_str(), entry_id.c_str()));
                if (ack) freeReplyObject(ack);
                continue;
            }

            std::cout << "processing job=" << job_id << " type=" << type
                      << " entry=" << entry_id << std::endl;

            update_job_status(pg, job_id, "processing", worker_id, "", "");

            try {
                std::string result_path = process_job(job_id, type, payload, blob_dir, worker_id);
                update_job_status(pg, job_id, "done", worker_id, result_path, "");
                std::cout << "done job=" << job_id << " result=" << result_path << std::endl;
            } catch (const std::exception& ex) {
                std::cerr << "failed job=" << job_id << ": " << ex.what() << "\n";
                update_job_status(pg, job_id, "failed", worker_id, "", ex.what());
            }

            // Acknowledge only after Postgres update completes
            auto* ack = static_cast<redisReply*>(
                redisCommand(r, "XACK %s %s %s", stream.c_str(), group.c_str(), entry_id.c_str()));
            if (ack) freeReplyObject(ack);
        }

        freeReplyObject(reply);
    }

    std::cout << "shutdown signal received, job-worker (" << worker_id << ") stopped cleanly" << std::endl;
    PQfinish(pg);
    redisFree(r);
    return 0;
}