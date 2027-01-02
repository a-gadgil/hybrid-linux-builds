#include <nats/nats.h>
#include <pqxx/pqxx>

#include <csignal>
#include <cstdlib>
#include <iostream>
#include <string>

namespace {
volatile std::sig_atomic_t g_stop = 0;

void handle_signal(int) {
    g_stop = 1;
}

std::string env_or(const char* key, const std::string& fallback) {
    const char* val = std::getenv(key);
    return (val && *val != '\0') ? std::string(val) : fallback;
}
} // namespace

int main() {
    std::signal(SIGINT, handle_signal);
    std::signal(SIGTERM, handle_signal);

    const std::string db_url = env_or(
        "DATABASE_URL",
        "postgresql://lab_worker:CHANGE_ME_WORKER@127.0.0.1:5432/labdb"
    );
    const std::string nats_url = env_or("NATS_URL", "nats://127.0.0.1:4222");

    natsConnection* nc = nullptr;
    jsCtx* js = nullptr;
    natsSubscription* sub = nullptr;

    natsStatus s = natsConnection_ConnectTo(&nc, nats_url.c_str());
    if (s != NATS_OK) {
        std::cerr << "nats connect failed: " << natsStatus_GetText(s) << std::endl;
        return 1;
    }

    s = natsConnection_JetStream(&js, nc, nullptr);
    if (s != NATS_OK) {
        std::cerr << "jetstream init failed: " << natsStatus_GetText(s) << std::endl;
        natsConnection_Destroy(nc);
        return 1;
    }

    s = js_PullSubscribe(&sub, js, "events.new", "lab-worker", nullptr, nullptr, nullptr);
    if (s != NATS_OK) {
        std::cerr << "pull subscribe failed: " << natsStatus_GetText(s) << std::endl;
        jsCtx_Destroy(js);
        natsConnection_Destroy(nc);
        return 1;
    }

    std::cout << "lab-worker ready, listening on events.new" << std::endl;

    while (!g_stop) {
        natsMsgList list{};
        s = natsSubscription_Fetch(&list, sub, 1, 2000, nullptr);
        if (s == NATS_TIMEOUT) {
            continue;
        }
        if (s != NATS_OK) {
            std::cerr << "fetch error: " << natsStatus_GetText(s) << std::endl;
            continue;
        }

        for (int i = 0; i < list.Count; ++i) {
            natsMsg* msg = list.Msgs[i];
            std::string event_id(natsMsg_GetData(msg), natsMsg_GetDataLength(msg));

            try {
                pqxx::connection conn(db_url);
                pqxx::work txn(conn);
                txn.exec_params(
                    "UPDATE events "
                    "SET status = 'processed', "
                    "    result = jsonb_build_object('worker', 'cpp20', 'byte_len', octet_length(payload::text)), "
                    "    processed_at = now() "
                    "WHERE id = $1::uuid",
                    event_id
                );
                txn.commit();

                natsMsg_Ack(msg, nullptr);
                std::cout << "processed event " << event_id << std::endl;
            } catch (const std::exception& e) {
                std::cerr << "failed processing " << event_id << ": " << e.what() << std::endl;
                natsMsg_Nak(msg, nullptr);
            }
        }
        natsMsgList_Destroy(&list);
    }

    std::cout << "lab-worker shutting down" << std::endl;
    natsSubscription_Destroy(sub);
    jsCtx_Destroy(js);
    natsConnection_Destroy(nc);
    return 0;
}