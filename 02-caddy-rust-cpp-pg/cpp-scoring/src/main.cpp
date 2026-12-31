#include <cmath>
#include <cstdlib>
#include <iostream>
#include <string>
#include <vector>
#include <httplib.h>
#include <libpq-fe.h>
#include <nlohmann/json.hpp>

using json = nlohmann::json;

int main() {
    const char* db_env = std::getenv("DATABASE_URL");
    std::string db_url = db_env ? db_env : "host=127.0.0.1 port=5432 dbname=telemetry user=scoring_rw password=scoring_local_pass";
    const char* port_env = std::getenv("PORT");
    int port = port_env ? std::stoi(port_env) : 6003;

    httplib::Server svr;

    svr.Get("/score/health", [](const httplib::Request&, httplib::Response& res) {
        res.set_content("ok", "text/plain");
    });

    svr.Post(R"(/score/host/([A-Za-z0-9._-]+))", [&](const httplib::Request& req, httplib::Response& res) {
        std::string host_id = req.matches[1];
        PGconn* conn = PQconnectdb(db_url.c_str());
        if (PQstatus(conn) != CONNECTION_OK) {
            res.status = 500;
            res.set_content(json{{"error", PQerrorMessage(conn)}}.dump(), "application/json");
            PQfinish(conn);
            return;
        }

        const char* param[1] = {host_id.c_str()};
        PGresult* r = PQexecParams(
            conn,
            "SELECT cpu_pct FROM metric_samples WHERE host_id = $1 ORDER BY recorded_at DESC LIMIT 30",
            1, nullptr, param, nullptr, nullptr, 0
        );

        std::vector<double> vals;
        if (PQresultStatus(r) == PGRES_TUPLES_OK) {
            int rows = PQntuples(r);
            for (int i = rows - 1; i >= 0; --i) {
                vals.push_back(std::stod(PQgetvalue(r, i, 0)));
            }
        }
        PQclear(r);

        if (vals.empty()) {
            PQfinish(conn);
            res.status = 404;
            res.set_content(json{{"error", "no samples found"}}.dump(), "application/json");
            return;
        }

        double mean = 0.0, ewma = vals[0], alpha = 0.3;
        for (double v : vals) {
            mean += v;
            ewma = alpha * v + (1.0 - alpha) * ewma;
        }
        mean /= vals.size();

        double var = 0.0;
        for (double v : vals) var += (v - mean) * (v - mean);
        double stddev = std::sqrt(var / vals.size());
        double latest = vals.back();
        double z = (stddev > 1e-6) ? (latest - mean) / stddev : 0.0;
        bool is_anomaly = std::fabs(z) >= 2.0;

        std::string s_latest = std::to_string(latest);
        std::string s_z = std::to_string(z);
        std::string s_ewma = std::to_string(ewma);
        std::string s_anom = is_anomaly ? "true" : "false";
        const char* ins_params[5] = {host_id.c_str(), s_latest.c_str(), s_z.c_str(), s_ewma.c_str(), s_anom.c_str()};

        PGresult* ins = PQexecParams(
            conn,
            "INSERT INTO anomaly_events (host_id, metric_name, latest_val, z_score, ewma, is_anomaly) "
            "VALUES ($1, 'cpu_pct', $2, $3, $4, $5)",
            5, nullptr, ins_params, nullptr, nullptr, 0
        );
        PQclear(ins);
        PQfinish(conn);

        res.set_content(json{
            {"host_id", host_id},
            {"samples_used", vals.size()},
            {"latest_cpu_pct", latest},
            {"z_score", z},
            {"ewma", ewma},
            {"is_anomaly", is_anomaly}
        }.dump(), "application/json");
    });

    std::cout << "scoring-api listening on http://127.0.0.1:" << port << std::endl;
    svr.listen("127.0.0.1", port);
    return 0;
}