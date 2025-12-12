// master.cpp
// Usage: ./master <port>
// Simple Master server: accepts registrations, heartbeats, placement requests, confirm, get_locations.
// Minimal re-replication support.

#include <bits/stdc++.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <thread>
#include <mutex>
#include <chrono>

using namespace std;
using ll = long long;

struct NodeInfo {
    string host;
    int port;
    double last_heartbeat;
    bool alive;
};

struct FileMeta {
    int num_chunks;
    // chunk_idx -> list of node_ids
    unordered_map<int, vector<string>> chunks;
};

mutex mtx;
unordered_map<string, NodeInfo> datanodes; // node_id -> info
unordered_map<string, FileMeta> files; // filename -> metadata

int SERVER_PORT = 6000;
const double HEARTBEAT_TIMEOUT = 8.0;
const int REPLICATION_FACTOR = 2;
const int CHECK_INTERVAL = 3;

void send_line(int sock, const string &s) {
    string out = s + "\n";
    send(sock, out.c_str(), out.size(), 0);
}

string recv_line(int sock) {
    string line;
    char c;
    while (true) {
        ssize_t n = recv(sock, &c, 1, 0);
        if (n <= 0) return "";
        if (c == '\n') break;
        line.push_back(c);
    }
    return line;
}

void handle_client(int client_sock) {
    string line = recv_line(client_sock);
    if (line.empty()) { close(client_sock); return; }
    // commands:
    // REGISTER <node_id> <host> <port>
    // HEARTBEAT <node_id>
    // PLACEMENT <filename> <num_chunks>
    // CONFIRM <filename> <chunk_idx> <node_id>
    // GETLOC <filename>
    vector<string> parts;
    {
        istringstream iss(line);
        string token;
        while (iss >> token) parts.push_back(token);
    }
    if (parts.empty()) { close(client_sock); return; }
    string cmd = parts[0];
    if (cmd == "REGISTER" && parts.size() == 4) {
        string node_id = parts[1], host = parts[2]; int port = stoi(parts[3]);
        lock_guard<mutex> lk(mtx);
        datanodes[node_id] = NodeInfo{host, port, (double)chrono::duration<double>(chrono::system_clock::now().time_since_epoch()).count(), true};
        send_line(client_sock, "OK");
    } else if (cmd == "HEARTBEAT" && parts.size() == 2) {
        string node_id = parts[1];
        lock_guard<mutex> lk(mtx);
        if (datanodes.count(node_id)) {
            datanodes[node_id].last_heartbeat = (double)chrono::duration<double>(chrono::system_clock::now().time_since_epoch()).count();
            datanodes[node_id].alive = true;
            send_line(client_sock, "OK");
        } else send_line(client_sock, "UNKNOWN");
    } else if (cmd == "PLACEMENT" && parts.size() == 3) {
        string filename = parts[1];
        int num_chunks = stoi(parts[2]);
        lock_guard<mutex> lk(mtx);
        vector<string> live;
        for (auto &p : datanodes) if (p.second.alive) live.push_back(p.first);
        if (live.empty()) {
            send_line(client_sock, "ERROR no_datanodes");
        } else {
            FileMeta fm; fm.num_chunks = num_chunks;
            // choose R nodes (random)
            for (int i = 0; i < num_chunks; ++i) {
                vector<string> choose;
                // sample min(REPLICATION_FACTOR, live.size())
                int r = min((int)live.size(), REPLICATION_FACTOR);
                // simple random selection without replacement
                vector<int> idx(live.size()); iota(idx.begin(), idx.end(), 0);
                random_shuffle(idx.begin(), idx.end());
                for (int j = 0; j < r; ++j) choose.push_back(live[idx[j]]);
                fm.chunks[i] = choose;
            }
            files[filename] = fm;
            // respond: PLACEMENT_OK idx:node1,node2;...
            ostringstream oss;
            oss << "PLACEMENT_OK";
            for (auto &kv : fm.chunks) {
                oss << " " << kv.first << ":";
                for (size_t k = 0; k < kv.second.size(); ++k) {
                    if (k) oss << ",";
                    oss << kv.second[k];
                }
            }
            send_line(client_sock, oss.str());
        }
    } else if (cmd == "CONFIRM" && parts.size() == 4) {
        string filename = parts[1]; int idx = stoi(parts[2]); string node_id = parts[3];
        lock_guard<mutex> lk(mtx);
        if (!files.count(filename)) { send_line(client_sock, "ERROR unknown_file"); }
        else {
            auto &vec = files[filename].chunks[idx];
            if (find(vec.begin(), vec.end(), node_id) == vec.end()) vec.push_back(node_id);
            send_line(client_sock, "OK");
        }
    } else if (cmd == "GETLOC" && parts.size() == 2) {
        string filename = parts[1];
        lock_guard<mutex> lk(mtx);
        if (!files.count(filename)) send_line(client_sock, "ERROR not_found");
        else {
            auto &fm = files[filename];
            ostringstream oss;
            oss << "LOC_OK";
            for (auto &kv : fm.chunks) {
                oss << " " << kv.first << ":";
                for (size_t k = 0; k < kv.second.size(); ++k) {
                    if (k) oss << ",";
                    oss << kv.second[k];
                }
            }
            send_line(client_sock, oss.str());
        }
    } else {
        send_line(client_sock, "ERROR bad_cmd");
    }
    close(client_sock);
}

void watch_nodes() {
    while (true) {
        this_thread::sleep_for(chrono::seconds(CHECK_INTERVAL));
        double now = (double)chrono::duration<double>(chrono::system_clock::now().time_since_epoch()).count();
        vector<string> dead;
        {
            lock_guard<mutex> lk(mtx);
            for (auto &p : datanodes) {
                if (p.second.alive && now - p.second.last_heartbeat > HEARTBEAT_TIMEOUT) {
                    p.second.alive = false;
                    dead.push_back(p.first);
                    cerr << "[Master] Node timed out: " << p.first << endl;
                }
            }
        }
        if (!dead.empty()) {
            // re-replication: for each file chunk, remove dead nodes and ensure replication factor
            lock_guard<mutex> lk(mtx);
            vector<string> live;
            for (auto &p : datanodes) if (p.second.alive) live.push_back(p.first);
            if (live.empty()) { cerr << "[Master] No live nodes to re-replicate\n"; continue; }
            for (auto &fkv : files) {
                string fname = fkv.first;
                auto &fm = fkv.second;
                for (auto &ckv : fm.chunks) {
                    int idx = ckv.first;
                    auto &nodes = ckv.second;
                    // remove dead
                    for (auto &d : dead) nodes.erase(remove(nodes.begin(), nodes.end(), d), nodes.end());
                    // re-replicate until nodes.size() >= REPLICATION_FACTOR
                    while ((int)nodes.size() < min(REPLICATION_FACTOR, (int)live.size())) {
                        // pick candidate
                        string target;
                        for (auto &cand : live) if (find(nodes.begin(), nodes.end(), cand) == nodes.end()) { target = cand; break; }
                        if (target.empty()) break;
                        // find source (existing node)
                        string src;
                        if (!nodes.empty()) src = nodes[0];
                        else { // no source - data lost
                            cerr << "[Master] No source to re-replicate " << fname << ":" << idx << "\n";
                            break;
                        }
                        // send replicate command: we contact target datanode and instruct to replicate from src
                        auto tinfo = datanodes[target];
                        auto sinfo = datanodes[src];
                        // connect
                        int s = socket(AF_INET, SOCK_STREAM, 0);
                        if (s < 0) { perror("socket"); break; }
                        sockaddr_in addr{};
                        addr.sin_family = AF_INET; addr.sin_port = htons(tinfo.port);
                        inet_pton(AF_INET, tinfo.host.c_str(), &addr.sin_addr);
                        if (connect(s, (sockaddr*)&addr, sizeof(addr)) == 0) {
                            // send: REPLICATE <filename> <chunk_idx> <src_host> <src_port>
                            ostringstream oss;
                            oss << "REPLICATE " << fname << " " << idx << " " << sinfo.host << " " << sinfo.port << "\n";
                            string cmd = oss.str();
                            send(s, cmd.c_str(), cmd.size(), 0);
                            // read reply line
                            char buf[1024]; int n = recv(s, buf, sizeof(buf)-1, 0);
                            if (n > 0) {
                                buf[n] = 0;
                                string resp(buf);
                                // expected OK or ERROR
                            }
                            close(s);
                            nodes.push_back(target);
                            cerr << "[Master] Scheduled replication of " << fname << ":" << idx << " -> " << target << "\n";
                        } else {
                            close(s);
                            cerr << "[Master] Failed to contact target datanode for replication\n";
                            break;
                        }
                    }
                }
            }
        }
    }
}

int main(int argc, char **argv) {
    if (argc >= 2) SERVER_PORT = stoi(argv[1]);
    int sock = socket(AF_INET, SOCK_STREAM, 0);
    int opt = 1; setsockopt(sock, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
    sockaddr_in addr{}; addr.sin_family = AF_INET; addr.sin_addr.s_addr = INADDR_ANY; addr.sin_port = htons(SERVER_PORT);
    if (bind(sock, (sockaddr*)&addr, sizeof(addr)) < 0) { perror("bind"); return 1; }
    if (listen(sock, 8) < 0) { perror("listen"); return 1; }
    cerr << "[Master] Listening on port " << SERVER_PORT << "\n";
    thread watcher(watch_nodes);
    watcher.detach();
    while (true) {
        sockaddr_in cli{}; socklen_t len = sizeof(cli);
        int cs = accept(sock, (sockaddr*)&cli, &len);
        if (cs >= 0) {
            thread t(handle_client, cs);
            t.detach();
        }
    }
    close(sock);
    return 0;
}
