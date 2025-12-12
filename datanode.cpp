// datanode.cpp
// Usage: ./datanode <node_id> <host> <port> <master_host> <master_port> <storage_dir>
// Example: ./datanode node1 127.0.0.1 7001 127.0.0.1 6000 ./node1_storage

#include <bits/stdc++.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <thread>
#include <mutex>
#include <sys/stat.h>
#include <fcntl.h>

using namespace std;

string NODE_ID, HOST;
int PORT;
string MASTER_HOST;
int MASTER_PORT;
string STORAGE_DIR;
const int HEARTBEAT_INTERVAL = 2;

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

void register_with_master() {
    int s = socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in addr{}; addr.sin_family = AF_INET; addr.sin_port = htons(MASTER_PORT);
    inet_pton(AF_INET, MASTER_HOST.c_str(), &addr.sin_addr);
    if (connect(s, (sockaddr*)&addr, sizeof(addr)) == 0) {
        ostringstream oss; oss << "REGISTER " << NODE_ID << " " << HOST << " " << PORT << "\n";
        send(s, oss.str().c_str(), oss.str().size(), 0);
        char buf[256]; int n = recv(s, buf, sizeof(buf)-1, 0);
        if (n>0) { buf[n]=0; /* response */ }
    }
    close(s);
}

void heartbeat_loop() {
    while (true) {
        int s = socket(AF_INET, SOCK_STREAM, 0);
        sockaddr_in addr{}; addr.sin_family = AF_INET; addr.sin_port = htons(MASTER_PORT);
        inet_pton(AF_INET, MASTER_HOST.c_str(), &addr.sin_addr);
        if (connect(s, (sockaddr*)&addr, sizeof(addr)) == 0) {
            ostringstream oss; oss << "HEARTBEAT " << NODE_ID << "\n";
            send(s, oss.str().c_str(), oss.str().size(), 0);
            char buf[128]; int n = recv(s, buf, sizeof(buf)-1, 0);
            if (n>0) { /* ok */ }
            close(s);
        } else {
            close(s);
        }
        this_thread::sleep_for(chrono::seconds(HEARTBEAT_INTERVAL));
    }
}

void ensure_dir(const string &p) {
    struct stat st;
    if (stat(p.c_str(), &st) != 0) mkdir(p.c_str(), 0755);
}

void handle_connection(int cs) {
    string line = recv_line(cs);
    if (line.empty()) { close(cs); return; }
    // Commands:
    // STORE <filename> <chunk_idx> <len>\n[<len> bytes]
    // GET <filename> <chunk_idx>
    // REPLICATE <filename> <chunk_idx> <src_host> <src_port>
    vector<string> parts;
    {
        istringstream iss(line);
        string t;
        while (iss >> t) parts.push_back(t);
    }
    if (parts.empty()) { close(cs); return; }
    string cmd = parts[0];
    if (cmd == "STORE" && parts.size() == 4) {
        string fname = parts[1]; int idx = stoi(parts[2]); int len = stoi(parts[3]);
        string path = STORAGE_DIR + "/" + fname + ".chunk" + to_string(idx);
        // read len bytes
        FILE *f = fopen(path.c_str(), "wb");
        if (!f) { send_line(cs, "ERROR open"); close(cs); return; }
        int remaining = len;
        char buf[4096];
        while (remaining > 0) {
            int toread = min(remaining, (int)sizeof(buf));
            ssize_t r = recv(cs, buf, toread, 0);
            if (r <= 0) break;
            fwrite(buf, 1, r, f);
            remaining -= r;
        }
        fclose(f);
        send_line(cs, "OK");
    } else if (cmd == "GET" && parts.size() == 3) {
        string fname = parts[1]; int idx = stoi(parts[2]);
        string path = STORAGE_DIR + "/" + fname + ".chunk" + to_string(idx);
        FILE *f = fopen(path.c_str(), "rb");
        if (!f) { send_line(cs, "ERROR missing"); close(cs); return; }
        fseek(f, 0, SEEK_END);
        int sz = ftell(f);
        fseek(f, 0, SEEK_SET);
        ostringstream oss; oss << "OK " << sz << "\n";
        string hdr = oss.str();
        send(cs, hdr.c_str(), hdr.size(), 0);
        // send data
        char buf[4096];
        int rem = sz;
        while (rem > 0) {
            int r = fread(buf, 1, sizeof(buf), f);
            if (r <= 0) break;
            send(cs, buf, r, 0);
            rem -= r;
        }
        fclose(f);
    } else if (cmd == "REPLICATE" && parts.size() == 5) {
        string fname = parts[1]; int idx = stoi(parts[2]); string src_host = parts[3]; int src_port = stoi(parts[4]);
        // contact source and get chunk
        int s = socket(AF_INET, SOCK_STREAM, 0);
        sockaddr_in addr{}; addr.sin_family = AF_INET; addr.sin_port = htons(src_port);
        inet_pton(AF_INET, src_host.c_str(), &addr.sin_addr);
        if (connect(s, (sockaddr*)&addr, sizeof(addr)) == 0) {
            // send GET
            ostringstream oss; oss << "GET " << fname << " " << idx << "\n";
            send(s, oss.str().c_str(), oss.str().size(), 0);
            // read header
            string hdr;
            char c;
            while (true) {
                ssize_t n = recv(s, &c, 1, 0);
                if (n <= 0) break;
                if (c == '\n') break;
                hdr.push_back(c);
            }
            if (hdr.rfind("OK ", 0) == 0) {
                int len = stoi(hdr.substr(3));
                string path = STORAGE_DIR + "/" + fname + ".chunk" + to_string(idx);
                FILE *f = fopen(path.c_str(), "wb");
                int remaining = len;
                char buf[4096];
                while (remaining > 0) {
                    int toread = min(remaining, (int)sizeof(buf));
                    ssize_t r = recv(s, buf, toread, 0);
                    if (r <= 0) break;
                    fwrite(buf, 1, r, f);
                    remaining -= r;
                }
                if (f) fclose(f);
                send_line(cs, "OK");
            } else {
                send_line(cs, "ERROR src_missing");
            }
            close(s);
        } else {
            send_line(cs, "ERROR connect_src");
        }
    } else {
        send_line(cs, "ERROR bad_cmd");
    }
    close(cs);
}

int main(int argc, char **argv) {
    if (argc < 7) {
        cerr << "Usage: ./datanode <node_id> <host> <port> <master_host> <master_port> <storage_dir>\n";
        return 1;
    }
    NODE_ID = argv[1]; HOST = argv[2]; PORT = stoi(argv[3]);
    MASTER_HOST = argv[4]; MASTER_PORT = stoi(argv[5]); STORAGE_DIR = argv[6];
    ensure_dir(STORAGE_DIR);
    // start server
    int sock = socket(AF_INET, SOCK_STREAM, 0);
    int opt = 1; setsockopt(sock, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
    sockaddr_in addr{}; addr.sin_family = AF_INET; addr.sin_port = htons(PORT);
    inet_pton(AF_INET, HOST.c_str(), &addr.sin_addr);
    if (bind(sock, (sockaddr*)&addr, sizeof(addr)) < 0) { perror("bind"); return 1; }
    if (listen(sock, 8) < 0) { perror("listen"); return 1; }
    // register with master
    register_with_master();
    thread hb(heartbeat_loop);
    hb.detach();
    cerr << "[DataNode] " << NODE_ID << " listening on " << HOST << ":" << PORT << " storage=" << STORAGE_DIR << "\n";
    while (true) {
        sockaddr_in cli{}; socklen_t len = sizeof(cli);
        int cs = accept(sock, (sockaddr*)&cli, &len);
        if (cs >= 0) {
            thread t(handle_connection, cs);
            t.detach();
        }
    }
    close(sock);
    return 0;
}
