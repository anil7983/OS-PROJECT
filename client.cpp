#include <bits/stdc++.h>
#include <sys/socket.h>
#include <arpa/inet.h>
#include <unistd.h>

using namespace std;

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

string ask_master(const string &master_host, int master_port, const string &req) {
    int s = socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in addr{}; addr.sin_family = AF_INET; addr.sin_port = htons(master_port);
    inet_pton(AF_INET, master_host.c_str(), &addr.sin_addr);
    if (connect(s, (sockaddr*)&addr, sizeof(addr)) < 0) { close(s); return ""; }
    send(s, (req + "\n").c_str(), req.size()+1, 0);
    string resp = recv_line(s);
    close(s);
    return resp;
}

// small helper mapping - adjust as you run datanodes
unordered_map<string,int> mapping_template = { {"node1",7001}, {"node2",7002}, {"node3",7003} };

void upload_file(const string &filename, const string &master_host, int master_port, int chunk_size) {
    // get file size
    ifstream in(filename, ios::binary | ios::ate);
    if (!in.is_open()) { cerr << "Cannot open file\n"; return; }
    int filesize = (int)in.tellg(); in.seekg(0);
    int num_chunks = (filesize + chunk_size - 1) / chunk_size;
    // request placement
    ostringstream oss; oss << "PLACEMENT " << filename << " " << num_chunks;
    string resp = ask_master(master_host, master_port, oss.str());
    if (resp.rfind("PLACEMENT_OK", 0) != 0) { cerr << "Master placement error: " << resp << "\n"; return; }
    // parse placements: "PLACEMENT_OK 0:node1,node2 1:node2,node3 ..."
    unordered_map<int, vector<string>> placements;
    {
        istringstream iss(resp);
        string token; iss >> token; // remove PLACEMENT_OK
        while (iss >> token) {
            auto pos = token.find(':');
            if (pos==string::npos) continue;
            int idx = stoi(token.substr(0,pos));
            string nodes = token.substr(pos+1);
            vector<string> arr;
            string cur; for (char c : nodes) { if (c==',') { if (!cur.empty()) {arr.push_back(cur); cur.clear();} } else cur.push_back(c); }
            if (!cur.empty()) arr.push_back(cur);
            placements[idx] = arr;
        }
    }
    // open file and send chunks
    ifstream f(filename, ios::binary);
    for (int i = 0; i < num_chunks; ++i) {
        vector<char> buf(chunk_size);
        f.read(buf.data(), chunk_size);
        int read = (int)f.gcount();
        auto &nodes = placements[i];
        for (auto &nid : nodes) {
            if (!mapping_template.count(nid)) { cerr << "Unknown node id " << nid << " - update mapping in client\n"; continue; }
            int port = mapping_template[nid];
            int s = socket(AF_INET, SOCK_STREAM, 0);
            sockaddr_in addr{}; addr.sin_family = AF_INET; addr.sin_port = htons(port);
            inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);
            if (connect(s, (sockaddr*)&addr, sizeof(addr)) == 0) {
                // send STORE filename idx len\n + data
                ostringstream header; header << "STORE " << filename << " " << i << " " << read << "\n";
                string h = header.str();
                send(s, h.c_str(), h.size(), 0);
                send(s, buf.data(), read, 0);
                string reply = recv_line(s);
                // confirm to master
                ostringstream conf; conf << "CONFIRM " << filename << " " << i << " " << nid;
                ask_master(master_host, master_port, conf.str());
                close(s);
            } else {
                close(s);
                cerr << "Failed to connect to datanode " << nid << "\n";
            }
        }
    }
    cerr << "Upload complete\n";
}

void download_file(const string &filename, const string &master_host, int master_port, const string &outpath) {
    ostringstream req; req << "GETLOC " << filename;
    string resp = ask_master(master_host, master_port, req.str());
    if (resp.rfind("LOC_OK", 0) != 0) { cerr << "Master getloc error: " << resp << "\n"; return; }
    unordered_map<int, vector<string>> placements;
    istringstream iss(resp);
    string token; iss >> token; // LOC_OK
    while (iss >> token) {
        auto pos = token.find(':');
        if (pos==string::npos) continue;
        int idx = stoi(token.substr(0,pos));
        string nodes = token.substr(pos+1);
        vector<string> arr; string cur;
        for (char c : nodes) { if (c==',') { if (!cur.empty()) {arr.push_back(cur); cur.clear();} } else cur.push_back(c); }
        if (!cur.empty()) arr.push_back(cur);
        placements[idx] = arr;
    }
    // get chunks in order and assemble
    vector<vector<char>> chunks;
    int max_idx = -1;
    for (auto &kv : placements) max_idx = max(max_idx, kv.first);
    for (int i = 0; i <= max_idx; ++i) {
        auto &nodes = placements[i];
        bool got = false;
        for (auto &nid : nodes) {
            if (!mapping_template.count(nid)) continue;
            int port = mapping_template[nid];
            int s = socket(AF_INET, SOCK_STREAM, 0);
            sockaddr_in addr{}; addr.sin_family = AF_INET; addr.sin_port = htons(port);
            inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);
            if (connect(s, (sockaddr*)&addr, sizeof(addr)) == 0) {
                ostringstream hdr; hdr << "GET " << filename << " " << i << "\n";
                send(s, hdr.str().c_str(), hdr.str().size(), 0);
                string resp = recv_line(s);
                if (resp.rfind("OK ", 0) == 0) {
                    int len = stoi(resp.substr(3));
                    vector<char> buf(len);
                    int rem = len;
                    while (rem > 0) {
                        ssize_t r = recv(s, buf.data() + (len - rem), rem, 0);
                        if (r <= 0) break;
                        rem -= r;
                    }
                    if (rem == 0) {
                        chunks.push_back(move(buf));
                        got = true;
                        close(s);
                        break;
                    }
                }
                close(s);
            }
        }
        if (!got) { cerr << "Failed to retrieve chunk " << i << "\n"; return; }
    }
    // write file
    ofstream out(outpath, ios::binary);
    for (auto &c : chunks) out.write(c.data(), c.size());
    out.close();
    cerr << "Downloaded to " << outpath << "\n";
}

int main(int argc, char **argv) {
    if (argc < 2) { cerr << "Usage: ./client upload|download ...\n"; return 1; }
    string cmd = argv[1];
    if (cmd == "upload") {
        if (argc < 6) { cerr << "Usage: ./client upload <filename> <master_host> <master_port> <chunk_size>\n"; return 1; }
        string filename = argv[2]; string master_host = argv[3]; int master_port = stoi(argv[4]); int chunk_size = stoi(argv[5]);
        upload_file(filename, master_host, master_port, chunk_size);
    } else if (cmd == "download") {
        if (argc < 6) { cerr << "Usage: ./client download <filename> <master_host> <master_port> <output_file>\n"; return 1; }
        string filename = argv[2]; string master_host = argv[3]; int master_port = stoi(argv[4]); string outpath = argv[5];
        download_file(filename, master_host, master_port, outpath);
    } else {
        cerr << "Unknown command\n";
    }
    return 0;
}
