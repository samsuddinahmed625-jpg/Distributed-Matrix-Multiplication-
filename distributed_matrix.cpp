// Distributed matrix multiplication (master-worker model over TCP sockets).
//   distributed_matrix demo [M N P]
//   distributed_matrix worker PORT [any]
//   distributed_matrix master M N P IP:PORT [IP:PORT ...]
#ifdef _WIN32
  #include <winsock2.h>
  #include <ws2tcpip.h>
  typedef SOCKET Socket;
  #define CLOSE closesocket
#else
  #include <arpa/inet.h>
  #include <netinet/in.h>
  #include <sys/socket.h>
  #include <unistd.h>
  #include <csignal>
  typedef int Socket;
  #define INVALID_SOCKET (-1)
  #define CLOSE close
#endif

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <mutex>
#include <queue>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>
using namespace std;

struct Matrix {
    int rows, cols;
    vector<int64_t> data;
    Matrix(int r = 0, int c = 0) : rows(r), cols(c), data((size_t)r * c, 0) {}
    int64_t& at(int i, int j) { return data[(size_t)i * cols + j]; }
    int64_t at(int i, int j) const { return data[(size_t)i * cols + j]; }
};

Matrix multiply(const Matrix& a, const Matrix& b) {
    Matrix c(a.rows, b.cols);
    for (int i = 0; i < a.rows; i++)
        for (int k = 0; k < a.cols; k++)
            for (int j = 0; j < b.cols; j++)
                c.at(i, j) += a.at(i, k) * b.at(k, j);
    return c;
}

// ---------- Network helpers ----------
// Numbers are sent in the machine's own byte order (same CPU type assumed).
void sendAll(Socket s, const void* buf, size_t len) {
    const char* p = static_cast<const char*>(buf);
    while (len > 0) {
        int n = send(s, p, (int)min<size_t>(len, 65536), 0);
        if (n <= 0) throw runtime_error("send failed");
        p += n; len -= n;
    }
}

void recvAll(Socket s, void* buf, size_t len) {
    char* p = static_cast<char*>(buf);
    while (len > 0) {
        int n = recv(s, p, (int)min<size_t>(len, 65536), 0);
        if (n <= 0) throw runtime_error("receive failed");
        p += n; len -= n;
    }
}

void sendMatrix(Socket s, const Matrix& m) {
    int32_t dim[2] = {m.rows, m.cols};
    sendAll(s, dim, sizeof(dim));
    sendAll(s, m.data.data(), m.data.size() * sizeof(int64_t));
}

Matrix recvMatrix(Socket s) {
    int32_t dim[2];
    recvAll(s, dim, sizeof(dim));
    if (dim[0] < 1 || dim[1] < 1 || (int64_t)dim[0] * dim[1] > 25000000)
        throw runtime_error("invalid matrix size");
    Matrix m(dim[0], dim[1]);
    recvAll(s, m.data.data(), m.data.size() * sizeof(int64_t));
    return m;
}

sockaddr_in makeAddress(const string& ip, int port) {
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons((uint16_t)port);
    if (inet_pton(AF_INET, ip.c_str(), &addr.sin_addr) != 1)
        throw runtime_error("invalid IP address: " + ip);
    return addr;
}

// ---------- Worker ----------
Socket openServer(const string& ip, int port) {
    Socket s = socket(AF_INET, SOCK_STREAM, 0);
    if (s == INVALID_SOCKET) throw runtime_error("cannot create socket");
#ifndef _WIN32
    int yes = 1;
    setsockopt(s, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes));
#endif
    sockaddr_in addr = makeAddress(ip, port);
    if (::bind(s, (sockaddr*)&addr, sizeof(addr)) != 0 || listen(s, 16) != 0)
        throw runtime_error("cannot listen on port " + to_string(port));
    return s;
}

void serveForever(Socket server) {
    while (true) {
        Socket client = accept(server, nullptr, nullptr);
        if (client == INVALID_SOCKET) continue;
        try {
            Matrix a = recvMatrix(client);
            Matrix b = recvMatrix(client);
            if (a.cols != b.rows) throw runtime_error("size mismatch");
            sendMatrix(client, multiply(a, b));
        } catch (const exception& e) {
            cerr << "[worker] error: " << e.what() << endl;
        }
        CLOSE(client);
    }
}

// ---------- Master ----------
struct Address { string ip; int port; };

// Splits A into row blocks. A failed worker's block is given to another worker.
Matrix distributedMultiply(const Matrix& a, const Matrix& b, const vector<Address>& workers) {
    Matrix result(a.rows, b.cols);
    int parts = (int)workers.size() * 2;
    int block = max(1, (a.rows + parts - 1) / parts);

    queue<int> tasks;
    for (int start = 0; start < a.rows; start += block) tasks.push(start);
    atomic<int> remaining((int)tasks.size());
    mutex lock;

    auto serve = [&](Address w) {
        while (remaining > 0) {
            int start = -1;
            {
                lock_guard<mutex> g(lock);
                if (!tasks.empty()) { start = tasks.front(); tasks.pop(); }
            }
            if (start < 0) { this_thread::sleep_for(chrono::milliseconds(5)); continue; }

            int count = min(block, a.rows - start);
            Matrix part(count, a.cols);
            copy_n(a.data.begin() + (size_t)start * a.cols, part.data.size(), part.data.begin());

            Socket s = INVALID_SOCKET;
            try {
                s = socket(AF_INET, SOCK_STREAM, 0);
                sockaddr_in addr = makeAddress(w.ip, w.port);
                if (s == INVALID_SOCKET || connect(s, (sockaddr*)&addr, sizeof(addr)) != 0)
                    throw runtime_error("cannot connect");
                sendMatrix(s, part);
                sendMatrix(s, b);
                Matrix r = recvMatrix(s);
                if (r.rows != count || r.cols != b.cols) throw runtime_error("bad reply");
                copy(r.data.begin(), r.data.end(), result.data.begin() + (size_t)start * b.cols);
                CLOSE(s);
                lock_guard<mutex> g(lock);
                cout << "[master] rows " << start << "-" << start + count - 1
                     << " done by " << w.ip << ":" << w.port << endl;
                remaining--;
            } catch (const exception& e) {
                if (s != INVALID_SOCKET) CLOSE(s);
                lock_guard<mutex> g(lock);
                cout << "[master] worker " << w.ip << ":" << w.port << " failed: " << e.what() << endl;
                tasks.push(start);
                return;
            }
        }
    };

    vector<thread> threads;
    for (const auto& w : workers) threads.emplace_back(serve, w);
    for (auto& t : threads) t.join();
    if (remaining > 0) throw runtime_error("all workers failed; are they running?");
    return result;
}

// ---------- Program ----------
Matrix randomMatrix(int r, int c) {
    Matrix m(r, c);
    for (auto& v : m.data) v = rand() % 10;
    return m;
}

void show(const string& name, const Matrix& m) {
    if (m.rows > 10 || m.cols > 10) return;
    cout << "\n" << name << " =\n";
    for (int i = 0; i < m.rows; i++) {
        for (int j = 0; j < m.cols; j++) cout << m.at(i, j) << "\t";
        cout << "\n";
    }
}

void runJob(const vector<Address>& workers, int m, int n, int p) {
    if (m < 1 || n < 1 || p < 1 || m > 5000 || n > 5000 || p > 5000)
        throw runtime_error("sizes must be between 1 and 5000");
    Matrix a = randomMatrix(m, n), b = randomMatrix(n, p);
    Matrix c = distributedMultiply(a, b, workers);
    show("A", a);
    show("B", b);
    show("C = A x B", c);
    cout << "\nVerification: " << (c.data == multiply(a, b).data ? "PASSED" : "FAILED") << endl;
}

int main(int argc, char* argv[]) {
#ifdef _WIN32
    WSADATA wsa;
    if (WSAStartup(MAKEWORD(2, 2), &wsa) != 0) return 1;
#else
    signal(SIGPIPE, SIG_IGN);
#endif
    try {
        string mode = argc > 1 ? argv[1] : "demo";
        if (mode == "worker" && argc >= 3) {
            bool any = argc > 3 && string(argv[3]) == "any";
            Socket s = openServer(any ? "0.0.0.0" : "127.0.0.1", stoi(argv[2]));
            cout << "[worker] listening on port " << argv[2] << endl;
            serveForever(s);
        } else if (mode == "master" && argc >= 6) {
            vector<Address> workers;
            for (int i = 5; i < argc; i++) {
                string text = argv[i];
                size_t colon = text.find(':');
                if (colon == string::npos) throw runtime_error("use IP:PORT");
                workers.push_back({text.substr(0, colon), stoi(text.substr(colon + 1))});
            }
            runJob(workers, stoi(argv[2]), stoi(argv[3]), stoi(argv[4]));
        } else if (mode == "demo") {
            vector<Address> workers;
            for (int port = 5001; port <= 5003; port++) {
                thread(serveForever, openServer("127.0.0.1", port)).detach();
                workers.push_back({"127.0.0.1", port});
            }
            if (argc >= 5) runJob(workers, stoi(argv[2]), stoi(argv[3]), stoi(argv[4]));
            else runJob(workers, 6, 4, 5);
        } else {
            cout << "Usage: demo [M N P] | worker PORT [any] | master M N P IP:PORT...\n";
            return 1;
        }
    } catch (const exception& e) {
        cerr << "Error: " << e.what() << endl;
        return 1;
    }
    return 0;
}
