# Distributed Matrix Multiplication (C++)

A master splits matrix A into row blocks and sends each block, with matrix B, to worker nodes over TCP sockets. The workers compute in parallel and the master combines the results.

## Concepts used
- Message passing with TCP sockets
- Data partitioning (row blocks)
- Load balancing with a shared task queue
- Fault tolerance: a failed worker's block is reassigned
- Verification against single-machine multiplication

## Compile (C++11 or later)

Linux / macOS:

    g++ -std=c++11 -O2 -pthread distributed_matrix.cpp -o distributed_matrix

Windows (MinGW-w64):

    g++ -std=c++11 -O2 -pthread distributed_matrix.cpp -o distributed_matrix.exe -lws2_32

## Run
On Linux/macOS use `./distributed_matrix`; on Windows use `.\distributed_matrix.exe`.

Demo (starts 3 workers inside one program, ports 5001-5003):

    ./distributed_matrix demo
    ./distributed_matrix demo 300 300 300

Separate terminals:

    ./distributed_matrix worker 5001
    ./distributed_matrix worker 5002
    ./distributed_matrix master 6 4 5 127.0.0.1:5001 127.0.0.1:5002

Different computers on the same network: start each worker with `worker 5001 any`, then give the master their IP addresses. There is no authentication, so use a trusted network only.

## Limitations
- Each worker handles one task at a time.
- A worker that stops responding without disconnecting will stall the master (no timeout).

## Author
Samsuddin Ahmed
