# Mini Redis Engine 

A high-performance, single-threaded, binary-safe Redis clone built from scratch in pure Python using asynchronous I/O and low-level systems architecture patterns.

## Features 
* **Network Multiplexing:** Leverages Windows IOCP via `asyncio` to handle multiple concurrent client connections seamlessly on a single thread.
* **RESP2 Protocol Parser:** A custom, low-level implementation of the Redis Serialization Protocol that is fully binary-safe.
* **Durability (AOF Persistence):** Offloads mutations to a background worker thread-pool using Write-Ahead Logging (WAL) principles to guarantee zero network event loop degradation.
* **Background Compaction Engine (BCE):** Implements non-blocking out-of-band log rewriting (`BGREWRITEAOF`) utilizing an atomic file swap mechanism and a live mutation accumulator buffer to prevent data loss.

## Performance & Benchmarks 
Tested on an **11th Gen Intel Core i5-11320H @ 3.20GHz** with 50 concurrent client pipelines over local sockets:

* **Throughput:** ~4,400 - 5,000+ Operations/second (OPS)
* **Average Latency:** ~0.22 ms per operation

## Project Architecture 
```text
mini_redis/
│
├── miniredis/              # Core Database Package
│   ├── __init__.py
│   ├── server.py           # Network Loop & Command Routing
│   ├── protocol.py         # RESP Parser & Encoder
│   ├── storage.py          # In-Memory Datastore & Lazy Expiry
│   └── aof.py              # WAL Manager & Compaction Engine
│
├── main.py                 # Application Entrypoint
├── benchmark.py            # High-Throughput Stress Tester
└── .gitignore
