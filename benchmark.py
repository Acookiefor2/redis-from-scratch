# benchmark.py
import asyncio
import time
import redis.asyncio as aioredis  # Use the async version of redis-py

# --- Configuration ---
TOTAL_REQUESTS = 10000
CONCURRENT_CLIENTS = 50
SERVER_HOST = '127.0.0.1'
SERVER_PORT = 6379

async def worker(client_id: int, requests_per_worker: int, client: aioredis.Redis):
    """A single concurrent client hammering the server with SET and GET."""
    for i in range(requests_per_worker):
        key = f"bench:key:{client_id}:{i}".encode()
        val = b"x" * 100 # 100-byte payload
        
        # 1. Test Write Performance
        await client.set(key, val)
        
        # 2. Test Read Performance
        await client.get(key)

async def run_benchmark():
    print(f"🏋️ Starting Benchmark against Mini Redis...")
    print(f"Total Requests: {TOTAL_REQUESTS * 2} ({TOTAL_REQUESTS} SETs + {TOTAL_REQUESTS} GETs)")
    print(f"Concurrency: {CONCURRENT_CLIENTS} simultaneous client pipelines\n")

    # Initialize the asynchronous client connection pool
    pool = aioredis.ConnectionPool(
        host=SERVER_HOST, 
        port=SERVER_PORT, 
        protocol=2,  # Stick to RESP2
        max_connections=CONCURRENT_CLIENTS
    )
    client = aioredis.Redis(connection_pool=pool)

    requests_per_worker = TOTAL_REQUESTS // CONCURRENT_CLIENTS

    # Start timing
    start_time = time.perf_counter()

    # Spawn concurrent worker tasks
    tasks = []
    for client_id in range(CONCURRENT_CLIENTS):
        tasks.append(worker(client_id, requests_per_worker, client))
    
    # Run them all concurrently
    await asyncio.gather(*tasks)

    # End timing
    end_time = time.perf_counter()
    duration = end_time - start_time
    total_ops = TOTAL_REQUESTS * 2
    ops_per_second = total_ops / duration

    print("--- Benchmark Results ---")
    print(f"Execution Time : {duration:.4f} seconds")
    print(f"Throughput     : {ops_per_second:.2f} Operations/sec (OPS)")
    print(f"Avg Latency    : {(duration / total_ops) * 1000:.4f} ms per operation")
    
    await pool.disconnect()

if __name__ == '__main__':
    asyncio.run(run_benchmark())