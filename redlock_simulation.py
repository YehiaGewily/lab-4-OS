"""
Redlock Distributed Locking Simulation
=======================================

This script implements the Redlock algorithm across 5 Redis nodes (ports 63791–63795)
to synchronize access to a shared counter stored in counter.txt.

Fault Tolerance Testing:
------------------------
The system tolerates up to 2 Redis node failures (quorum = 3 out of 5).

To test fault tolerance:
  1. Start the cluster:  docker-compose up -d
  2. Run the simulation:  python redlock_simulation.py
  3. In a separate terminal, stop 1 or 2 nodes:
       docker stop redis-node-2 redis-node-3
  4. Re-run the simulation — it should still work with the remaining 3 nodes.
  5. Stop a 3rd node to break quorum:
       docker stop redis-node-4
     Now the simulation should fail to acquire locks (majority lost).
  6. Restart all nodes:
       docker start redis-node-2 redis-node-3 redis-node-4
"""

import redis
import time
import uuid
import random
import logging
import multiprocessing

# ---------------------------------------------------------------------------
# Logging setup — each process configures its own logger with a Client-{id} tag
# ---------------------------------------------------------------------------
def setup_logger(client_id):
    logger = logging.getLogger(f"Client-{client_id}")
    if not logger.handlers:
        handler = logging.StreamHandler()
        fmt = logging.Formatter("%(asctime)s - Client-%(name)s: %(message)s",
                                datefmt="%H:%M:%S")
        handler.setFormatter(fmt)
        logger.addHandler(handler)
        logger.setLevel(logging.INFO)
    return logger

client_processes_waiting = [0, 1, 1, 1, 4]


class Redlock:
    def __init__(self, redis_nodes):
        """
        Initialize Redlock with a list of Redis node addresses.
        :param redis_nodes: List of (host, port) tuples.
        """
        self.connections = []
        for host, port in redis_nodes:
            try:
                conn = redis.Redis(
                    host=host,
                    port=port,
                    socket_timeout=0.5,   # Don't block forever on a downed node
                    decode_responses=True,
                )
                # Verify the connection is alive
                conn.ping()
                self.connections.append(conn)
            except (redis.ConnectionError, redis.TimeoutError, Exception):
                # Node is unreachable — skip it; majority is checked at acquire time
                self.connections.append(None)

    def acquire_lock(self, resource, ttl):
        """
        Try to acquire a distributed lock using the Redlock algorithm.
        :param resource: The name of the resource to lock.
        :param ttl: Time-to-live for the lock in milliseconds.
        :return: Tuple (lock_acquired, lock_id).
        """
        lock_id = str(uuid.uuid4())
        majority = len(self.connections) // 2 + 1  # 3 out of 5

        start_time = time.time()
        acquired = 0

        # Phase 1 — try to SET on every node
        for conn in self.connections:
            if conn is None:
                continue
            try:
                result = conn.set(resource, lock_id, nx=True, px=ttl)
                if result:
                    acquired += 1
            except (redis.ConnectionError, redis.TimeoutError, Exception):
                continue

        # Phase 2 — check majority and elapsed time
        elapsed_ms = (time.time() - start_time) * 1000
        validity = ttl - elapsed_ms

        if acquired >= majority and validity > 0:
            return True, lock_id

        # Lock not acquired — clean up any partial locks
        self.release_lock(resource, lock_id)
        return False, None

    def release_lock(self, resource, lock_id):
        """
        Release the distributed lock using an atomic Lua script.
        The script only deletes the key if its value matches lock_id,
        preventing a client from releasing a lock it doesn't own.
        :param resource: The name of the resource to unlock.
        :param lock_id: The unique lock ID to verify ownership.
        """
        lua_script = """
        if redis.call("get", KEYS[1]) == ARGV[1] then
            return redis.call("del", KEYS[1])
        else
            return 0
        end
        """
        for conn in self.connections:
            if conn is None:
                continue
            try:
                conn.eval(lua_script, 1, resource, lock_id)
            except (redis.ConnectionError, redis.TimeoutError, Exception):
                continue


def client_process(redis_nodes, resource, ttl, client_id):
    """
    Function to simulate a single client process trying to acquire and release a lock.
    Retries with a random back-off until the lock is acquired.
    """
    logger = setup_logger(client_id)
    time.sleep(client_processes_waiting[client_id])

    redlock = Redlock(redis_nodes)
    lock_id = None

    # Retry loop — keep trying until the lock is acquired
    while True:
        logger.info("Attempting to acquire lock...")
        lock_acquired, lock_id = redlock.acquire_lock(resource, ttl)
        if lock_acquired:
            logger.info("Lock acquired! Lock ID: %s", lock_id)
            break
        else:
            logger.info("Failed to acquire lock. Retrying...")
            time.sleep(random.uniform(0.2, 0.5))

    # ---------- Critical section ----------
    logger.info("Entering critical section...")
    counter_path = "counter.txt"

    # Read current counter value
    with open(counter_path, "r") as f:
        current = int(f.read().strip())
    logger.info("Read counter = %d", current)

    # Increment and write back
    current += 1
    with open(counter_path, "w") as f:
        f.write(str(current))
    logger.info("Wrote counter = %d", current)

    # Simulate some work
    time.sleep(3)
    # ---------- End critical section ----------

    redlock.release_lock(resource, lock_id)
    logger.info("Lock released!")


if __name__ == "__main__":
    # Define Redis node addresses (host, port)
    redis_nodes = [
        ("localhost", 63791),
        ("localhost", 63792),
        ("localhost", 63793),
        ("localhost", 63794),
        ("localhost", 63795),
    ]

    resource = "shared_resource"
    ttl = 5000  # Lock TTL in milliseconds (5 seconds)

    # Initialize counter.txt to 0
    with open("counter.txt", "w") as f:
        f.write("0")

    # Number of client processes
    num_clients = 5

    # Start multiple client processes
    processes = []
    for i in range(num_clients):
        process = multiprocessing.Process(
            target=client_process, args=(redis_nodes, resource, ttl, i)
        )
        processes.append(process)
        process.start()

    for process in processes:
        process.join()

    # Print final counter value
    with open("counter.txt", "r") as f:
        final = f.read().strip()
    print(f"\nFinal counter value: {final}")
