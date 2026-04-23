"""
Redlock Distributed Locking Simulation
=======================================

Fault tolerance test:
  1. docker-compose up -d
  2. python redlock_simulation.py
  3. docker stop redis-node-2 redis-node-3  (stop 2 nodes — still works!)
  4. docker stop redis-node-4  (3rd node down — lock fails, majority lost)
  5. docker start redis-node-2 redis-node-3 redis-node-4  (bring them back)
"""

import redis
import time
import uuid
import random       # added for retry delay
import logging      # added to replace print() as the lab requires
import multiprocessing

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
                    socket_timeout=0.5,  # 0.5s timeout so a down node doesn't block forever
                    decode_responses=True,
                )
                conn.ping()  # check that the connection actually works
                self.connections.append(conn)
            except (redis.ConnectionError, redis.TimeoutError, Exception):
                # if the node is down just store None, we skip it later
                self.connections.append(None)

    def acquire_lock(self, resource, ttl):
        """
        Try to acquire a distributed lock.
        :param resource: The name of the resource to lock.
        :param ttl: Time-to-live for the lock in milliseconds.
        :return: Tuple (lock_acquired, lock_id).
        """
        lock_id = str(uuid.uuid4())  # unique id for this lock attempt
        majority = len(self.connections) // 2 + 1  # need 3 out of 5

        start_time = time.time()
        acquired = 0

        # try to SET on every node (NX = only if not exists, PX = ttl in ms)
        for conn in self.connections:
            if conn is None:
                continue
            try:
                result = conn.set(resource, lock_id, nx=True, px=ttl)
                if result:
                    acquired += 1
            except (redis.ConnectionError, redis.TimeoutError, Exception):
                continue

        # check majority + make sure enough TTL is left
        elapsed_ms = (time.time() - start_time) * 1000
        validity = ttl - elapsed_ms

        if acquired >= majority and validity > 0:
            return True, lock_id

        # didn't get majority — release any partial locks we did get
        self.release_lock(resource, lock_id)
        return False, None

    def release_lock(self, resource, lock_id):
        """
        Release the distributed lock.
        :param resource: The name of the resource to unlock.
        :param lock_id: The unique lock ID to verify ownership.
        """
        # Lua script so GET + DEL is atomic — otherwise another client
        # could slip in between and we'd delete their lock by mistake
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
    """
    # setup logging for this process (replacing the original print statements)
    logger = logging.getLogger(f"Client-{client_id}")
    if not logger.handlers:
        handler = logging.StreamHandler()
        fmt = logging.Formatter("%(asctime)s - Client-%(name)s: %(message)s",
                                datefmt="%H:%M:%S")
        handler.setFormatter(fmt)
        logger.addHandler(handler)
        logger.setLevel(logging.INFO)

    time.sleep(client_processes_waiting[client_id])

    redlock = Redlock(redis_nodes)

    # retry loop — the lab says every process must eventually acquire the lock
    # so instead of giving up after one attempt we keep retrying
    while True:
        logger.info("Attempting to acquire lock...")
        lock_acquired, lock_id = redlock.acquire_lock(resource, ttl)

        if lock_acquired:
            logger.info("Lock acquired! Lock ID: %s", lock_id)
            break
        else:
            logger.info("Failed to acquire lock. Retrying...")
            time.sleep(random.uniform(0.2, 0.5))  # random backoff

    # critical section — read counter, increment, write back
    logger.info("Entering critical section...")

    counter_path = "counter.txt"
    with open(counter_path, "r") as f:
        current = int(f.read().strip())
    logger.info("Read counter = %d", current)

    current += 1
    with open(counter_path, "w") as f:
        f.write(str(current))
    logger.info("Wrote counter = %d", current)

    time.sleep(3)  # Simulate some work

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

    # initialize counter.txt to 0 before spawning processes
    with open("counter.txt", "w") as f:
        f.write("0")

    # Number of client processes
    num_clients = 5

    # Start multiple client processes
    processes = []
    for i in range(num_clients):
        process = multiprocessing.Process(target=client_process, args=(redis_nodes, resource, ttl, i))
        processes.append(process)
        process.start()

    for process in processes:
        process.join()

    # print the final counter value (should be 5 if everything worked)
    with open("counter.txt", "r") as f:
        final = f.read().strip()
    print(f"\nFinal counter value: {final}")
