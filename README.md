# Distributed Redlock Implementation Project

This project implements the Redlock Algorithm for distributed locking in a multi-node Redis environment. It ensures synchronized access to a shared resource across multiple processes while maintaining fault tolerance and reliability.

## Project Overview

The system uses a cluster of 5 Redis instances to manage distributed locks. A Python simulation creates multiple concurrent client processes that attempt to acquire the lock, perform a task in a critical section (incrementing a shared counter), and then release the lock.

### Learning Objectives
- Implementing distributed synchronization using the Redlock Algorithm.
- Managing multi-node environments with Docker Compose.
- Ensuring fault tolerance in distributed systems.
- Handling race conditions and atomic operations in a shared environment.

## Prerequisites

Before running the project, ensure you have the following installed:
- Docker and Docker Compose
- Python 3.8 or higher
- pip (Python package installer)

## Setup and Installation

1. Create a virtual environment:
   ```bash
   python -m venv venv
   source venv/bin/activate  # On Windows: venv\Scripts\activate
   ```

2. Install the required dependencies:
   ```bash
   pip install -r requirements.txt
   ```

3. Start the Redis multi-node environment:
   ```bash
   docker-compose up -d
   ```
   This command starts 5 Redis containers (redis-node-1 to redis-node-5) listening on ports 63791 through 63795.

## Running the Simulation

Execute the main simulation script:
```bash
python redlock_simulation.py
```

The script will:
- Initialize `counter.txt` to 0.
- Spawn 5 concurrent client processes.
- Each process will attempt to acquire the Redlock.
- Upon success, it will increment the counter in `counter.txt` and sleep for 3 seconds to simulate work.
- Finally, it will release the lock and log the operation.

## Testing Fault Tolerance

The Redlock algorithm requires a majority of nodes (3 out of 5) to be available to function. You can test fault tolerance by stopping nodes while the simulation is running:

1. Stop two nodes:
   ```bash
   docker stop redis-node-2 redis-node-3
   ```
   The system should still be able to acquire locks since a majority (3/5) is still online.

2. Stop a third node:
   ```bash
   docker stop redis-node-4
   ```
   The system will fail to acquire the lock as it no longer has a majority (2/5 remains online).

3. Recover the nodes:
   ```bash
   docker start redis-node-2 redis-node-3 redis-node-4
   ```

## Technical Details

### Redlock Algorithm
The implementation follows these steps for lock acquisition:
- Generate a unique UUID for each lock request.
- Attempt to set the key in all 5 Redis instances with a Time-To-Live (TTL) and an "NX" (Not Exists) flag.
- Calculate the elapsed time. If a majority (at least 3) of nodes accepted the lock and the elapsed time is less than the TTL, the lock is acquired.
- If acquisition fails, the script attempts to release any partial locks acquired on sub-majorities.

### Atomic Release
Lock release is implemented using a Lua script to ensure atomicity. The script verifies that the lock value matches the unique UUID before deleting the key, preventing a process from accidentally releasing a lock held by another process.

### Client Retries
Processes are designed to wait and retry acquisition if they fail initially. This ensures that every process eventually completes its task in the critical section.

## Project Files
- `redlock_simulation.py`: Core logic for Redlock and client simulation.
- `docker-compose.yml`: Configuration for the 5-node Redis cluster.
- `counter.txt`: The shared resource accessed by client processes.
- `requirements.txt`: Python library dependencies.
- `lab-definition-and-req.md`: Original lab requirements and objectives.
