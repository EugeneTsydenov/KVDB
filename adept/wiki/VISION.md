# Project Vision: Distributed Key-Value Database in Go

## 1. Project Overview
The project is a Redis-inspired key-value database for caching, written in Go. The current implementation is a single-node in-memory server with a TCP client and CLI.

The main purpose of the project is to gain practical experience in database systems, in-memory storage, networking, concurrency, performance optimization, fault tolerance, and distributed systems.

The long-term goal is a scalable cluster of database nodes that distributes data across multiple nodes and serves many concurrent clients.

## 2. Problem
Redis is a widely used Key-Value storage system, but implementing a similar system from scratch provides a deeper understanding of how high-performance distributed storage systems work internally.

The project aims to create a lightweight and extensible Key-Value database that can store data in memory, process requests efficiently, support expiration of stored values, execute atomic operations, and distribute data across multiple nodes.

The database is primarily intended for caching and temporary data storage, where low latency, high throughput, scalability, and fast failure recovery are important.

## 3. Target Scale
* **Cluster size:** up to approximately 300 database nodes.
* **Node capacity:** approximately 10,000 concurrently active TCP connections per node as a target for future load testing.
* **Scalability:** horizontal scaling by adding nodes without requiring full dataset replication across every node.
* **Evaluation:** target scale is an architectural goal rather than a strict performance benchmark; actual metrics will be measured experimentally.

## 4. Key Features

### Current implementation

* `PING`, `GET`, `SET`, `SETNX` and `DEL`.
* `TTL`, `EXPIRE` and automatic removal of expired keys.
* `KEYS` with regular-expression filtering.
* `BATCH` for sequential execution of several commands within a request.
* `MULTI`, `EXEC` and `DISCARD` for transactions across local shards.
* In-memory sharding, a TCP server and an interactive CLI.

### Planned features

* Lua scripts for atomic modification of data.
* Distributed operation across multiple database nodes.
* Request routing to the node responsible for the requested data.
* Distribution of logical hash slots across nodes.
* Replication of shards for fault tolerance.
* Failure detection and automatic failover.
* Recovery of node state after failures.
* Rebalancing of shards when nodes are added or removed.

## 5. Data Distribution
The current store hashes each key to a local shard within one process. The cluster design assigns each key to a logical hash slot and each slot to a shard group.

**Example of planned data routing**

key "user:123" -> hash(key) -> slot 47 -> shard group -> primary: Node_A, replica: Node_B, replica: Node_C

A node will store only the keys belonging to the shards assigned to it rather than the complete dataset. The cluster will use a replication factor of approximately 3 (one primary and two replicas per shard).

**Expected benefits**

* Cluster capacity grows with the number of nodes.
* Writes are propagated only to replicas of the affected shard.
* Node failure does not require communication with every node in the cluster.
* Adding or removing nodes requires redistribution of only a subset of the shards.

## 6. System Architecture

The current request path runs from the CLI through the TCP client, frame decoder and request validator to the command handler and sharded store. The server processes requests sequentially within a connection and handles connections concurrently.

The planned cluster architecture includes these layers.
* **Client Layer:** clients send requests to the cluster.
* **Request Routing Layer:** calculates key hash, determines hash slot, identifies responsible shard group, and routes directly to the node.
* **Storage Layer:** stores and processes only keys belonging to assigned shards.
* **Replication Layer:** propagates updates from primary to replicas.
* **Membership and Failure Detection Layer:** gossip/SWIM-style failure detection maintains node state information.
* **Rebalancing and Recovery Layer:** migrates shards between nodes and restores state from replicas.

## 7. Networking

Clients exchange length-prefixed Protobuf packets over TCP. Request IDs correlate responses within a connection. A payload can be up to 4 MiB. The Go client uses one deadline for each request and response exchange, sends each request once, and closes the connection after an exchange failure. Inter-node communication will be designed with the cluster. [Wire protocol](../../kvdb/docs/PROTOCOL.md)

## 8. Consistency and Replication
In the planned cluster, each distributed shard will have one primary node and a configurable number of replicas. The primary will propagate writes to replicas.

Failure handling includes node membership tracking, health/failure detection, shard ownership tracking, primary failure detection, replica promotion, recovery synchronization, shard rebalancing, and state restoration.

## 9. TTL and Expiration

The store combines two expiration mechanisms.
* **Lazy expiration:** check expiration time when a key is accessed.
* **Active expiration:** periodically scan a subset of keys and remove expired entries.

## 10. Transactions and Lua Scripts

A transaction queues commands on one TCP connection. `EXEC` runs the queue under locks on the affected local shards. Queueing errors can cause `EXECABORT` before execution. Execution errors are reported per operation, and completed writes are kept. Lua scripting is planned for programmable atomic operations.

## 11. Optimization Decisions
* **Local concurrency:** per-shard locks and one goroutine per active TCP connection.
* **Request batching:** several operations in one `BATCH` request and one result list.
* **Expiration:** periodic scans of bounded subsets of entries.
* **Cluster design:** logical hash slots, direct request routing and incremental slot migration.
* **Performance work:** measure lock contention, memory use and goroutine overhead under load.

## 12. Technology
The current implementation uses Go, TCP, Protocol Buffers, in-memory maps and hash-based sharding. Replication, gossip/SWIM-style membership and Lua scripting belong to future work.

## 13. Project Goals & Expected Result
Build on the working single-node cache and transaction support to deliver Lua scripting and distributed storage. Evaluate throughput, latency, resource use and recovery as the cluster implementation matures.
