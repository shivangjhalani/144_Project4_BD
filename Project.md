# YAK - Yet Another Kafka

This project challenges you to build a high-performance, resilient message broker inspired by the core mechanics of platforms like Apache Kafka.

## Project Overview

You will engineer a complete, fault-tolerant message broker that can withstand a catastrophic leader failure with zero data loss. This system focuses directly on the hardest parts of distributed systems: ensuring only one leader exists (consensus), guaranteeing all data is safely replicated, and building intelligent clients that can seamlessly failover when things go wrong.

Your system will consist of:

- One Leader Broker: The single authority for all data writes.
- One Follower Broker: A hot-standby, ready to take over instantly.
- One Metadata Store (Redis): The "source of truth" for who the leader is.
- Intelligent Clients: A Producer and Consumer that know how to find the leader, even after a failure.

You will build a system where data is not "committed" until it is safely replicated, and you will prove it by simulating a leader crash and watching your system heal itself.

## Objective

Design and implement a distributed message broker focusing on:

- Atomic Leader Election using a Redis-based lease mechanism.
- Synchronous Data Replication to guarantee that any acknowledged message is durable.
- Strict Role Enforcement where only the Leader can accept writes.
- High Water Mark (HWM) enforcement to prevent consumers from reading un-replicated data.
- Seamless Client Failover where clients automatically discover and switch to the new leader.

NOTE: You don’t need a UI. A clean CLI demo that shows messages survive a crash is perfect.

> Quick notes and glossary

    Broker: The server that stores and serves messages. Your system has 2 brokers: one Leader and one Follower.
    Leader: The only broker allowed to accept writes. Think “primary.” If it fails, the Follower can become the new Leader.
    Follower (hot-standby): Keeps an up-to-date copy of the Leader’s data. “Hot-standby” means it is ready to take over immediately.
    Producer: A client app that sends messages to the broker.
    Consumer: A client app that reads messages from the broker.
    Metadata store: A tiny control-plane database that tracks who is Leader and the latest safe offset. Here it’s Redis.
    Redis: An in-memory key-value store. We use it for coordination, not as the message log.
    Lease (Leader Lease): A time-limited lock in Redis that proves who the Leader is. The Leader keeps renewing it; if it expires, someone else can take over.
    SETNX (Redis): “SET if Not eXists.” An atomic command that only succeeds if the key wasn’t set already. Useful for fair, single-winner elections.
    Replication: Copying messages from Leader to Follower. In this project it is synchronous, meaning the Leader waits for the Follower’s ACK before confirming success.
    ACK: Short for “acknowledgement.” A signal from the Follower that the data was safely written.
    Commit: A message is “committed” when it’s safely replicated and won’t be lost.
    Log: The append-only file where brokers store messages along with their offsets.
    Offset: A monotonically increasing number that identifies a message’s position in the log.
    High Water Mark (HWM): The highest offset that is known to be replicated to the Follower. Consumers must not read beyond this.
    Failover: The automatic process where the Follower becomes the new Leader when the old Leader dies.
    Client failover: Producers and Consumers re-discover who the current Leader is and retry there automatically.
    Strict role enforcement: Only the Leader accepts writes; the Follower rejects client writes.
    Synchronous vs asynchronous replication: Synchronous waits for the Follower’s ACK before success. Asynchronous would not wait and risks data loss on crash.

---

## Architecture Diagram

![architecture diagram](./assets/image.png)

### Overall Architecture

The system is composed of four main parts:

- **System 1: Leader Broker**
  - **Role:** The single, active master of the cluster. It is the only node authorized to accept writes from producers and serve reads to consumers.
  - **Responsibilities:**
    - Handles all client-facing requests (`/produce`, `/consume`).
    - Manages its leadership status by continuously renewing a **Leader Lease** in Redis.
    - Replicates incoming data to the Follower.
    - Updates the cluster-wide High Water Mark (HWM) in Redis after successful replication.

- **System 2: Follower Broker & Metadata Store**
  - **Follower Broker:** A passive replica that maintains an exact copy of the leader's data log.
    - **Role:** Hot-standby, ready to take over as leader at a moment's notice.
    - **Responsibilities:**
      - Accepts replication data from the Leader and stores it locally.
      - Acknowledges successful replication back to the Leader.
      - **Strictly rejects** direct write requests from clients (e.g., `/produce`). (Consider : Does follower ever receive /consume or /produce when it is not the leader?, Do we need to explicitly code to reject these requests?)
      - Continuously monitors the Leader Lease in Redis to detect leader failure.
  - **Redis (Metadata Store):** The central nervous system and "source of truth" for the cluster's state. It is a control plane, not a data plane (messages are not stored here).
    - **Role:** Coordination and state management.
    - **Responsibilities:**
      - Stores the **Leader Lease**, a key with a time-to-live (TTL) that uniquely identifies the current leader. The atomic `SETNX` (SET if Not eXists) command ensures only one broker can claim this lease at a time.
      - Stores the **High Water Mark (HWM)**, which is the highest message offset known to be safely replicated across the cluster.

- **System 3: Producer Client**
  - **Role:** The application responsible for sending (writing) messages to the broker system.
  - **Responsibilities:**
    - Sends messages to the broker it believes to be the leader.
    - Handles connection errors or "Not the Leader" responses by using the service discovery mechanism (`GET /metadata/leader`) to find the new leader and retry the request.

- **System 4: Consumer Client**
  - **Role:** The application responsible for fetching (reading) messages from the broker system.
  - **Responsibilities:**
    - Fetches messages from the broker it believes to be the leader.
    - Manages its own state (i.e., the offset of the last message it successfully processed).
    - Like the producer, it uses the service discovery mechanism to handle leader failover.

### Message Flow & Fault Tolerance

The numbered steps (1-9) show the lifecycle of producing and consuming a message, while the lettered steps (A-B) show the fault-tolerance mechanism.

#### The Message Write Path (Synchronous Replication)

This is the end-to-end flow for a producer sending a message and getting confirmation that it is durably stored.

1.  **(1) POST /produce:** The **Producer Client** sends a message to the **Leader Broker**.
2.  **(2) POST /internal/replicate:** The **Leader** receives the message, writes it to its local log, and immediately forwards it to the **Follower Broker** for replication. The producer is still waiting for a response at this stage.
3.  **(3) ACK Replication:** The **Follower** receives the message, writes it to its own log, and sends an acknowledgement (ACK) back to the **Leader**, confirming the data is now safely on a second machine.
4.  **(4) Update HWM:** Having received the ACK, the **Leader** knows the message is committed. It updates the **High Water Mark (HWM)** value in **Redis** to this new message's offset. This makes the message officially visible to consumers.
5.  **(5) Returns Offset:** The **Leader** finally sends a success response back to the **Producer**, confirming the write and returning the message's offset.

#### The Message Read Path (Consistent Reads)

This flow ensures consumers only read data that has been fully committed.

6.  **(6) GET /consume:** The **Consumer Client** requests messages from the **Leader Broker**, specifying the offset from which to begin reading.
7.  **(7) Read HWM:** Before serving data, the **Leader** queries **Redis** to get the current **High Water Mark (HWM)**. (Reading from Redis seems redundant since the leader should know the HWM as it is the one updating it. But consider this case : If leader dies, and follower takes over and more writes happen, then HWM will be updated in redis. Then after some time the main leader comes back online as follower, it needs to read HWM from redis to know the latest HWM)
8.  **(8) Returns Messages:** The **Leader** returns messages from its log to the **Consumer**, but **only up to the offset specified by the HWM**. This prevents the consumer from reading messages that exist on the leader but have not yet been replicated to the follower.

#### Cluster Stability & Leader Election

These background processes maintain the cluster's health and handle failures.

- **(A) Renews Lease:** The **Leader Broker** continuously sends an update to **Redis** to refresh the TTL on its leader lease. This acts as a "heartbeat," signaling to the rest of the system that it is alive and functional.
- **(B) Monitors Lease:** The **Follower Broker** continuously watches the leader lease key in **Redis**. If the key expires (because the Leader failed to renew it), the Follower assumes the Leader is dead. It will then attempt an atomic `SETNX` operation to acquire the lease and promote itself to the new Leader.

#### Client Failover and Service Discovery

This is the crucial mechanism that makes the clients resilient to leader changes.

- **(9) GET /metadata/leader:** This API call is used by **both the Producer and the Consumer** to find the current leader. A client will trigger this discovery process in several scenarios:
  - **On Initial Startup:** To find the leader before sending its first request.
  - **On Connection Failure:** If it cannot connect to the address of the broker it thought was the leader.
  - **On a "Not the Leader" Error:** If it successfully connects to a broker that is a Follower. The Follower will reject the `/produce` or `/consume` request and may respond with an error indicating it is not the leader.

  In any of these cases, the client will query the `/metadata/leader` endpoint on any of the brokers in its known list (e.g., it can ask the Follower who the Leader is). The broker responds with the network address of the current leader, allowing the client to redirect its request and continue operation seamlessly.

---

## System Blueprint & Component Roles

Leader Broker (Node 1)

    Accepts all POST /produce requests from Producers.
    Continuously renews its "Leader Lease" in Redis to maintain authority.
    On receiving data, it sends it to the Follower via POST /internal/replicate.
    Waits for an ACK from the Follower before updating the HWM in Redis and returning success to the Producer.

Follower Broker (Node 3)

    Constantly monitors the Leader's Lease in Redis.
    If the lease expires, it atomically acquires the lease (SETNX) and promotes itself to Leader.
    Strictly rejects any POST /produce requests from clients.
    Listens for data on /internal/replicate, writes it to its local log, and sends an ACK.

Metadata Store (Redis) (Node 2)

    Acts as the control plane.
    Stores the Leader Lease key.
    (Note: Research how to perform an "atomic set" operation in Redis, like SETNX, to ensure only one broker can win the election.)
    Stores the High Water Mark (HWM) offset.

Intelligent Clients (Producer & Consumer) (Nodes 3 & 4)

    Configured with a list of all known broker addresses (Node 1 and Node 2).
    On connection error or a "Not the Leader" rejection, they automatically query the /metadata/leader endpoint on any broker to find the new leader.
    Automatically retry their operation against the new, correct leader.
    The Consumer is responsible for tracking its own last-read offset locally.

## Core Deliverables

Your goal is to demonstrate a working, resilient system. This is divided into setting up the environment and performing the main test.
You will need to run your application in a distributed environment using 4 systems.

You'll need to:

    Start all 4 systems in the configuration above.
    Use the Producer to send several messages.
    While the system is running, manually stop the initial Leader's process (the one on System 1).
    Show that the Follower (on System 2) detects the failure and becomes the new Leader.
    Show that the Producer and Consumer automatically find and connect to the new Leader and continue to work.
    Finally, show that the Consumer is able to read all the messages that were sent, proving no data was lost during the failover.
