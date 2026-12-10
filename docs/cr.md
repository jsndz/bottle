# Controller Runtime Architecture

## 1. Overview

The **Controller Runtime** is the generic framework that drives the reconciliation engine of Bottle. It separates the repetitive plumbing of event watching, queueing, deduplication, and retries from the application-specific business logic of reconciling desired state against actual state.

---

## 2. The Core Idea: The Reconciliation Loop

Bottle is **declarative**. Users do not tell the cluster *how* to do work; they declare the *desired state*:

> *"Ensure 3 replicas of the web application are running at all times."*

A **Controller** acts like a thermostat in a continuous reconciliation loop:
1. **Observe**: Read the current actual state from the API Server.
2. **Compare**: Compare actual state with the user's desired state.
3. **Act**: Execute API Server operations to make `actual == desired`.

```mermaid
flowchart LR
    Observe["1. Observe<br/>(Current State: 2 Pods)"] --> Compare["2. Compare<br/>(Desired: 3 Pods)"]
    Compare --> Act["3. Act<br/>(Create 1 Pod)"]
    Act --> Observe
```

---

## 3. High-Level Architecture

```mermaid
flowchart TD
    subgraph APIServer["API Server"]
        Streams["Watch Streams<br/>(/registry/pods, /registry/deployments)"]
    end

    subgraph Engine["Controller Runtime Engine"]
        Informer["1. Informer / Watcher<br/>(Subscribes to API stream)"]
        Queue["2. WorkQueue<br/>(Deduplication & Rate Limiting)"]
        Workers["3. Worker Pool<br/>(Goroutines pulling from Queue)"]
    end

    subgraph Logic["Controller Logic"]
        Reconcile["4. Reconcile(Request)<br/>(Desired State vs Actual State)"]
    end

    Streams -->|"Watch Event"| Informer
    Informer -->|"Extract Key: 'namespace/name'"| Queue
    Queue -->|"Pop Key"| Workers
    Workers -->|"Execute"| Reconcile
    Reconcile -->|"Error: Re-queue with Backoff"| Queue
    Reconcile -->|"Success"| Done["Done (Wait for next event)"]
```

---

## 4. Key Components

### 4.1. Informer / Watcher
Opens a persistent streaming connection to the API Server via `watch.resource` (e.g. `/registry/pods`, `/registry/deployments`). On receiving any `PUT` or `DELETE` event, it extracts the object key (`namespace/name`) and enqueues it.

### 4.2. WorkQueue (Deduplication & Rate Limiting)
The WorkQueue guarantees that:
- **Deduplication**: If 20 rapid update events arrive for the same key within 1 second, it collapses them into a single pending reconciliation.
- **Serialization**: The same key is never processed by two worker goroutines simultaneously.
- **Exponential Backoff**: If a reconciliation fails with an error, the key is retried after an exponentially increasing delay (e.g., 50ms, 100ms, 200ms) to avoid hammering the API Server.

### 4.3. Worker Pool
A fixed pool of concurrent goroutines that pull items from the WorkQueue and invoke the `Reconciler`.

### 4.4. Manager
The central orchestrator that manages shared client connection pools, starts all registered controllers, and coordinates graceful shutdown when stopping.

---

## 5. Core Interfaces & Data Structures

```go
type Request struct {
    Namespace string
    Name      string
}

type Result struct {
    Requeue      bool
    RequeueAfter time.Duration
}

type Reconciler interface {
    Reconcile(ctx context.Context, req Request) (Result, error)
}

type WorkQueue interface {
    Add(key string)
    Get() (key string, shutdown bool)
    Done(key string)
    Forget(key string)
    AddRateLimited(key string)
    AddAfter(key string, duration time.Duration)
    ShutDown()
}

type Manager interface {
    Add(c Controller) error
    Start(ctx context.Context) error
    Stop()
}
```

---

## 6. Execution Flow: Step-by-Step

```mermaid
sequenceDiagram
    autonumber
    participant API as API Server
    participant INF as Informer
    participant Q as WorkQueue
    participant W as Worker Goroutine
    participant R as Reconciler

    API->>INF: Event (PUT /registry/deployments/default/web)
    INF->>Q: Add("default/web")
    Note over Q: Deduplicate if key already queued
    
    W->>Q: Get() -> "default/web"
    W->>R: Reconcile(ctx, Request{Namespace: "default", Name: "web"})
    
    R->>API: Get Deployment ("default/web") -> Replicas: 3
    R->>API: List Pods matching "default/web" -> Count: 2
    R->>API: Create Pod 3 (make actual == desired)
    
    R-->>W: Result{}, nil
    W->>Q: Forget("default/web")
    W->>Q: Done("default/web")
```

---

## 7. Design Philosophy: Level-Triggered vs Edge-Triggered

Traditional systems are **Edge-Triggered**:
- *"A pod crashed at 12:00:01"* $\implies$ action taken based on the event delta.
- If a network packet is dropped or an event is missed, the system loses sync forever.

Controller Runtime is **Level-Triggered**:
- The engine does not care *how* the cluster reached its current state or what exact delta changed.
- Every time `Reconcile()` is triggered, it evaluates:
  $$\text{Delta} = \text{Desired State} - \text{Actual State}$$
- Even if 10 network events were missed, the next reconciliation cycle observes total reality and brings the cluster into compliance.



on a high level there will be a controller runtime runninng 
which has 1 manager managing the controllers

so 1 manager N controller based on each resource
the controller will be running a reconsiliation loop that will check actual state vs desired state
the event will be streamed through the watcher 
and if the desired state is not as what we expected the  resource( resource name like "node1")
will be put to queue and for each of this reconciliation funtion will be executed

a controller worker is just a goroutine so takes stuff from queue and executes the reconsiliation function