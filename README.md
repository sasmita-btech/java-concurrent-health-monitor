# Concurrent API Health & Latency Monitor (Java)

A zero-dependency, multithreaded command-line utility built with modern **Java 17+ (`java.net.http.HttpClient`, `CompletableFuture`, `ExecutorService`, and `Records`)** to concurrently probe REST endpoints, measure response latency, handle transient retries, and generate a sorted health report.

## Key Technical Features
* **Concurrent Execution (`CompletableFuture` + `ExecutorService`):** Probes multiple endpoints in parallel using a bounded thread pool rather than sequential blocking calls.
* **Zero-Allocation Response Handling:** Uses `HttpResponse.BodyHandlers.discarding()` to inspect HTTP status codes and latency without buffering unnecessary response payloads into heap memory.
* **Resilient Retry Logic:** Automatically retries transient network timeouts or `5xx` server errors up to `MAX_RETRIES` before marking an endpoint degraded.
* **Immutable Data Modeling (`record`):** Uses Java `record` types (`EndpointResult`) and Stream `Comparator` pipelines to aggregate and sort results cleanly.

## Quick Start
```bash
javac HealthMonitor.java
java HealthMonitor
