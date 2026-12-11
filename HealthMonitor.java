import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class HealthMonitor {

    // Immutable Java Record for clean result modeling
    public record EndpointResult(
            String url,
            int statusCode,
            long latencyMs,
            boolean healthy,
            String errorMessage
    ) {}

    private static final int MAX_RETRIES = 2;
    private static final Duration TIMEOUT = Duration.ofSeconds(5);

    private final HttpClient httpClient;
    private final ExecutorService executor;

    public HealthMonitor(int threadPoolSize) {
        this.executor = Executors.newFixedThreadPool(threadPoolSize);
        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(TIMEOUT)
                .executor(this.executor)
                .followRedirects(HttpClient.Redirect.NORMAL)
                .build();
    }

    public List<EndpointResult> checkAll(List<String> urls) {
        List<CompletableFuture<EndpointResult>> futures = urls.stream()
                .map(url -> CompletableFuture.supplyAsync(() -> checkWithRetry(url), executor))
                .toList();

        // Wait for all concurrent health checks to complete and sort by latency
        return futures.stream()
                .map(CompletableFuture::join)
                .sorted(Comparator.comparingLong(EndpointResult::latencyMs))
                .toList();
    }

    private EndpointResult checkWithRetry(String url) {
        String lastError = "None";
        for (int attempt = 1; attempt <= MAX_RETRIES + 1; attempt++) {
            Instant start = Instant.now();
            try {
                HttpRequest request = HttpRequest.newBuilder()
                        .uri(URI.create(url))
                        .timeout(TIMEOUT)
                        .GET()
                        .build();

                HttpResponse<Void> response = httpClient.send(
                        request, HttpResponse.BodyHandlers.discarding()
                );

                long latency = Duration.between(start, Instant.now()).toMillis();
                int code = response.statusCode();
                boolean isHealthy = code >= 200 && code < 400;

                if (isHealthy || attempt > MAX_RETRIES) {
                    return new EndpointResult(url, code, latency, isHealthy, "OK");
                }
            } catch (Exception ex) {
                lastError = ex.getClass().getSimpleName() + ": " + ex.getMessage();
                if (attempt > MAX_RETRIES) {
                    long latency = Duration.between(start, Instant.now()).toMillis();
                    return new EndpointResult(url, 0, latency, false, lastError);
                }
            }
        }
        return new EndpointResult(url, 0, 0, false, lastError);
    }

    public void shutdown() {
        executor.shutdown();
    }

    public static void main(String[] args) {
        List<String> endpoints = List.of(
                "https://api.github.com",
                "https://httpbin.org/status/200",
                "https://httpbin.org/delay/1",
                "https://httpbin.org/status/503"
        );

        HealthMonitor monitor = new HealthMonitor(4);
        try {
            System.out.println("Running concurrent health checks...\n");
            List<EndpointResult> results = monitor.checkAll(endpoints);

            System.out.printf("%-35s | %-8s | %-10s | %s%n", "ENDPOINT", "STATUS", "LATENCY", "STATE");
            System.out.println("-".repeat(75));

            for (EndpointResult r : results) {
                String state = r.healthy() ? "HEALTHY" : "DEGRADED (" + r.errorMessage() + ")";
                System.out.printf("%-35s | %-8d | %-8d ms | %s%n",
                        r.url(), r.statusCode(), r.latencyMs(), state);
            }
        } finally {
            monitor.shutdown();
        }
    }
}
