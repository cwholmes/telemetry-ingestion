package com.pulsestream.sample;

import io.quarkus.scheduler.Scheduled;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.eclipse.microprofile.config.inject.ConfigProperty;

import java.net.InetAddress;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Generates realistic multi-format structured & unstructured logs (JSON, Logfmt,
 * Quarkus standard logs, RFC 5424 Syslog) plus occasional synthetic PII leaks
 * and latency bursts to showcase PulseStream's real-time parsing, PII redaction,
 * anomaly detection, and columnar Zstd archival.
 */
@ApplicationScoped
public class TelemetryEmitter {

    private static final DateTimeFormatter QUARKUS_TS =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss,SSS").withZone(ZoneOffset.UTC);

    private static final List<String> SERVICES = List.of(
            "order-service", "payment-gateway", "inventory-api", "shipping-worker", "auth-edge"
    );

    private static final List<String> SYNTHETIC_EMAILS = List.of(
            "alice.chen@example-corp.io", "marcus.reed@demo-shop.org", "priya.nair@acme-test.dev"
    );

    @Inject
    LogStreamClient client;

    @ConfigProperty(name = "telemetry.emit.enabled", defaultValue = "true")
    boolean emitEnabled;

    @ConfigProperty(name = "telemetry.emit.batch-size", defaultValue = "8")
    int batchSize;

    private final AtomicLong seq = new AtomicLong(1);
    private final String podHost = resolveHostname();

    @Scheduled(every = "${telemetry.emit.interval:1s}", concurrentExecution = Scheduled.ConcurrentExecution.SKIP)
    void emitScheduledTelemetry() {
        if (!emitEnabled) {
            return;
        }
        ThreadLocalRandom rng = ThreadLocalRandom.current();
        for (int i = 0; i < batchSize; i++) {
            long n = seq.getAndIncrement();
            int mode = (int) (n % 4);
            switch (mode) {
                case 0 -> client.sendTcp(buildJsonLog(rng, n, false, false));
                case 1 -> client.sendWebSocket(buildLogfmtLog(rng, n));
                case 2 -> client.sendTcp(buildQuarkusLog(rng, n, false));
                default -> client.sendWebSocket(buildSyslog5424(rng, n));
            }
            // Inject synthetic PII occasionally (~1 in 25 logs) so live redaction is visible
            if (n % 25 == 0) {
                client.sendTcp(buildJsonLog(rng, n, true, false));
            }
        }
    }

    public int emitErrorSpike(int count, double errorRate) {
        ThreadLocalRandom rng = ThreadLocalRandom.current();
        int sent = 0;
        for (int i = 0; i < count; i++) {
            long n = seq.getAndIncrement();
            boolean isError = rng.nextDouble() < errorRate;
            String line = buildJsonLog(rng, n, false, isError);
            boolean ok = (i % 2 == 0) ? client.sendTcp(line) : client.sendWebSocket(line);
            if (ok) {
                sent++;
            }
        }
        return sent;
    }

    public int emitPiiBatch(int count) {
        ThreadLocalRandom rng = ThreadLocalRandom.current();
        int sent = 0;
        for (int i = 0; i < count; i++) {
            long n = seq.getAndIncrement();
            String line = buildJsonLog(rng, n, true, false);
            if (client.sendTcp(line)) {
                sent++;
            }
        }
        return sent;
    }

    public void emitOrderEvent(String orderId, String item, double amount, int latencyMs, String customerEmail) {
        String ts = Instant.now().toString();
        String traceId = "tr-" + UUID.randomUUID().toString().substring(0, 8);
        String msg = String.format(
                "Order %s created item=%s amount=%.2f customer=%s",
                orderId, item, amount, customerEmail
        );
        String json = String.format(
                "{\"timestamp\":\"%s\",\"level\":\"INFO\",\"service\":\"order-service\",\"host\":\"%s\",\"latency_ms\":%d,\"status\":201,\"trace_id\":\"%s\",\"message\":\"%s\"}",
                ts, podHost, latencyMs, traceId, escapeJson(msg)
        );
        client.sendTcp(json);
    }

    private String buildJsonLog(ThreadLocalRandom rng, long n, boolean includePii, boolean forceError) {
        String ts = Instant.now().toString();
        String service = SERVICES.get(rng.nextInt(SERVICES.size()));
        String traceId = "tr-" + Long.toHexString(n * 31337L);

        boolean isErr = forceError || rng.nextInt(100) < 5;
        String level = isErr ? "ERROR" : (rng.nextInt(100) < 12 ? "WARN" : "INFO");
        int latency = isErr ? rng.nextInt(550, 1450) : rng.nextInt(8, 130);
        int status = isErr ? (rng.nextBoolean() ? 503 : 502) : (level.equals("WARN") ? 429 : 200);

        String message;
        if (includePii) {
            String email = SYNTHETIC_EMAILS.get(rng.nextInt(SYNTHETIC_EMAILS.size()));
            message = String.format(
                    "Checkout payload leak detected user=%s ssn=123-45-6789 card=4532-0151-1283-0366 auth=Bearer eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJ1c2VyIn0.fakeSig%d",
                    email, n
            );
            level = "WARN";
        } else if (isErr) {
            message = String.format(
                    "Upstream call failed for order ORD-%06d reason=ConnectionResetByPeer retries=3",
                    n
            );
        } else {
            message = String.format(
                    "Completed request ORD-%06d region=us-east-1 pool_active=%d",
                    n, rng.nextInt(2, 24)
            );
        }

        return String.format(
                "{\"timestamp\":\"%s\",\"level\":\"%s\",\"service\":\"%s\",\"host\":\"%s\",\"latency_ms\":%d,\"status\":%d,\"trace_id\":\"%s\",\"message\":\"%s\"}",
                ts, level, service, podHost, latency, status, traceId, escapeJson(message)
        );
    }

    private String buildLogfmtLog(ThreadLocalRandom rng, long n) {
        String ts = Instant.now().toString();
        String service = SERVICES.get(rng.nextInt(SERVICES.size()));
        int latency = rng.nextInt(5, 160);
        String level = latency > 130 ? "warn" : "info";
        int status = level.equals("warn") ? 429 : 200;
        return String.format(
                "ts=%s level=%s service=%s host=%s latency_ms=%d status=%d trace_id=lf-%d msg=\"Inventory sync batch #%d committed\"",
                ts, level, service, podHost, latency, status, n, n
        );
    }

    private String buildQuarkusLog(ThreadLocalRandom rng, long n, boolean forceError) {
        String ts = QUARKUS_TS.format(Instant.now());
        boolean err = forceError || rng.nextInt(100) < 4;
        String level = err ? "ERROR" : "INFO";
        int latency = err ? rng.nextInt(500, 950) : rng.nextInt(10, 95);
        int status = err ? 504 : 200;
        String thread = "executor-thread-" + rng.nextInt(1, 9);
        return String.format(
                "%s %s [com.pulsestream.sample.OrderResource] (%s) Dispatched fulfillment job JOB-%06d latency_ms=%d status=%d trace_id=qk-%d",
                ts, level, thread, n, latency, status, n
        );
    }

    private String buildSyslog5424(ThreadLocalRandom rng, long n) {
        String ts = Instant.now().toString();
        boolean err = rng.nextInt(100) < 5;
        int pri = err ? 131 : 134; // local0.err vs local0.info
        int latency = err ? rng.nextInt(450, 900) : rng.nextInt(4, 70);
        int status = err ? 502 : 200;
        return String.format(
                "<%d>1 %s %s edge-proxy %d ID%d - Proxied /api/orders latency_ms=%d status=%d",
                pri, ts, podHost, 1000 + (n % 500), n, latency, status
        );
    }

    private static String escapeJson(String s) {
        return s.replace("\\", "\\\\").replace("\"", "\\\"");
    }

    private static String resolveHostname() {
        String envHost = System.getenv("HOSTNAME");
        if (envHost != null && !envHost.isBlank()) {
            return envHost;
        }
        try {
            return InetAddress.getLocalHost().getHostName();
        } catch (Exception e) {
            return "quarkus-emitter";
        }
    }

    public String getPodHost() {
        return podHost;
    }
}
