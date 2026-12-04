package com.pulsestream.sample;

import jakarta.inject.Inject;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.DefaultValue;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.QueryParam;
import jakarta.ws.rs.core.MediaType;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ThreadLocalRandom;

@Path("/api")
@Produces(MediaType.APPLICATION_JSON)
public class OrderResource {

    public record OrderRequest(String item, double amount, String customerEmail) {}

    public record Order(String id, String item, double amount, String status, String createdAt) {}

    private final List<Order> orders = new CopyOnWriteArrayList<>();

    @Inject
    TelemetryEmitter emitter;

    @Inject
    LogStreamClient streamClient;

    @GET
    @Path("/orders")
    public Map<String, Object> listOrders() {
        return Map.of(
                "pod", emitter.getPodHost(),
                "count", orders.size(),
                "orders", orders.stream().limit(25).toList()
        );
    }

    @POST
    @Path("/orders")
    @Consumes(MediaType.APPLICATION_JSON)
    public Order createOrder(OrderRequest req) {
        String item = (req != null && req.item() != null) ? req.item() : "telemetry-sensor-pro";
        double amount = (req != null && req.amount() > 0) ? req.amount() : 149.99;
        String email = (req != null && req.customerEmail() != null)
                ? req.customerEmail()
                : "buyer@example.com";

        String id = "ORD-" + UUID.randomUUID().toString().substring(0, 8).toUpperCase();
        int latencyMs = ThreadLocalRandom.current().nextInt(12, 85);

        Order order = new Order(id, item, amount, "CONFIRMED", Instant.now().toString());
        orders.add(0, order);
        if (orders.size() > 100) {
            orders.remove(orders.size() - 1);
        }

        // Emit structured telemetry with email so PulseStream's Rustler NIF scrubs it in real time
        emitter.emitOrderEvent(id, item, amount, latencyMs, email);
        return order;
    }

    @POST
    @Path("/simulate/spike")
    public Map<String, Object> simulateSpike(
            @QueryParam("count") @DefaultValue("80") int count,
            @QueryParam("errorRate") @DefaultValue("0.5") double errorRate
    ) {
        int clampedCount = Math.max(1, Math.min(count, 2_000));
        double clampedRate = Math.max(0.0, Math.min(errorRate, 1.0));
        int sent = emitter.emitErrorSpike(clampedCount, clampedRate);
        return Map.of(
                "status", "spike_emitted",
                "pod", emitter.getPodHost(),
                "requested", clampedCount,
                "sent", sent,
                "errorRate", clampedRate
        );
    }

    @POST
    @Path("/simulate/pii")
    public Map<String, Object> simulatePii(
            @QueryParam("count") @DefaultValue("20") int count
    ) {
        int clamped = Math.max(1, Math.min(count, 500));
        int sent = emitter.emitPiiBatch(clamped);
        return Map.of(
                "status", "pii_batch_emitted",
                "pod", emitter.getPodHost(),
                "sent", sent
        );
    }

    @GET
    @Path("/stats")
    public Map<String, Object> stats() {
        return Map.of(
                "pod", emitter.getPodHost(),
                "tcpTarget", streamClient.getTcpTarget(),
                "wsTarget", streamClient.getWsTarget(),
                "tcpConnected", streamClient.isTcpConnected(),
                "wsConnected", streamClient.isWsConnected(),
                "tcpSent", streamClient.getTcpSent(),
                "wsSent", streamClient.getWsSent(),
                "sendFailures", streamClient.getSendFailures(),
                "backpressureNotices", streamClient.getBackpressureNotices()
        );
    }
}
