package com.pulsestream.sample;

import io.quarkus.runtime.ShutdownEvent;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.jboss.logging.Logger;

import java.io.BufferedWriter;
import java.io.IOException;
import java.io.OutputStreamWriter;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Dual-protocol streaming client pushing newline-delimited logs over raw TCP
 * (ThousandIsland) and WebSocket frames over HTTP/WS (Bandit) to PulseStream.
 */
@ApplicationScoped
public class LogStreamClient {

    private static final Logger LOG = Logger.getLogger(LogStreamClient.class);

    @ConfigProperty(name = "pulsestream.tcp.host", defaultValue = "pulse-stream")
    String tcpHost;

    @ConfigProperty(name = "pulsestream.tcp.port", defaultValue = "9000")
    int tcpPort;

    @ConfigProperty(name = "pulsestream.ws.url", defaultValue = "ws://pulse-stream:4000/ws/ingest")
    String wsUrl;

    private final Object tcpLock = new Object();
    private final Object wsLock = new Object();

    private Socket tcpSocket;
    private BufferedWriter tcpWriter;
    private long lastTcpAttemptMs = 0L;

    private final HttpClient httpClient = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(3))
            .build();
    private volatile WebSocket webSocket;
    private long lastWsAttemptMs = 0L;

    private final AtomicLong tcpSent = new AtomicLong();
    private final AtomicLong wsSent = new AtomicLong();
    private final AtomicLong sendFailures = new AtomicLong();
    private final AtomicLong backpressureNotices = new AtomicLong();

    public boolean sendTcp(String line) {
        synchronized (tcpLock) {
            try {
                if (!ensureTcpConnected()) {
                    sendFailures.incrementAndGet();
                    return false;
                }
                tcpWriter.write(line);
                tcpWriter.write('\n');
                tcpWriter.flush();
                tcpSent.incrementAndGet();
                return true;
            } catch (IOException e) {
                LOG.debugf("TCP send error (%s:%d): %s", tcpHost, tcpPort, e.getMessage());
                closeTcpQuietly();
                sendFailures.incrementAndGet();
                return false;
            }
        }
    }

    public boolean sendWebSocket(String line) {
        WebSocket ws = ensureWsConnected();
        if (ws == null) {
            sendFailures.incrementAndGet();
            return false;
        }
        try {
            ws.sendText(line, true).get(2, TimeUnit.SECONDS);
            wsSent.incrementAndGet();
            return true;
        } catch (Exception e) {
            LOG.debugf("WebSocket send error (%s): %s", wsUrl, e.getMessage());
            synchronized (wsLock) {
                webSocket = null;
            }
            sendFailures.incrementAndGet();
            return false;
        }
    }

    private boolean ensureTcpConnected() {
        if (tcpSocket != null && tcpSocket.isConnected() && !tcpSocket.isClosed() && tcpWriter != null) {
            return true;
        }
        long now = System.currentTimeMillis();
        if (now - lastTcpAttemptMs < 2_000) {
            return false;
        }
        lastTcpAttemptMs = now;
        try {
            Socket s = new Socket();
            s.connect(new InetSocketAddress(tcpHost, tcpPort), 2_000);
            s.setTcpNoDelay(true);
            tcpSocket = s;
            tcpWriter = new BufferedWriter(new OutputStreamWriter(s.getOutputStream(), StandardCharsets.UTF_8));
            LOG.infof("Connected TCP log stream to %s:%d", tcpHost, tcpPort);
            return true;
        } catch (IOException e) {
            LOG.warnf("Waiting for PulseStream TCP endpoint %s:%d (%s)", tcpHost, tcpPort, e.getMessage());
            closeTcpQuietly();
            return false;
        }
    }

    private WebSocket ensureWsConnected() {
        WebSocket current = webSocket;
        if (current != null && !current.isOutputClosed() && !current.isInputClosed()) {
            return current;
        }
        synchronized (wsLock) {
            if (webSocket != null && !webSocket.isOutputClosed() && !webSocket.isInputClosed()) {
                return webSocket;
            }
            long now = System.currentTimeMillis();
            if (now - lastWsAttemptMs < 2_000) {
                return null;
            }
            lastWsAttemptMs = now;
            try {
                webSocket = httpClient.newWebSocketBuilder()
                        .connectTimeout(Duration.ofSeconds(3))
                        .buildAsync(URI.create(wsUrl), new WebSocket.Listener() {
                            @Override
                            public CompletionStage<?> onText(WebSocket ws, CharSequence data, boolean last) {
                                String msg = data.toString();
                                if (msg.contains("backpressure") || msg.contains("overloaded")) {
                                    backpressureNotices.incrementAndGet();
                                }
                                ws.request(1);
                                return null;
                            }

                            @Override
                            public CompletionStage<?> onClose(WebSocket ws, int statusCode, String reason) {
                                webSocket = null;
                                return null;
                            }

                            @Override
                            public void onError(WebSocket ws, Throwable error) {
                                webSocket = null;
                            }
                        })
                        .get(3, TimeUnit.SECONDS);
                LOG.infof("Connected WebSocket log stream to %s", wsUrl);
                return webSocket;
            } catch (Exception e) {
                LOG.warnf("Waiting for PulseStream WS endpoint %s (%s)", wsUrl, e.getMessage());
                webSocket = null;
                return null;
            }
        }
    }

    private void closeTcpQuietly() {
        if (tcpWriter != null) {
            try {
                tcpWriter.close();
            } catch (IOException ignored) {
            }
            tcpWriter = null;
        }
        if (tcpSocket != null) {
            try {
                tcpSocket.close();
            } catch (IOException ignored) {
            }
            tcpSocket = null;
        }
    }

    void onStop(@Observes ShutdownEvent ev) {
        synchronized (tcpLock) {
            closeTcpQuietly();
        }
        synchronized (wsLock) {
            if (webSocket != null) {
                webSocket.abort();
                webSocket = null;
            }
        }
    }

    public boolean isTcpConnected() {
        return tcpSocket != null && tcpSocket.isConnected() && !tcpSocket.isClosed();
    }

    public boolean isWsConnected() {
        WebSocket ws = webSocket;
        return ws != null && !ws.isOutputClosed() && !ws.isInputClosed();
    }

    public long getTcpSent() {
        return tcpSent.get();
    }

    public long getWsSent() {
        return wsSent.get();
    }

    public long getSendFailures() {
        return sendFailures.get();
    }

    public long getBackpressureNotices() {
        return backpressureNotices.get();
    }

    public String getTcpTarget() {
        return tcpHost + ":" + tcpPort;
    }

    public String getWsTarget() {
        return wsUrl;
    }
}
