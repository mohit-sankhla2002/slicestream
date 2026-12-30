package io.slicestream.plugin;

import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Zero-dependency JDK 11+ WebSocket client for SliceStream using
 * {@link java.net.http.WebSocket}.
 *
 * <p>Connects to {@code ws://<host>/api/events/ws} (or
 * {@code ws://<host>/api/plugins/event-bridge/ws}), receives real-time
 * lifecycle events with {@code ?since=} replay, and executes full-access
 * RBAC-enforced API RPC calls ({@link #request(String, String, String)})
 * over one persistent WebSocket connection.
 */
public class SliceStreamWebSocketClient implements AutoCloseable {
    private static final Pattern ID_PATTERN = Pattern.compile("\"id\"\\s*:\\s*\"([^\"]+)\"");
    private static final Pattern TYPE_PATTERN = Pattern.compile("\"type\"\\s*:\\s*\"([^\"]+)\"");

    private final URI uri;
    private final String bearerToken;
    private final HttpClient httpClient;
    private final List<Consumer<String>> eventListeners = new CopyOnWriteArrayList<>();
    private final List<Consumer<String>> messageListeners = new CopyOnWriteArrayList<>();
    private final Map<String, CompletableFuture<String>> pending = new ConcurrentHashMap<>();
    private final AtomicLong reqSeq = new AtomicLong(0);
    private volatile WebSocket socket;

    public SliceStreamWebSocketClient(String baseUrl) {
        this(baseUrl, null, null, null, null);
    }

    public SliceStreamWebSocketClient(
        String baseUrl,
        String bearerToken,
        Long since,
        List<String> events,
        String studyUid
    ) {
        this.uri = buildUri(baseUrl, since, events, studyUid);
        this.bearerToken = bearerToken;
        this.httpClient = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(10))
            .build();
    }

    public static URI buildUri(String baseUrl, Long since, List<String> events, String studyUid) {
        String wsUrl = baseUrl;
        if (wsUrl.startsWith("http://")) {
            wsUrl = "ws://" + wsUrl.substring(7);
        } else if (wsUrl.startsWith("https://")) {
            wsUrl = "wss://" + wsUrl.substring(8);
        }
        URI parsed = URI.create(wsUrl);
        String path = (parsed.getPath() == null || parsed.getPath().isEmpty() || "/".equals(parsed.getPath()))
            ? "/api/events/ws"
            : parsed.getPath();

        StringBuilder q = new StringBuilder();
        if (parsed.getRawQuery() != null && !parsed.getRawQuery().isEmpty()) {
            q.append(parsed.getRawQuery());
        }
        appendQuery(q, "since", since != null ? String.valueOf(since) : null);
        if (events != null && !events.isEmpty()) {
            appendQuery(q, "events", String.join(",", events));
        }
        appendQuery(q, "study_uid", studyUid);

        StringBuilder full = new StringBuilder();
        full.append(parsed.getScheme()).append("://").append(parsed.getRawAuthority()).append(path);
        if (q.length() > 0) {
            full.append('?').append(q);
        }
        return URI.create(full.toString());
    }

    private static void appendQuery(StringBuilder q, String key, String value) {
        if (value == null || value.isEmpty()) return;
        if (q.length() > 0) q.append('&');
        q.append(URLEncoder.encode(key, StandardCharsets.UTF_8))
            .append('=')
            .append(URLEncoder.encode(value, StandardCharsets.UTF_8));
    }

    public URI getUri() {
        return uri;
    }

    public SliceStreamWebSocketClient onEvent(Consumer<String> listener) {
        eventListeners.add(listener);
        return this;
    }

    public SliceStreamWebSocketClient onMessage(Consumer<String> listener) {
        messageListeners.add(listener);
        return this;
    }

    public CompletableFuture<SliceStreamWebSocketClient> connect() {
        WebSocket.Builder builder = httpClient.newWebSocketBuilder();
        if (bearerToken != null && !bearerToken.isEmpty()) {
            builder.header("Authorization", "Bearer " + bearerToken);
        }
        StringBuilder textAcc = new StringBuilder();
        return builder.buildAsync(uri, new WebSocket.Listener() {
            @Override
            public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
                textAcc.append(data);
                if (last) {
                    String msg = textAcc.toString();
                    textAcc.setLength(0);
                    dispatchMessage(msg);
                }
                webSocket.request(1);
                return null;
            }

            @Override
            public CompletionStage<?> onClose(WebSocket webSocket, int statusCode, String reason) {
                failPending(new IllegalStateException("WebSocket closed: " + statusCode + " " + reason));
                return null;
            }

            @Override
            public void onError(WebSocket webSocket, Throwable error) {
                failPending(error);
            }
        }).thenApply(ws -> {
            this.socket = ws;
            return this;
        });
    }

    private void dispatchMessage(String json) {
        Matcher typeMatcher = TYPE_PATTERN.matcher(json);
        String msgType = typeMatcher.find() ? typeMatcher.group(1) : "";
        if ("event".equals(msgType)) {
            for (Consumer<String> fn : eventListeners) {
                fn.accept(json);
            }
        }
        Matcher idMatcher = ID_PATTERN.matcher(json);
        if (idMatcher.find()) {
            String id = idMatcher.group(1);
            CompletableFuture<String> fut = pending.remove(id);
            if (fut != null) {
                fut.complete(json);
            }
        }
        for (Consumer<String> fn : messageListeners) {
            fn.accept(json);
        }
    }

    private void failPending(Throwable err) {
        for (Map.Entry<String, CompletableFuture<String>> e : pending.entrySet()) {
            if (pending.remove(e.getKey(), e.getValue())) {
                e.getValue().completeExceptionally(err);
            }
        }
    }

    public CompletableFuture<WebSocket> sendJson(String rawJson) {
        WebSocket ws = this.socket;
        if (ws == null) {
            return CompletableFuture.failedFuture(new IllegalStateException("WebSocket is not connected"));
        }
        return ws.sendText(rawJson, true);
    }

    public CompletableFuture<WebSocket> subscribe(List<String> events, Long since) {
        StringBuilder sb = new StringBuilder("{\"op\":\"subscribe\",\"events\":[");
        if (events != null) {
            for (int i = 0; i < events.size(); i++) {
                if (i > 0) sb.append(',');
                sb.append('"').append(SliceStreamPlugin.escapeJson(events.get(i))).append('"');
            }
        }
        sb.append(']');
        if (since != null) {
            sb.append(",\"since\":").append(since);
        }
        sb.append('}');
        return sendJson(sb.toString());
    }

    public CompletableFuture<WebSocket> unsubscribe() {
        return sendJson("{\"op\":\"unsubscribe\"}");
    }

    /**
     * Execute any SliceStream REST / DICOMweb / plugin endpoint over this WebSocket.
     *
     * @param method HTTP verb (GET, POST, DELETE, ...)
     * @param path absolute API path starting with {@code '/'} (e.g. {@code "/dicom-web/studies"})
     * @param rawJsonBody optional raw JSON body (or {@code null})
     * @return future resolving to the JSON response frame from SliceStream
     */
    public CompletableFuture<String> request(String method, String path, String rawJsonBody) {
        String id = "java-" + reqSeq.incrementAndGet();
        CompletableFuture<String> fut = new CompletableFuture<>();
        pending.put(id, fut);

        StringBuilder sb = new StringBuilder();
        sb.append("{\"op\":\"request\",\"id\":\"").append(id).append('"')
            .append(",\"method\":\"").append(SliceStreamPlugin.escapeJson(method.toUpperCase())).append('"')
            .append(",\"path\":\"").append(SliceStreamPlugin.escapeJson(path)).append('"');
        if (rawJsonBody != null && !rawJsonBody.isEmpty()) {
            sb.append(",\"body\":").append(rawJsonBody);
        }
        sb.append('}');
        sendJson(sb.toString()).whenComplete((ws, err) -> {
            if (err != null) {
                pending.remove(id);
                fut.completeExceptionally(err);
            }
        });
        return fut;
    }

    public CompletableFuture<String> changes(long since, int limit) {
        String id = "java-" + reqSeq.incrementAndGet();
        CompletableFuture<String> fut = new CompletableFuture<>();
        pending.put(id, fut);
        String cmd = "{\"op\":\"changes\",\"id\":\"" + id + "\",\"since\":" + since + ",\"limit\":" + limit + "}";
        sendJson(cmd).whenComplete((ws, err) -> {
            if (err != null) {
                pending.remove(id);
                fut.completeExceptionally(err);
            }
        });
        return fut;
    }

    @Override
    public void close() {
        WebSocket ws = this.socket;
        if (ws != null) {
            this.socket = null;
            try {
                ws.sendClose(WebSocket.NORMAL_CLOSURE, "bye").join();
            } catch (Exception ignored) {
                ws.abort();
            }
        }
    }
}
