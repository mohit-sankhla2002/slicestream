package io.slicestream.plugin;

import com.sun.net.httpserver.Headers;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.BiFunction;
import java.util.function.Function;

/**
 * Zero-dependency JDK 11+ SliceStream plugin server supporting both managed
 * {@code kind = "exec"} subprocesses and external {@code kind = "http"} sidecars.
 *
 * <p>Handles all 11 canonical SliceStream lifecycle events, {@code instance.before_store},
 * {@code route.decide}, forwarded {@code /http/*} routes, constant-time HMAC-SHA256
 * verification, {@code /healthz}, {@code /_shutdown}, and the stdout readiness handshake.
 */
public class SliceStreamPlugin {
    public static final List<String> ALL_EVENTS = Collections.unmodifiableList(Arrays.asList(
        "instance.stored",
        "study.stable",
        "study.deleted",
        "series.deleted",
        "instance.deleted",
        "study.anonymized",
        "study.modified",
        "routing.completed",
        "routing.failed",
        "archive.completed",
        "archive.failed"
    ));

    @FunctionalInterface
    public interface HookHandler {
        /**
         * Handle a SliceStream hook invocation.
         *
         * @param rawEnvelopeJson raw JSON envelope {@code {"event":...,"timestamp":...,"data":...}}
         * @return JSON response body (or {@code null} for {@code {"ok":true}})
         */
        String handle(String rawEnvelopeJson) throws Exception;
    }

    public static final class HttpContext {
        public final String method;
        public final String subpath;
        public final String query;
        public final Headers headers;
        public final byte[] body;
        public final String subject;
        public final List<String> roles;

        public HttpContext(
            String method,
            String subpath,
            String query,
            Headers headers,
            byte[] body
        ) {
            this.method = method;
            this.subpath = subpath;
            this.query = query != null ? query : "";
            this.headers = headers;
            this.body = body;
            this.subject = headers.getFirst("X-Slicestream-Subject");
            String r = headers.getFirst("X-Slicestream-Roles");
            this.roles = (r == null || r.isEmpty())
                ? Collections.emptyList()
                : Arrays.asList(r.split(","));
        }
    }

    public static final class HttpResult {
        public final int status;
        public final String contentType;
        public final byte[] body;

        public HttpResult(int status, String contentType, byte[] body) {
            this.status = status;
            this.contentType = contentType;
            this.body = body;
        }

        public static HttpResult json(int status, String jsonBody) {
            return new HttpResult(status, "application/json", jsonBody.getBytes(StandardCharsets.UTF_8));
        }
    }

    private final String name;
    private final String secret;
    private final String configJson;
    private final String apiUrl;
    private final Map<String, HookHandler> hooks = new ConcurrentHashMap<>();
    private volatile BiFunction<String, String, String> wildcardEventHandler;
    private final Map<String, Function<HttpContext, HttpResult>> routes = new ConcurrentHashMap<>();
    private volatile HttpServer server;
    private volatile ExecutorService executor;

    public SliceStreamPlugin() {
        this(
            envOr("SLICESTREAM_PLUGIN_NAME", "java-plugin"),
            envOr("SLICESTREAM_PLUGIN_SECRET", ""),
            envOr("SLICESTREAM_PLUGIN_CONFIG", "{}")
        );
    }

    public SliceStreamPlugin(String name, String secret, String configJson) {
        this.name = name != null && !name.isEmpty() ? name : "java-plugin";
        this.secret = secret != null ? secret : "";
        this.configJson = configJson != null && !configJson.isEmpty() ? configJson : "{}";
        this.apiUrl = envOr("SLICESTREAM_API_URL", "http://127.0.0.1:8080");
    }

    private static String envOr(String key, String fallback) {
        String v = System.getenv(key);
        return (v != null && !v.isEmpty()) ? v : fallback;
    }

    public String getName() { return name; }
    public String getConfigJson() { return configJson; }
    public String getApiUrl() { return apiUrl; }

    public SliceStreamPlugin onEvent(String eventName, HookHandler handler) {
        String path = "/hooks/" + eventName.replace('.', '-');
        hooks.put(path, handler);
        return this;
    }

    public SliceStreamPlugin onAnyEvent(BiFunction<String, String, String> handler) {
        this.wildcardEventHandler = handler;
        return this;
    }

    public SliceStreamPlugin onInstanceStored(HookHandler h) { return onEvent("instance.stored", h); }
    public SliceStreamPlugin onStudyStable(HookHandler h) { return onEvent("study.stable", h); }
    public SliceStreamPlugin onStudyDeleted(HookHandler h) { return onEvent("study.deleted", h); }
    public SliceStreamPlugin onSeriesDeleted(HookHandler h) { return onEvent("series.deleted", h); }
    public SliceStreamPlugin onInstanceDeleted(HookHandler h) { return onEvent("instance.deleted", h); }
    public SliceStreamPlugin onStudyAnonymized(HookHandler h) { return onEvent("study.anonymized", h); }
    public SliceStreamPlugin onStudyModified(HookHandler h) { return onEvent("study.modified", h); }
    public SliceStreamPlugin onRoutingCompleted(HookHandler h) { return onEvent("routing.completed", h); }
    public SliceStreamPlugin onRoutingFailed(HookHandler h) { return onEvent("routing.failed", h); }
    public SliceStreamPlugin onArchiveCompleted(HookHandler h) { return onEvent("archive.completed", h); }
    public SliceStreamPlugin onArchiveFailed(HookHandler h) { return onEvent("archive.failed", h); }
    public SliceStreamPlugin onBeforeStore(HookHandler h) { hooks.put("/hooks/before-store", h); return this; }
    public SliceStreamPlugin onRouteDecide(HookHandler h) { hooks.put("/hooks/route-decide", h); return this; }

    public SliceStreamPlugin onDeleted(HookHandler h) {
        onStudyDeleted(h);
        onSeriesDeleted(h);
        onInstanceDeleted(h);
        return this;
    }

    public SliceStreamPlugin route(String method, String path, Function<HttpContext, HttpResult> handler) {
        String norm = path.startsWith("/") ? path : "/" + path;
        routes.put(method.toUpperCase() + " " + norm, handler);
        return this;
    }

    public int start(String host, int port) throws IOException {
        HttpServer srv = HttpServer.create(new InetSocketAddress(host, port), 0);
        ExecutorService exec = Executors.newCachedThreadPool(r -> {
            Thread t = new Thread(r, "slicestream-plugin-worker");
            t.setDaemon(true);
            return t;
        });
        srv.setExecutor(exec);
        srv.createContext("/", this::handleExchange);
        srv.start();
        this.executor = exec;
        this.server = srv;
        return srv.getAddress().getPort();
    }

    /**
     * Start the loopback HTTP server using SliceStream's environment variables
     * and print the single-line JSON readiness handshake to stdout.
     */
    public int startAndAnnounce() throws IOException {
        String host = envOr("SLICESTREAM_PLUGIN_HOST", "127.0.0.1");
        int port = Integer.parseInt(envOr("SLICESTREAM_PLUGIN_PORT", "0"));
        int boundPort = start(host, port);
        System.out.println("{\"ready\":true,\"port\":" + boundPort + "}");
        System.out.flush();
        return boundPort;
    }

    public void stop() {
        HttpServer srv = this.server;
        if (srv != null) {
            srv.stop(0);
            this.server = null;
        }
        ExecutorService exec = this.executor;
        if (exec != null) {
            exec.shutdownNow();
            this.executor = null;
        }
    }

    private void handleExchange(HttpExchange ex) throws IOException {
        String method = ex.getRequestMethod().toUpperCase();
        String path = ex.getRequestURI().getPath();
        String query = ex.getRequestURI().getRawQuery();

        if ("GET".equals(method) && "/healthz".equals(path)) {
            writeResult(ex, HttpResult.json(200, "{\"status\":\"ok\",\"plugin\":\"" + escapeJson(name) + "\"}"));
            return;
        }

        byte[] body = ex.getRequestBody().readAllBytes();
        String sig = ex.getRequestHeaders().getFirst("X-Slicestream-Signature");
        if (!HmacSigner.verifySignature(secret, body, sig)) {
            writeResult(ex, HttpResult.json(401, "{\"error\":\"invalid signature\"}"));
            return;
        }

        if ("POST".equals(method) && "/_shutdown".equals(path)) {
            writeResult(ex, HttpResult.json(200, "{\"stopping\":true}"));
            new Thread(this::stop, "slicestream-plugin-shutdown").start();
            return;
        }

        if ("POST".equals(method) && path.startsWith("/hooks/")) {
            String raw = new String(body, StandardCharsets.UTF_8);
            try {
                HookHandler specific = hooks.get(path);
                if (specific != null) {
                    String out = specific.handle(raw);
                    writeResult(ex, HttpResult.json(200, out != null ? out : "{\"ok\":true}"));
                    return;
                }
                BiFunction<String, String, String> wild = this.wildcardEventHandler;
                if (wild != null) {
                    String evName = path.substring(7).replace('-', '.');
                    String out = wild.apply(evName, raw);
                    writeResult(ex, HttpResult.json(200, out != null ? out : "{\"ok\":true}"));
                    return;
                }
                writeResult(ex, HttpResult.json(200, "{\"ok\":true}"));
            } catch (Exception e) {
                writeResult(ex, HttpResult.json(500, "{\"error\":\"" + escapeJson(e.toString()) + "\"}"));
            }
            return;
        }

        if ("/http".equals(path) || path.startsWith("/http/")) {
            String sub = path.length() > 5 ? path.substring(5) : "/";
            Function<HttpContext, HttpResult> fn = routes.get(method + " " + sub);
            if (fn == null) {
                writeResult(ex, HttpResult.json(404, "{\"error\":\"no route for " + escapeJson(method + " " + sub) + "\"}"));
                return;
            }
            try {
                HttpResult res = fn.apply(new HttpContext(method, sub, query, ex.getRequestHeaders(), body));
                writeResult(ex, res != null ? res : HttpResult.json(200, "{\"ok\":true}"));
            } catch (Exception e) {
                writeResult(ex, HttpResult.json(500, "{\"error\":\"" + escapeJson(e.toString()) + "\"}"));
            }
            return;
        }

        writeResult(ex, HttpResult.json(404, "{\"error\":\"not found\"}"));
    }

    private static void writeResult(HttpExchange ex, HttpResult res) throws IOException {
        ex.getResponseHeaders().set("Content-Type", res.contentType);
        ex.sendResponseHeaders(res.status, res.body.length);
        try (OutputStream os = ex.getResponseBody()) {
            os.write(res.body);
        } finally {
            ex.close();
        }
    }

    static String escapeJson(String s) {
        if (s == null) return "";
        return s.replace("\\", "\\\\")
            .replace("\"", "\\\"")
            .replace("\n", "\\n")
            .replace("\r", "\\r")
            .replace("\t", "\\t");
    }
}
