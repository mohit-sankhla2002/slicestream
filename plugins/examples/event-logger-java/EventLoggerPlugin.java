import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;

/**
 * Standalone zero-dependency Java 11+ example plugin capturing all 11
 * SliceStream lifecycle events and exposing them at:
 *   GET /api/plugins/event-logger-java/recent
 *
 * Run directly by SliceStream via `java EventLoggerPlugin.java`.
 */
public class EventLoggerPlugin {
    private static final String SECRET = System.getenv().getOrDefault("SLICESTREAM_PLUGIN_SECRET", "");
    private static final CopyOnWriteArrayList<String> RECENT = new CopyOnWriteArrayList<>();

    private static boolean verifySig(byte[] body, String header) {
        if (SECRET.isEmpty()) return true;
        if (header == null || header.isEmpty()) return false;
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(SECRET.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
            byte[] digest = mac.doFinal(body);
            StringBuilder sb = new StringBuilder("sha256=");
            for (byte b : digest) sb.append(String.format("%02x", b));
            return MessageDigest.isEqual(
                sb.toString().getBytes(StandardCharsets.UTF_8),
                header.trim().getBytes(StandardCharsets.UTF_8)
            );
        } catch (Exception e) {
            return false;
        }
    }

    private static void sendJson(HttpExchange ex, int status, String json) throws IOException {
        byte[] out = json.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", "application/json");
        ex.sendResponseHeaders(status, out.length);
        try (OutputStream os = ex.getResponseBody()) {
            os.write(out);
        } finally {
            ex.close();
        }
    }

    public static void main(String[] args) throws Exception {
        String host = System.getenv().getOrDefault("SLICESTREAM_PLUGIN_HOST", "127.0.0.1");
        int port = Integer.parseInt(System.getenv().getOrDefault("SLICESTREAM_PLUGIN_PORT", "0"));
        HttpServer server = HttpServer.create(new InetSocketAddress(host, port), 0);
        server.setExecutor(Executors.newCachedThreadPool());

        server.createContext("/", ex -> {
            String method = ex.getRequestMethod();
            String path = ex.getRequestURI().getPath();
            if ("GET".equals(method) && "/healthz".equals(path)) {
                sendJson(ex, 200, "{\"status\":\"ok\",\"plugin\":\"event-logger-java\"}");
                return;
            }
            byte[] body = ex.getRequestBody().readAllBytes();
            if (!verifySig(body, ex.getRequestHeaders().getFirst("X-Slicestream-Signature"))) {
                sendJson(ex, 401, "{\"error\":\"invalid signature\"}");
                return;
            }
            if ("POST".equals(method) && "/_shutdown".equals(path)) {
                sendJson(ex, 200, "{\"stopping\":true}");
                new Thread(() -> { server.stop(0); System.exit(0); }).start();
                return;
            }
            if ("POST".equals(method) && path.startsWith("/hooks/")) {
                String payload = new String(body, StandardCharsets.UTF_8);
                RECENT.add(payload);
                while (RECENT.size() > 100) RECENT.remove(0);
                System.err.println("[event-logger-java] " + path + " => " + payload);
                sendJson(ex, 200, "{\"ok\":true}");
                return;
            }
            if ("GET".equals(method) && ("/http/recent".equals(path) || "/http".equals(path))) {
                sendJson(ex, 200, "{\"count\":" + RECENT.size() + ",\"events\":[" + String.join(",", RECENT) + "]}");
                return;
            }
            sendJson(ex, 404, "{\"error\":\"not found\"}");
        });

        server.start();
        System.out.println("{\"ready\":true,\"port\":" + server.getAddress().getPort() + "}");
        System.out.flush();
    }
}
