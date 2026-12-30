package io.slicestream.plugin;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Self-contained zero-dependency test runner for the SliceStream Java SDK.
 */
public final class SliceStreamSdkTest {
    private static void assertTrue(boolean cond, String msg) {
        if (!cond) throw new AssertionError("Assertion failed: " + msg);
    }

    private static void assertEquals(Object expected, Object actual, String msg) {
        if ((expected == null && actual != null) || (expected != null && !expected.equals(actual))) {
            throw new AssertionError(msg + " — expected: " + expected + ", actual: " + actual);
        }
    }

    public static void main(String[] args) throws Exception {
        testHmacRoundTrip();
        testPluginServerHooksAndHttp();
        testWebSocketUriBuilder();
        System.out.println("ALL JAVA SDK TESTS PASSED");
    }

    private static void testHmacRoundTrip() {
        byte[] body = "{\"hello\":\"slicestream\"}".getBytes(StandardCharsets.UTF_8);
        String sig = HmacSigner.signPayload("java-secret", body);
        assertTrue(sig.startsWith("sha256="), "signature starts with sha256=");
        assertTrue(HmacSigner.verifySignature("java-secret", body, sig), "valid signature accepted");
        assertTrue(!HmacSigner.verifySignature("wrong", body, sig), "wrong secret rejected");
        assertTrue(!HmacSigner.verifySignature("java-secret", "{}".getBytes(StandardCharsets.UTF_8), sig), "tampered body rejected");
    }

    private static void testPluginServerHooksAndHttp() throws Exception {
        String secret = "java-sdk-test-secret";
        CopyOnWriteArrayList<String> events = new CopyOnWriteArrayList<>();

        SliceStreamPlugin plugin = new SliceStreamPlugin("java-test", secret, "{\"env\":\"test\"}")
            .onInstanceStored(env -> {
                events.add("instance.stored");
                return "{\"ok\":true}";
            })
            .onStudyAnonymized(env -> {
                events.add("study.anonymized");
                return "{\"ok\":true}";
            })
            .onRoutingCompleted(env -> {
                events.add("routing.completed");
                return "{\"ok\":true}";
            })
            .onArchiveCompleted(env -> {
                events.add("archive.completed");
                return "{\"ok\":true}";
            })
            .onRouteDecide(env -> "{\"destinations\":[\"JAVA_PACS\"]}")
            .route("GET", "/summary", ctx -> SliceStreamPlugin.HttpResult.json(
                200,
                "{\"count\":" + events.size() + ",\"subject\":\"" + (ctx.subject != null ? ctx.subject : "") + "\"}"
            ));

        int port = plugin.start("127.0.0.1", 0);
        String base = "http://127.0.0.1:" + port;
        HttpClient client = HttpClient.newHttpClient();

        try {
            // /healthz
            HttpResponse<String> h = client.send(
                HttpRequest.newBuilder(URI.create(base + "/healthz")).GET().build(),
                HttpResponse.BodyHandlers.ofString()
            );
            assertEquals(200, h.statusCode(), "healthz 200");
            assertTrue(h.body().contains("\"status\":\"ok\""), "healthz body");

            // Bad signature -> 401
            HttpResponse<String> bad = client.send(
                HttpRequest.newBuilder(URI.create(base + "/hooks/instance-stored"))
                    .header("X-Slicestream-Signature", "sha256=bad")
                    .POST(HttpRequest.BodyPublishers.ofString("{}"))
                    .build(),
                HttpResponse.BodyHandlers.ofString()
            );
            assertEquals(401, bad.statusCode(), "invalid signature returns 401");

            // Post all 4 lifecycle hooks with valid HMAC
            for (String path : Arrays.asList(
                "/hooks/instance-stored",
                "/hooks/study-anonymized",
                "/hooks/routing-completed",
                "/hooks/archive-completed"
            )) {
                byte[] payload = ("{\"event\":\"test\",\"data\":{\"id\":\"1\"}}").getBytes(StandardCharsets.UTF_8);
                HttpResponse<String> r = client.send(
                    HttpRequest.newBuilder(URI.create(base + path))
                        .header("Content-Type", "application/json")
                        .header("X-Slicestream-Signature", HmacSigner.signPayload(secret, payload))
                        .POST(HttpRequest.BodyPublishers.ofByteArray(payload))
                        .build(),
                    HttpResponse.BodyHandlers.ofString()
                );
                assertEquals(200, r.statusCode(), "hook " + path + " 200");
            }
            assertEquals(4, events.size(), "all 4 lifecycle events captured");

            // route.decide
            byte[] routeBody = "{\"data\":{\"modality\":\"CT\"}}".getBytes(StandardCharsets.UTF_8);
            HttpResponse<String> routeResp = client.send(
                HttpRequest.newBuilder(URI.create(base + "/hooks/route-decide"))
                    .header("Content-Type", "application/json")
                    .header("X-Slicestream-Signature", HmacSigner.signPayload(secret, routeBody))
                    .POST(HttpRequest.BodyPublishers.ofByteArray(routeBody))
                    .build(),
                HttpResponse.BodyHandlers.ofString()
            );
            assertEquals(200, routeResp.statusCode(), "route-decide 200");
            assertTrue(routeResp.body().contains("JAVA_PACS"), "route-decide destinations");

            // Forwarded HTTP route
            HttpResponse<String> sumResp = client.send(
                HttpRequest.newBuilder(URI.create(base + "/http/summary"))
                    .header("X-Slicestream-Signature", HmacSigner.signPayload(secret, new byte[0]))
                    .header("X-Slicestream-Subject", "dr-smith")
                    .GET()
                    .build(),
                HttpResponse.BodyHandlers.ofString()
            );
            assertEquals(200, sumResp.statusCode(), "http summary 200");
            assertTrue(sumResp.body().contains("\"count\":4"), "summary count 4");
            assertTrue(sumResp.body().contains("\"subject\":\"dr-smith\""), "summary subject");
        } finally {
            plugin.stop();
        }
    }

    private static void testWebSocketUriBuilder() {
        URI uri = SliceStreamWebSocketClient.buildUri(
            "http://localhost:8080",
            42L,
            Arrays.asList("instance.stored", "study.anonymized"),
            "1.2.840.10008.1"
        );
        assertEquals("ws", uri.getScheme(), "http upgraded to ws");
        assertEquals("/api/events/ws", uri.getPath(), "default events ws path");
        assertTrue(uri.getRawQuery().contains("since=42"), "since query param");
        assertTrue(uri.getRawQuery().contains("study_uid=1.2.840.10008.1"), "study_uid query param");
    }
}
