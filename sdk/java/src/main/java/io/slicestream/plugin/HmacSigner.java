package io.slicestream.plugin;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;

/**
 * Constant-time HMAC-SHA256 signer and verifier matching SliceStream's
 * {@code X-Slicestream-Signature: sha256=<hex>} header.
 */
public final class HmacSigner {
    private HmacSigner() {}

    public static String signPayload(String secret, byte[] body) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
            byte[] digest = mac.doFinal(body != null ? body : new byte[0]);
            StringBuilder sb = new StringBuilder(7 + digest.length * 2);
            sb.append("sha256=");
            for (byte b : digest) {
                sb.append(Character.forDigit((b >>> 4) & 0xF, 16));
                sb.append(Character.forDigit(b & 0xF, 16));
            }
            return sb.toString();
        } catch (Exception e) {
            throw new IllegalStateException("HMAC-SHA256 unavailable", e);
        }
    }

    public static boolean verifySignature(String secret, byte[] body, String headerValue) {
        if (secret == null || secret.isEmpty()) {
            return true;
        }
        if (headerValue == null || headerValue.isEmpty()) {
            return false;
        }
        String expected = signPayload(secret, body);
        return MessageDigest.isEqual(
            expected.getBytes(StandardCharsets.UTF_8),
            headerValue.trim().getBytes(StandardCharsets.UTF_8)
        );
    }
}
