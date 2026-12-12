package com.cdclab.controlplane;

import java.nio.ByteBuffer;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.Base64;
import java.util.UUID;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
public final class CursorCodec {
  public record Position(Instant createdAt, UUID id) {}

  private final SecretKeySpec key;

  public CursorCodec(@Value("${CDC_CURSOR_KEY}") String secret) {
    byte[] bytes = Base64.getDecoder().decode(secret);
    if (bytes.length < 32) {
      throw new IllegalArgumentException("Cursor key requires at least 256 bits");
    }
    key = new SecretKeySpec(bytes, "HmacSHA256");
  }

  private byte[] sign(byte[] data) {
    try {
      Mac mac = Mac.getInstance("HmacSHA256");
      mac.init(key);
      return mac.doFinal(data);
    } catch (GeneralSecurityException ex) {
      throw new IllegalStateException(ex);
    }
  }

  public String encode(Position p) {
    byte[] payload =
        ByteBuffer.allocate(28)
            .putLong(p.createdAt().getEpochSecond())
            .putInt(p.createdAt().getNano())
            .putLong(p.id().getMostSignificantBits())
            .putLong(p.id().getLeastSignificantBits())
            .array();
    return Base64.getUrlEncoder()
        .withoutPadding()
        .encodeToString(ByteBuffer.allocate(60).put(payload).put(sign(payload)).array());
  }

  public Position decode(String token) {
    if (token.length() != 80) {
      throw invalid();
    }
    byte[] raw;
    try {
      raw = Base64.getUrlDecoder().decode(token);
    } catch (IllegalArgumentException ex) {
      throw invalid();
    }
    if (raw.length != 60) {
      throw invalid();
    }
    ByteBuffer input = ByteBuffer.wrap(raw);
    byte[] data = new byte[28], signature = new byte[32];
    input.get(data).get(signature);
    if (!MessageDigest.isEqual(sign(data), signature)) {
      throw invalid();
    }
    input.rewind();
    return new Position(
        Instant.ofEpochSecond(input.getLong(), input.getInt()),
        new UUID(input.getLong(), input.getLong()));
  }

  private static ApiFailure invalid() {
    return new ApiFailure(400, "INVALID_CURSOR");
  }
}
