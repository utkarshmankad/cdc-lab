package com.cdclab.controlplane;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Instant;
import java.util.Base64;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class CursorCodecTest {
  @Test
  void preservesNanosecondsAndRejectsCorruption() {
    var codec = new CursorCodec(Base64.getEncoder().encodeToString(new byte[32]));
    var p =
        new CursorCodec.Position(
            Instant.parse("2026-12-12T05:42:00.123456789Z"), UUID.randomUUID());
    String token = codec.encode(p);
    assertThat(codec.decode(token)).isEqualTo(p);
    for (String bad :
        new String[] {
          "",
          "!".repeat(80),
          token.substring(0, 78) + "==",
          (token.startsWith("a") ? "b" : "a") + token.substring(1)
        }) {
      assertThatThrownBy(() -> codec.decode(bad))
          .isInstanceOfSatisfying(
              ApiFailure.class,
              e -> {
                assertThat(e.status).isEqualTo(400);
                assertThat(e.code).isEqualTo("INVALID_CURSOR");
              });
    }
    assertThatThrownBy(() -> new CursorCodec("YQ==")).isInstanceOf(IllegalArgumentException.class);
  }
}
