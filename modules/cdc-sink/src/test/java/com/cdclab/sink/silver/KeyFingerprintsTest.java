package com.cdclab.sink.silver;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class KeyFingerprintsTest {

  @Test
  void neverForgetsAKeyAndRecognisesNewOnes() {
    KeyFingerprints known = new KeyFingerprints();
    Random random = new Random(42);
    List<UUID> added = new ArrayList<>();
    for (int i = 0; i < 20_000; i++) {
      UUID key = new UUID(random.nextLong(), random.nextLong());
      added.add(key);
      known.add(key);
      known.add(key);
    }
    assertThat(added).allMatch(known::mayContain);
    for (int i = 0; i < 20_000; i++) {
      assertThat(known.mayContain(new UUID(random.nextLong(), random.nextLong()))).isFalse();
    }
  }

  @Test
  void acceptsOtherKeyTypesAndNeverUsesTheEmptyMarker() {
    KeyFingerprints known = new KeyFingerprints();
    known.add(0);
    known.add("p-1");
    assertThat(known.mayContain(0)).isTrue();
    assertThat(known.mayContain("p-1")).isTrue();
    assertThat(known.mayContain(1)).isFalse();
    assertThat(KeyFingerprints.fingerprint(0)).isNotZero();
  }
}
