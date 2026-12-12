package com.cdclab.sink.silver;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class BatchCoalescerTest {

  @Test
  void keepsTheLastEventOfEachKeyInLsnOrder() {
    SilverChange lastOfA = change("a", 30, 30, "d");
    SilverChange lastOfB = change("b", 25, 25, "u");
    BatchCoalescer.Coalesced result =
        BatchCoalescer.coalesce(
            List.of(
                change("a", 10, 10, "c"),
                change("b", 15, 15, "c"),
                change("a", 20, 20, "u"),
                lastOfB,
                lastOfA));

    assertThat(result.survivors()).containsExactly(lastOfA, lastOfB);
    assertThat(result.skipped()).isEmpty();
  }

  @Test
  void anOlderEventArrivingLaterIsSkipped() {
    SilverChange newest = change("a", 20, 20, "u");
    BatchCoalescer.Coalesced result =
        BatchCoalescer.coalesce(
            List.of(
                newest,
                change("a", 10, 10, "c"),
                change("a", 20, 20, "u"),
                change("a", 5, 5, "r")));

    assertThat(result.survivors()).containsExactly(newest);
    assertThat(result.skipped())
        .containsOnly(
            Map.entry(ApplyOutcome.SKIPPED_DUPLICATE_LSN, 2L),
            Map.entry(ApplyOutcome.SKIPPED_SNAPSHOT_BEHIND_LIVE, 1L));
  }

  @Test
  void aLiveEventBeatsASnapshotReadAtTheSamePositionInEitherOrder() {
    SilverChange live = change("a", 10, 10, "u");
    SilverChange read = change("a", 10, 10, "r");

    assertThat(BatchCoalescer.coalesce(List.of(read, live)).survivors()).containsExactly(live);
    assertThat(BatchCoalescer.coalesce(List.of(live, read)).survivors()).containsExactly(live);
  }

  @Test
  void aTransactionOpenDuringTheSnapshotSurvivesInEitherOrder() {
    SilverChange read = change("a", 60, 60, "r");
    SilverChange late = change("a", 50, 70, "u");

    assertThat(BatchCoalescer.coalesce(List.of(read, late)).survivors()).containsExactly(late);
    assertThat(BatchCoalescer.coalesce(List.of(late, read)).survivors()).containsExactly(late);
  }

  private static SilverChange change(String key, long lsn, long commitLsn, String op) {
    return new SilverChange(key, lsn, commitLsn, op, 1, Map.of("k", key));
  }
}
