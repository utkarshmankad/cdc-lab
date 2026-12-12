package com.cdclab.sink.silver;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class SilverLsnGuardTest {

  @ParameterizedTest
  @CsvSource({"c, UPSERTED", "u, UPSERTED", "r, UPSERTED", "d, SOFT_DELETED"})
  void aNewKeyIsAlwaysApplied(String op, ApplyOutcome expected) {
    assertThat(SilverLsnGuard.decide(change(op, 1, 1), null)).isEqualTo(expected);
  }

  @ParameterizedTest
  @CsvSource({
    // incoming op and LSN, stored op and LSN, outcome
    "u, 11, c, 10, UPSERTED",
    "c, 11, d, 10, UPSERTED",
    "d, 11, u, 10, SOFT_DELETED",
    "r, 11, r, 10, UPSERTED",
    "u, 10, u, 10, SKIPPED_DUPLICATE_LSN",
    "c, 9, u, 10, SKIPPED_DUPLICATE_LSN",
    "d, 9, u, 10, SKIPPED_DUPLICATE_LSN",
    "d, 10, d, 10, SKIPPED_DUPLICATE_LSN",
    "r, 10, r, 10, SKIPPED_DUPLICATE_LSN",
    "r, 9, r, 10, SKIPPED_DUPLICATE_LSN",
  })
  void eventsOfTheSameKindAreOrderedByLsnWhateverTheirCommitLsn(
      String op, long lsn, String storedOp, long storedLsn, ApplyOutcome expected) {
    // A redelivered event may carry another commit LSN; it must not matter.
    for (long commit : new long[] {1, 10, 99}) {
      assertThat(
              SilverLsnGuard.decide(
                  change(op, lsn, commit), new SilverState(storedLsn, 10, storedOp)))
          .isEqualTo(expected);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"c", "u", "d"})
  void aSnapshotReadNeverOverwritesALiveWriteStreamedAfterIt(String live) {
    for (long commit : new long[] {1, 9, 10}) {
      assertThat(SilverLsnGuard.decide(change("r", commit, commit), new SilverState(10, 10, live)))
          .isEqualTo(ApplyOutcome.SKIPPED_SNAPSHOT_BEHIND_LIVE);
    }
  }

  @Test
  void aSnapshotReadStreamedAfterTheLiveWriteIsApplied() {
    assertThat(SilverLsnGuard.decide(change("r", 11, 11), new SilverState(10, 10, "u")))
        .isEqualTo(ApplyOutcome.UPSERTED);
  }

  @Test
  void aTransactionOpenDuringTheSnapshotIsAppliedAlthoughItsLsnIsLower() {
    // The LSNs of a run against Debezium 3.7.1 and PostgreSQL 16 (docs/m06-sink-silver.md).
    SilverChange read = change("r", 29_908_368, 29_908_368);
    SilverChange late = change("u", 29_907_296, 29_909_864);

    assertThat(SilverLsnGuard.decide(late, read.state())).isEqualTo(ApplyOutcome.UPSERTED);
    assertThat(SilverLsnGuard.decide(read, late.state()))
        .isEqualTo(ApplyOutcome.SKIPPED_SNAPSHOT_BEHIND_LIVE);
  }

  @Test
  void theFirstTransactionAfterASnapshotIsAppliedAtTheSameCommitLsn() {
    // On an idle database the next WAL record starts exactly at the snapshot position.
    SilverChange read = change("r", 100, 100);
    SilverChange next = change("u", 100, 100);

    assertThat(SilverLsnGuard.decide(next, read.state())).isEqualTo(ApplyOutcome.UPSERTED);
    assertThat(SilverLsnGuard.decide(read, next.state()).applied()).isFalse();
  }

  @Test
  void aSoftDeleteKeepsItsLsnSoNothingOlderResurrectsTheRow() {
    SilverChange delete = change("d", 20, 20);
    for (String op : List.of("c", "u", "r")) {
      assertThat(SilverLsnGuard.decide(change(op, 19, 19), delete.state()).applied()).isFalse();
      assertThat(SilverLsnGuard.decide(change(op, 20, 20), delete.state()).applied()).isFalse();
      assertThat(SilverLsnGuard.decide(change(op, 21, 21), delete.state()).applied()).isTrue();
    }
  }

  @Test
  void replayingAStreamFromAnyPointLeavesTheSameRow() {
    // In stream order: the commit LSN never decreases, the LSN of a late committer does.
    List<SilverChange> stream =
        List.of(
            change("r", 10, 10),
            change("u", 12, 10),
            change("u", 20, 18),
            change("r", 35, 30),
            change("u", 25, 40),
            change("d", 55, 50),
            change("r", 60, 60),
            change("c", 60, 60));
    SilverState end = null;
    List<SilverChange> applied = new ArrayList<>();
    for (SilverChange event : stream) {
      assertThat(SilverLsnGuard.decide(event, end).applied()).as("%s", event).isTrue();
      end = event.state();
      applied.add(event);
      for (SilverChange replayed : applied) {
        assertThat(SilverLsnGuard.decide(replayed, end).applied())
            .as("%s after %s", replayed, event)
            .isFalse();
      }
    }
  }

  @Test
  void requiresAnEvent() {
    assertThatThrownBy(() -> SilverLsnGuard.decide(null, null))
        .isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> new SilverState(1, 1, null)).isInstanceOf(NullPointerException.class);
  }

  private static SilverChange change(String op, long lsn, long commitLsn) {
    return new SilverChange("k", lsn, commitLsn, op, 1, Map.of("k", "k"));
  }
}
