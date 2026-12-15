package com.cdclab.traffic;

import java.util.UUID;

/** Counts source row changes. A purchase and a markdown each modify two rows. */
public final class RetailWorkloadModel {
  static final int TICKS_PER_SECOND = 10;
  static final int SEED_PRODUCTS = 128;
  static final int LAUNCH_PRODUCTS = 500;

  public record Batch(int catalog, int orders, int markdowns) {
    int events() {
      return catalog + 2 * (orders + markdowns);
    }
  }

  /** Distribute the remainder between adjacent 100 ms ticks without accumulating rounding error. */
  public record Mix(int seconds, int events, int catalogPercent, int pricePercent) {
    public Batch at(int tick) {
      return new Batch(
          changes(events * catalogPercent / 100, tick),
          changes(events * (100 - catalogPercent - pricePercent) / 200, tick),
          changes(events * pricePercent / 200, tick));
    }

    private int changes(int count, int tick) {
      int ticks = seconds * TICKS_PER_SECOND;
      return (tick + 1) * count / ticks - tick * count / ticks;
    }
  }

  static final Mix BASELINE = new Mix(120, 120 * 60, 10, 15);
  static final Mix COOLDOWN = new Mix(60, 60 * 30, 10, 15);

  private final long seed;
  private int sequence;

  public RetailWorkloadModel(long seed) {
    this.seed = seed;
  }

  UUID product(int index) {
    return new UUID(seed, index + 1L);
  }

  UUID nextId() {
    return new UUID(seed, 1_000_000L + sequence++);
  }

  UUID nextProduct(int size) {
    return product(Math.floorMod(sequence++ * 37, size));
  }

  String sku(int index) {
    return "LAB-" + Long.toUnsignedString(seed, 16) + "-" + index;
  }
}
