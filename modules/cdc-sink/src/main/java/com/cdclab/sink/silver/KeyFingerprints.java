package com.cdclab.sink.silver;

import java.util.UUID;

/**
 * A compact set of 64-bit key fingerprints, about 16 bytes per key. It answers "certainly new" or
 * "may exist": a collision only costs a needless lookup, and a key that was added is never reported
 * as new.
 */
final class KeyFingerprints {

  private static final int INITIAL_CAPACITY = 1024;

  private long[] slots = new long[INITIAL_CAPACITY];
  private int size;

  void add(Object key) {
    if ((size + 1) * 2 > slots.length) {
      long[] old = slots;
      slots = new long[old.length * 2];
      size = 0;
      for (long value : old) {
        if (value != 0) {
          insert(value);
        }
      }
    }
    insert(fingerprint(key));
  }

  boolean mayContain(Object key) {
    long value = fingerprint(key);
    int slot = slot(value);
    while (slots[slot] != 0) {
      if (slots[slot] == value) {
        return true;
      }
      slot = (slot + 1) & (slots.length - 1);
    }
    return false;
  }

  private void insert(long value) {
    int slot = slot(value);
    while (slots[slot] != 0) {
      if (slots[slot] == value) {
        return;
      }
      slot = (slot + 1) & (slots.length - 1);
    }
    slots[slot] = value;
    size++;
  }

  private int slot(long value) {
    return (int) (value >>> 32) & (slots.length - 1);
  }

  /** Never 0, which marks an empty slot. */
  static long fingerprint(Object key) {
    long bits =
        key instanceof UUID uuid
            ? uuid.getMostSignificantBits() ^ Long.rotateLeft(uuid.getLeastSignificantBits(), 31)
            : key.hashCode();
    // The finalizer of MurmurHash3 spreads the bits over the whole word.
    bits = (bits ^ (bits >>> 33)) * 0xff51afd7ed558ccdL;
    bits = (bits ^ (bits >>> 33)) * 0xc4ceb9fe1a85ec53L;
    bits ^= bits >>> 33;
    return bits == 0 ? 1 : bits;
  }
}
