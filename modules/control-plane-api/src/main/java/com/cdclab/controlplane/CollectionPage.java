package com.cdclab.controlplane;

import java.util.List;

public record CollectionPage<T>(List<T> items, Page page) {
  public CollectionPage {
    items = List.copyOf(items);
  }

  static int limit(String requested) {
    int limit;
    try {
      limit = requested == null ? 20 : Integer.parseInt(requested);
    } catch (NumberFormatException ex) {
      throw new ApiFailure(400, "INVALID_LIMIT");
    }
    if (limit < 1 || limit > 100) {
      throw new ApiFailure(400, "INVALID_LIMIT");
    }
    return limit;
  }

  public record Page(int limit, String nextCursor, boolean hasMore) {}
}
