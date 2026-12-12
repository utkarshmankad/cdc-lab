package com.cdclab.controlplane;

import java.util.List;

public record CollectionPage<T>(List<T> items, Page page) {
  public CollectionPage {
    items = List.copyOf(items);
  }

  public record Page(int limit, String nextCursor, boolean hasMore) {}
}
