package com.cdclab.sink.bronze;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * A parsed change event: the flattened envelope for Bronze and the typed row for Silver.
 *
 * @param envelope the Bronze row
 * @param commitLsn end of the last transaction that was streamed before the event, from {@code
 *     source.sequence}; the event's own LSN if nothing was streamed before it
 * @param key key fields by name
 * @param image the row image that describes the new state, by field name: {@code before} for
 *     deletes, {@code after} otherwise; {@code null} if the envelope has none
 */
public record ChangeEvent(
    CdcEnvelope envelope, long commitLsn, Map<String, Object> key, Map<String, Object> image) {

  /** Validates the components and copies the maps, whose values may be {@code null}. */
  public ChangeEvent {
    Objects.requireNonNull(envelope, "envelope");
    key = Collections.unmodifiableMap(new LinkedHashMap<>(key));
    image = image == null ? null : Collections.unmodifiableMap(new LinkedHashMap<>(image));
  }
}
