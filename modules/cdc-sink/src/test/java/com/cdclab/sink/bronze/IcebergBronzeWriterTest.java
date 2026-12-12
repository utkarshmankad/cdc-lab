package com.cdclab.sink.bronze;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.cdclab.sink.lakehouse.LakehouseBootstrap;
import java.io.IOException;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class IcebergBronzeWriterTest {

  private static final TableIdentifier PRODUCTS =
      TableIdentifier.of("retail_bronze", "products_raw");
  private static final OffsetDateTime INGEST =
      OffsetDateTime.of(2026, 12, 12, 7, 30, 0, 0, ZoneOffset.UTC);

  private InMemoryCatalog catalog;

  @BeforeEach
  void open() {
    catalog = new InMemoryCatalog();
    catalog.initialize("test", Map.of());
    new LakehouseBootstrap().bootstrap(catalog);
  }

  @AfterEach
  void close() throws IOException {
    catalog.close();
  }

  @Test
  void appendsOneParquetFileInOneCommitPartitionedByIngestDay() throws IOException {
    IcebergBronzeWriter writer = new IcebergBronzeWriter(catalog, 1);
    writer.append(PRODUCTS, List.of(envelope(10, "c"), envelope(11, "u")), INGEST);
    writer.append(PRODUCTS, List.of(envelope(10, "c")), INGEST);

    Table table = catalog.loadTable(PRODUCTS);
    assertThat(table.snapshots()).hasSize(2);
    assertThat(table.currentSnapshot().summary()).containsEntry("added-data-files", "1");
    List<Record> rows = new ArrayList<>();
    try (CloseableIterable<Record> scan = IcebergGenerics.read(table).build()) {
      scan.forEach(rows::add);
    }
    assertThat(rows).hasSize(3);
    Record first =
        rows.stream().filter(r -> "u".equals(r.getField("source_op"))).findFirst().orElseThrow();
    assertThat(first.getField("event_id")).isEqualTo("cdc.public.products:0:11");
    assertThat(first.getField("record_key")).isEqualTo("p-1");
    assertThat(first.getField("source_lsn")).isEqualTo(1011L);
    assertThat(first.getField("source_tx_id")).isNull();
    assertThat(first.getField("is_snapshot")).isEqualTo(false);
    assertThat(first.getField("kafka_partition")).isEqualTo(0);
    assertThat(first.getField("after_json")).isEqualTo("{\"v\":11}");
    assertThat(first.getField("ingest_ts")).isEqualTo(INGEST);
    assertThat(rows)
        .filteredOn(r -> "cdc.public.products:0:10".equals(r.getField("event_id")))
        .hasSize(2);
  }

  @Test
  void refusesAnEmptyBatch() {
    IcebergBronzeWriter writer = new IcebergBronzeWriter(catalog, 1);
    assertThatThrownBy(() -> writer.append(PRODUCTS, List.of(), INGEST))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> writer.append(PRODUCTS, null, INGEST))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> writer.append(PRODUCTS, List.of(envelope(1, "c")), null))
        .isInstanceOf(NullPointerException.class);
  }

  private static CdcEnvelope envelope(long offset, String op) {
    return new CdcEnvelope(
        "cdc.public.products:0:" + offset,
        "p-1",
        op,
        1000 + offset,
        null,
        1_797_000_000_000L,
        false,
        "cdc.public.products",
        0,
        offset,
        null,
        "{\"v\":" + offset + "}");
  }
}
