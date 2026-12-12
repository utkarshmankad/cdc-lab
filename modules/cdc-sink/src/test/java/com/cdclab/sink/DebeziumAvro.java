package com.cdclab.sink;

import com.cdclab.sink.decode.SchemaLookup;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.Map;
import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.EncoderFactory;

/** Builds Debezium-shaped Avro keys and envelopes in the Confluent wire format for tests. */
public final class DebeziumAvro {

  /** Key schema of {@code cdc.public.products}. */
  public static final Schema PRODUCT_KEY =
      SchemaBuilder.record("Key")
          .namespace("cdc.public.products")
          .fields()
          .requiredString("product_id")
          .endRecord();

  /** Row schema of {@code cdc.public.products} (subset). */
  public static final Schema PRODUCT_ROW =
      SchemaBuilder.record("Value")
          .namespace("cdc.public.products")
          .fields()
          .requiredString("product_id")
          .requiredString("sku")
          .requiredLong("price_cents")
          .optionalString("description")
          .endRecord();

  /** Debezium PostgreSQL source block (subset). */
  public static final Schema SOURCE =
      SchemaBuilder.record("Source")
          .namespace("io.debezium.connector.postgresql")
          .fields()
          .requiredString("version")
          .requiredLong("ts_ms")
          .name("snapshot")
          .type()
          .unionOf()
          .nullType()
          .and()
          .stringType()
          .endUnion()
          .nullDefault()
          .optionalLong("txId")
          .optionalLong("lsn")
          .optionalString("sequence")
          .endRecord();

  /** Debezium envelope of {@code cdc.public.products}. */
  public static final Schema PRODUCT_ENVELOPE = envelopeSchema(PRODUCT_ROW);

  /** Schema IDs used by {@link #lookup()}. */
  public static final int KEY_ID = 11;

  /** Envelope schema ID. */
  public static final int ENVELOPE_ID = 12;

  private DebeziumAvro() {}

  /**
   * A lookup that knows {@link #KEY_ID} and {@link #ENVELOPE_ID}.
   *
   * @return the lookup
   */
  public static SchemaLookup lookup() {
    Map<Integer, Schema> schemas = new HashMap<>();
    schemas.put(KEY_ID, PRODUCT_KEY);
    schemas.put(ENVELOPE_ID, PRODUCT_ENVELOPE);
    return id -> {
      Schema schema = schemas.get(id);
      if (schema == null) {
        throw new com.cdclab.sink.decode.PoisonPillException("unknown schema id " + id);
      }
      return schema;
    };
  }

  /**
   * The Debezium envelope of a row schema.
   *
   * @param row the row schema
   * @return the envelope schema
   */
  public static Schema envelopeSchema(Schema row) {
    Schema image = Schema.createUnion(Schema.create(Schema.Type.NULL), row);
    return SchemaBuilder.record("Envelope")
        .namespace(row.getNamespace())
        .fields()
        .name("before")
        .type(image)
        .withDefault(null)
        .name("after")
        .type(image)
        .withDefault(null)
        .name("source")
        .type(SOURCE)
        .noDefault()
        .requiredString("op")
        .optionalLong("ts_ms")
        .endRecord();
  }

  /**
   * A product key.
   *
   * @param productId the primary key
   * @return the key record
   */
  public static GenericRecord key(String productId) {
    GenericRecord key = new GenericData.Record(PRODUCT_KEY);
    key.put("product_id", productId);
    return key;
  }

  /**
   * A product row image.
   *
   * @param productId primary key
   * @param priceCents price
   * @return the row
   */
  public static GenericRecord row(String productId, long priceCents) {
    GenericRecord row = new GenericData.Record(PRODUCT_ROW);
    row.put("product_id", productId);
    row.put("sku", "SKU-" + productId);
    row.put("price_cents", priceCents);
    row.put("description", null);
    return row;
  }

  /**
   * A product change envelope.
   *
   * @param op Debezium op
   * @param before before image or {@code null}
   * @param after after image or {@code null}
   * @param lsn source LSN or {@code null}
   * @param snapshot source snapshot flag or {@code null}
   * @return the envelope
   */
  public static GenericRecord envelope(
      String op, GenericRecord before, GenericRecord after, Long lsn, String snapshot) {
    return envelope(PRODUCT_ENVELOPE, op, before, after, lsn, snapshot);
  }

  /**
   * A change envelope of any table.
   *
   * @param schema its envelope schema
   * @param op Debezium op
   * @param before before image or {@code null}
   * @param after after image or {@code null}
   * @param lsn source LSN or {@code null}; incremental snapshot reads carry it only in the
   *     sequence, like those of Debezium 3.7.1
   * @param snapshot source snapshot flag or {@code null}
   * @return the envelope
   */
  public static GenericRecord envelope(
      Schema schema,
      String op,
      GenericRecord before,
      GenericRecord after,
      Long lsn,
      String snapshot) {
    GenericRecord source = new GenericData.Record(SOURCE);
    source.put("version", "3.7.1.Final");
    source.put("ts_ms", 1_797_000_000_000L);
    source.put("snapshot", snapshot);
    source.put("txId", 754L);
    boolean incrementalRead = "r".equals(op) && "incremental".equals(snapshot);
    source.put("lsn", incrementalRead ? null : lsn);
    source.put("sequence", lsn == null ? null : "[\"" + (lsn - 1) + "\",\"" + lsn + "\"]");
    GenericRecord envelope = new GenericData.Record(schema);
    envelope.put("before", before);
    envelope.put("after", after);
    envelope.put("source", source);
    envelope.put("op", op);
    envelope.put("ts_ms", 1_797_000_000_100L);
    return envelope;
  }

  /**
   * Serializes a datum in the Confluent wire format.
   *
   * @param schemaId schema ID to write in the header
   * @param datum the datum
   * @return magic byte, schema ID, Avro binary
   */
  public static byte[] wire(int schemaId, GenericRecord datum) {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    out.write(0);
    out.writeBytes(ByteBuffer.allocate(4).putInt(schemaId).array());
    BinaryEncoder encoder = EncoderFactory.get().binaryEncoder(out, null);
    try {
      new GenericDatumWriter<GenericRecord>(datum.getSchema()).write(datum, encoder);
      encoder.flush();
    } catch (IOException impossible) {
      throw new UncheckedIOException(impossible);
    }
    return out.toByteArray();
  }
}
