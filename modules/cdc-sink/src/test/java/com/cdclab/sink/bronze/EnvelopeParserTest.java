package com.cdclab.sink.bronze;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.cdclab.sink.DebeziumAvro;
import com.cdclab.sink.decode.ConfluentAvroDecoder;
import com.cdclab.sink.decode.PoisonPillException;
import java.util.Map;
import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

class EnvelopeParserTest {

  private final EnvelopeParser parser =
      new EnvelopeParser(new ConfluentAvroDecoder(DebeziumAvro.lookup()));

  @Test
  void flattensALiveUpdate() throws PoisonPillException {
    CdcEnvelope envelope =
        parser.parse(
            record(
                DebeziumAvro.key("p-1"),
                DebeziumAvro.envelope(
                    "u",
                    DebeziumAvro.row("p-1", 10),
                    DebeziumAvro.row("p-1", 12),
                    4242L,
                    "false")));

    assertThat(envelope.eventId()).isEqualTo("cdc.public.products:2:17");
    assertThat(envelope.recordKey()).isEqualTo("p-1");
    assertThat(envelope.sourceOp()).isEqualTo("u");
    assertThat(envelope.sourceLsn()).isEqualTo(4242L);
    assertThat(envelope.sourceTxId()).isEqualTo(754L);
    assertThat(envelope.sourceTsMs()).isEqualTo(1_797_000_000_000L);
    assertThat(envelope.snapshot()).isFalse();
    assertThat(envelope.kafkaTopic()).isEqualTo("cdc.public.products");
    assertThat(envelope.kafkaPartition()).isEqualTo(2);
    assertThat(envelope.kafkaOffset()).isEqualTo(17L);
    assertThat(envelope.beforeJson())
        .isEqualTo(
            "{\"product_id\":\"p-1\",\"sku\":\"SKU-p-1\",\"price_cents\":10,\"description\":null}");
    assertThat(envelope.afterJson()).contains("\"price_cents\":12");
  }

  @Test
  void marksSnapshotReadsAndSnapshotFlags() throws PoisonPillException {
    assertThat(parse("r", null, DebeziumAvro.row("p", 1), 1L, null).snapshot()).isTrue();
    assertThat(parse("c", null, DebeziumAvro.row("p", 1), 1L, "incremental").snapshot()).isTrue();
    assertThat(parse("c", null, DebeziumAvro.row("p", 1), 1L, null).snapshot()).isFalse();
    CdcEnvelope delete = parse("d", DebeziumAvro.row("p", 1), null, 9L, "false");
    assertThat(delete.afterJson()).isNull();
    assertThat(delete.beforeJson()).isNotNull();
  }

  @Test
  void compositeKeysBecomeJson() throws PoisonPillException {
    Schema keySchema =
        SchemaBuilder.record("Key").fields().requiredString("a").requiredInt("b").endRecord();
    GenericRecord key = new GenericData.Record(keySchema);
    key.put("a", "x");
    key.put("b", 3);
    EnvelopeParser composite =
        new EnvelopeParser(
            new ConfluentAvroDecoder(id -> id == 7 ? keySchema : DebeziumAvro.lookup().byId(id)));
    CdcEnvelope envelope =
        composite.parse(
            new ConsumerRecord<>(
                "cdc.public.order_items",
                0,
                1,
                DebeziumAvro.wire(7, key),
                DebeziumAvro.wire(
                    DebeziumAvro.ENVELOPE_ID,
                    DebeziumAvro.envelope("c", null, DebeziumAvro.row("p", 1), 1L, "false"))));
    assertThat(envelope.recordKey()).isEqualTo("{\"a\":\"x\",\"b\":3}");
  }

  @Test
  void rejectsEnvelopesWithoutTheRequiredFields() {
    assertPoison(DebeziumAvro.envelope("x", null, null, 1L, null), "no valid op");
    assertPoison(DebeziumAvro.envelope("c", null, null, null, null), "no lsn");
    GenericRecord noTs = DebeziumAvro.envelope("c", null, null, 1L, null);
    Schema sourceWithoutTs =
        SchemaBuilder.record("Source").fields().optionalLong("lsn").endRecord();
    Schema envelopeSchema =
        SchemaBuilder.record("Envelope")
            .fields()
            .name("source")
            .type(sourceWithoutTs)
            .noDefault()
            .requiredString("op")
            .endRecord();
    GenericRecord source = new GenericData.Record(sourceWithoutTs);
    source.put("lsn", 5L);
    GenericRecord envelope = new GenericData.Record(envelopeSchema);
    envelope.put("source", source);
    envelope.put("op", "c");
    assertPoisonWith(envelopeSchema, envelope, "no ts_ms");

    Schema noSource = SchemaBuilder.record("Envelope").fields().requiredString("op").endRecord();
    GenericRecord bare = new GenericData.Record(noSource);
    bare.put("op", "c");
    assertPoisonWith(noSource, bare, "no source block");

    Schema stringSource =
        SchemaBuilder.record("Envelope")
            .fields()
            .requiredString("source")
            .requiredString("op")
            .endRecord();
    GenericRecord weird = new GenericData.Record(stringSource);
    weird.put("source", "x");
    weird.put("op", "c");
    assertPoisonWith(stringSource, weird, "field source is not a record");

    Schema textLsnSource =
        SchemaBuilder.record("Source").fields().requiredString("lsn").endRecord();
    Schema textLsn =
        SchemaBuilder.record("Envelope")
            .fields()
            .name("source")
            .type(textLsnSource)
            .noDefault()
            .requiredString("op")
            .endRecord();
    GenericRecord textSource = new GenericData.Record(textLsnSource);
    textSource.put("lsn", "0/1");
    GenericRecord withTextLsn = new GenericData.Record(textLsn);
    withTextLsn.put("source", textSource);
    withTextLsn.put("op", "c");
    assertPoisonWith(textLsn, withTextLsn, "lsn is not a number");
    assertThat(noTs).isNotNull();
  }

  @Test
  void rejectsKeylessAndNonRecordData() {
    byte[] value =
        DebeziumAvro.wire(
            DebeziumAvro.ENVELOPE_ID,
            DebeziumAvro.envelope("c", null, DebeziumAvro.row("p", 1), 1L, "false"));
    assertThatThrownBy(
            () -> parser.parse(new ConsumerRecord<>("cdc.public.products", 0, 0, null, value)))
        .isInstanceOf(PoisonPillException.class)
        .hasMessage("record has no key");
    Schema intSchema = SchemaBuilder.builder().intType();
    EnvelopeParser ints = new EnvelopeParser(new ConfluentAvroDecoder(id -> intSchema));
    byte[] five = {0, 0, 0, 0, 1, 10};
    assertThatThrownBy(() -> ints.parse(new ConsumerRecord<>("t", 0, 0, five, five)))
        .hasMessage("record key is not an Avro record");
    assertThatThrownBy(() -> parser.parse(null)).isInstanceOf(NullPointerException.class);
  }

  @Test
  void integerTimestampsAreAccepted() throws PoisonPillException {
    Schema source =
        SchemaBuilder.record("Source")
            .fields()
            .requiredLong("lsn")
            .requiredInt("ts_ms")
            .endRecord();
    Schema schema =
        SchemaBuilder.record("Envelope")
            .fields()
            .name("source")
            .type(source)
            .noDefault()
            .requiredString("op")
            .endRecord();
    GenericRecord src = new GenericData.Record(source);
    src.put("lsn", 3L);
    src.put("ts_ms", 99);
    GenericRecord envelope = new GenericData.Record(schema);
    envelope.put("source", src);
    envelope.put("op", "c");
    EnvelopeParser custom = new EnvelopeParser(new ConfluentAvroDecoder(lookup(schema)));
    CdcEnvelope parsed =
        custom.parse(
            new ConsumerRecord<>(
                "t",
                0,
                0,
                DebeziumAvro.wire(DebeziumAvro.KEY_ID, DebeziumAvro.key("k")),
                DebeziumAvro.wire(50, envelope)));
    assertThat(parsed.sourceTsMs()).isEqualTo(99L);
    assertThat(parsed.sourceTxId()).isNull();
    assertThat(parsed.beforeJson()).isNull();
  }

  @Test
  void envelopeRecordValidatesItsOperation() {
    assertThatThrownBy(
            () -> new CdcEnvelope("e", "k", "x", 1, null, 1, false, "t", 0, 0, null, null))
        .isInstanceOf(IllegalArgumentException.class);
  }

  private CdcEnvelope parse(
      String op, GenericRecord before, GenericRecord after, Long lsn, String snapshot)
      throws PoisonPillException {
    return parser.parse(
        record(DebeziumAvro.key("p"), DebeziumAvro.envelope(op, before, after, lsn, snapshot)));
  }

  private void assertPoison(GenericRecord envelope, String message) {
    assertThatThrownBy(() -> parser.parse(record(DebeziumAvro.key("p"), envelope)))
        .isInstanceOf(PoisonPillException.class)
        .hasMessageContaining(message);
  }

  private static void assertPoisonWith(Schema schema, GenericRecord envelope, String message) {
    EnvelopeParser custom = new EnvelopeParser(new ConfluentAvroDecoder(lookup(schema)));
    assertThatThrownBy(() ->
            custom.parse(
                new ConsumerRecord<>(
                    "t",
                    0,
                    0,
                    DebeziumAvro.wire(DebeziumAvro.KEY_ID, DebeziumAvro.key("k")),
                    DebeziumAvro.wire(50, envelope))))
        .isInstanceOf(PoisonPillException.class)
        .hasMessageContaining(message);
  }

  private static com.cdclab.sink.decode.SchemaLookup lookup(Schema envelope) {
    Map<Integer, Schema> schemas =
        Map.of(DebeziumAvro.KEY_ID, DebeziumAvro.PRODUCT_KEY, 50, envelope);
    return schemas::get;
  }

  private static ConsumerRecord<byte[], byte[]> record(GenericRecord key, GenericRecord envelope) {
    return new ConsumerRecord<>(
        "cdc.public.products",
        2,
        17,
        DebeziumAvro.wire(DebeziumAvro.KEY_ID, key),
        DebeziumAvro.wire(DebeziumAvro.ENVELOPE_ID, envelope));
  }
}
