package com.cdclab.sink.bronze;

import com.cdclab.sink.decode.AvroJson;
import com.cdclab.sink.decode.ConfluentAvroDecoder;
import com.cdclab.sink.decode.PoisonPillException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.consumer.ConsumerRecord;

/**
 * Turns a Debezium Avro key/value pair into a {@link ChangeEvent}. Anything that does not look like
 * a Debezium PostgreSQL change event is a poison pill.
 */
public final class EnvelopeParser {

  /**
   * {@code source.sequence} is the JSON text {@code ["<commit>","<position>"]}: the end of the last
   * transaction streamed before the event (null for the initial snapshot), and the event's LSN.
   */
  private static final Pattern SEQUENCE =
      Pattern.compile("\\[(?:null|\"(\\d{1,18})\"),\"(\\d{1,18})\"]");

  private final ConfluentAvroDecoder decoder;

  /**
   * Creates a parser.
   *
   * @param decoder decodes the Confluent wire format
   */
  public EnvelopeParser(ConfluentAvroDecoder decoder) {
    this.decoder = Objects.requireNonNull(decoder, "decoder");
  }

  /**
   * Parses one non-tombstone record.
   *
   * @param record the raw Kafka record; its value must not be {@code null}
   * @return the event
   * @throws PoisonPillException if the record cannot be decoded or lacks required fields
   */
  public ChangeEvent parse(ConsumerRecord<byte[], byte[]> record) throws PoisonPillException {
    Objects.requireNonNull(record, "record");
    if (record.key() == null) {
      throw new PoisonPillException("record has no key");
    }
    GenericRecord key = asRecord(decoder.decode(record.key()), "key");
    GenericRecord value = asRecord(decoder.decode(record.value()), "value");

    String op = string(value, "op");
    if (op == null || !CdcEnvelope.OPERATIONS.contains(op)) {
      throw new PoisonPillException("envelope has no valid op");
    }
    GenericRecord source = optionalRecord(value, "source");
    if (source == null) {
      throw new PoisonPillException("envelope has no source block");
    }
    Matcher sequence = SEQUENCE.matcher(Objects.requireNonNullElse(string(source, "sequence"), ""));
    boolean positioned = sequence.matches();
    Long lsn = number(source, "lsn");
    if (lsn == null && "r".equals(op) && positioned) {
      // Debezium leaves lsn empty on incremental snapshot reads. The stream position of their
      // chunk, which Decision D16 compares, is only in the sequence.
      lsn = Long.valueOf(sequence.group(2));
    }
    if (lsn == null) {
      throw new PoisonPillException("envelope source has no lsn");
    }
    Long tsMs = number(source, "ts_ms");
    if (tsMs == null) {
      throw new PoisonPillException("envelope source has no ts_ms");
    }
    String snapshotFlag = string(source, "snapshot");
    boolean snapshot = "r".equals(op) || (snapshotFlag != null && !"false".equals(snapshotFlag));
    GenericRecord before = optionalRecord(value, "before");
    GenericRecord after = optionalRecord(value, "after");
    CdcEnvelope envelope =
        new CdcEnvelope(
            record.topic() + ":" + record.partition() + ":" + record.offset(),
            recordKey(key),
            op,
            lsn,
            number(source, "txId"),
            tsMs,
            snapshot,
            record.topic(),
            record.partition(),
            record.offset(),
            before == null ? null : AvroJson.toJson(before),
            after == null ? null : AvroJson.toJson(after));
    return new ChangeEvent(
        envelope,
        positioned && sequence.group(1) != null ? Long.parseLong(sequence.group(1)) : lsn,
        fields(key),
        fields("d".equals(op) ? before : after));
  }

  private static Map<String, Object> fields(GenericRecord record) {
    if (record == null) {
      return null;
    }
    Map<String, Object> values = new LinkedHashMap<>();
    record.getSchema().getFields().forEach(f -> values.put(f.name(), record.get(f.pos())));
    return values;
  }

  private static String recordKey(GenericRecord key) {
    List<Schema.Field> fields = key.getSchema().getFields();
    if (fields.size() == 1) {
      Object single = key.get(0);
      return single == null ? "null" : single.toString();
    }
    return AvroJson.toJson(key);
  }

  private static GenericRecord asRecord(Object datum, String part) throws PoisonPillException {
    if (datum instanceof GenericRecord record) {
      return record;
    }
    throw new PoisonPillException("record " + part + " is not an Avro record");
  }

  private static Object field(GenericRecord record, String name) {
    return record.getSchema().getField(name) == null ? null : record.get(name);
  }

  private static GenericRecord optionalRecord(GenericRecord record, String name)
      throws PoisonPillException {
    Object value = field(record, name);
    if (value == null || value instanceof GenericRecord) {
      return (GenericRecord) value;
    }
    throw new PoisonPillException("envelope field " + name + " is not a record");
  }

  private static String string(GenericRecord record, String name) {
    Object value = field(record, name);
    return value == null ? null : value.toString();
  }

  private static Long number(GenericRecord record, String name) throws PoisonPillException {
    Object value = field(record, name);
    return switch (value) {
      case null -> null;
      case Long longValue -> longValue;
      case Integer intValue -> intValue.longValue();
      default -> throw new PoisonPillException("envelope field " + name + " is not a number");
    };
  }
}
