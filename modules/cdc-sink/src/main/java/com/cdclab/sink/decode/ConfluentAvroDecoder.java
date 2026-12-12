package com.cdclab.sink.decode;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Objects;
import org.apache.avro.AvroRuntimeException;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.io.BinaryDecoder;
import org.apache.avro.io.DecoderFactory;

/**
 * Decodes the Confluent Avro wire format: magic byte {@code 0}, a 4-byte big-endian schema ID, then
 * the Avro binary datum written with that schema.
 */
public final class ConfluentAvroDecoder {

  private static final byte MAGIC = 0;
  private static final int HEADER_LENGTH = 5;

  private final SchemaLookup schemas;

  /**
   * Creates a decoder.
   *
   * @param schemas resolves schema IDs
   */
  public ConfluentAvroDecoder(SchemaLookup schemas) {
    this.schemas = Objects.requireNonNull(schemas, "schemas");
  }

  /**
   * Decodes one serialized value.
   *
   * @param bytes the Kafka key or value bytes; not {@code null}
   * @return the decoded datum (a record for Debezium keys and envelopes)
   * @throws PoisonPillException if the bytes are not a valid datum for a registered schema
   * @throws TransientSinkException if the schema registry cannot be reached
   */
  public Object decode(byte[] bytes) throws PoisonPillException {
    Objects.requireNonNull(bytes, "bytes");
    if (bytes.length < HEADER_LENGTH || bytes[0] != MAGIC) {
      throw new PoisonPillException("not Confluent Avro wire format (missing magic byte)");
    }
    int schemaId = ByteBuffer.wrap(bytes, 1, 4).getInt();
    Schema schema = schemas.byId(schemaId);
    BinaryDecoder decoder =
        DecoderFactory.get()
            .binaryDecoder(bytes, HEADER_LENGTH, bytes.length - HEADER_LENGTH, null);
    try {
      Object datum = new GenericDatumReader<>(schema).read(null, decoder);
      if (!decoder.isEnd()) {
        throw new PoisonPillException(
            "schema id " + schemaId + ": trailing bytes after the Avro datum");
      }
      return datum;
    } catch (IOException
        | AvroRuntimeException
        | IndexOutOfBoundsException
        | ClassCastException corrupt) {
      throw new PoisonPillException("schema id " + schemaId + ": corrupt Avro datum", corrupt);
    }
  }
}
