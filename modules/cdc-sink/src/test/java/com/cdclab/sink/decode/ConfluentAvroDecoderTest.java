package com.cdclab.sink.decode;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.cdclab.sink.DebeziumAvro;
import java.util.Arrays;
import org.apache.avro.generic.GenericRecord;
import org.junit.jupiter.api.Test;

class ConfluentAvroDecoderTest {

  private final ConfluentAvroDecoder decoder = new ConfluentAvroDecoder(DebeziumAvro.lookup());

  @Test
  void decodesTheWireFormat() throws PoisonPillException {
    byte[] bytes = DebeziumAvro.wire(DebeziumAvro.KEY_ID, DebeziumAvro.key("p-1"));
    assertThat(((GenericRecord) decoder.decode(bytes)).get("product_id").toString())
        .isEqualTo("p-1");
  }

  @Test
  void rejectsBytesWithoutTheWireHeader() {
    assertThatThrownBy(() -> decoder.decode(new byte[] {1, 0, 0, 0, 11, 2}))
        .isInstanceOf(PoisonPillException.class)
        .hasMessageContaining("magic byte");
    assertThatThrownBy(() -> decoder.decode(new byte[] {0, 0}))
        .isInstanceOf(PoisonPillException.class);
    assertThatThrownBy(
            () -> decoder.decode("not avro".getBytes(java.nio.charset.StandardCharsets.UTF_8)))
        .isInstanceOf(PoisonPillException.class);
  }

  @Test
  void rejectsUnknownSchemaIds() {
    byte[] bytes = DebeziumAvro.wire(99, DebeziumAvro.key("p-1"));
    assertThatThrownBy(() -> decoder.decode(bytes))
        .isInstanceOf(PoisonPillException.class)
        .hasMessage("unknown schema id 99");
  }

  @Test
  void rejectsCorruptAndTrailingData() {
    byte[] good =
        DebeziumAvro.wire(
            DebeziumAvro.ENVELOPE_ID,
            DebeziumAvro.envelope("c", null, DebeziumAvro.row("p-1", 10), 42L, "false"));
    byte[] cut = Arrays.copyOf(good, good.length - 6);
    assertThatThrownBy(() -> decoder.decode(cut))
        .isInstanceOf(PoisonPillException.class)
        .hasMessageContaining("corrupt Avro datum");
    byte[] longer = Arrays.copyOf(good, good.length + 3);
    assertThatThrownBy(() -> decoder.decode(longer))
        .isInstanceOf(PoisonPillException.class)
        .hasMessageContaining("trailing bytes");
    byte[] wrongSchema = DebeziumAvro.wire(DebeziumAvro.ENVELOPE_ID, DebeziumAvro.key("p-1"));
    assertThatThrownBy(() -> decoder.decode(wrongSchema)).isInstanceOf(PoisonPillException.class);
  }

  @Test
  void aCorruptLengthPrefixIsRejectedBeforeAnyAllocation() {
    // Header for KEY_ID, then a string length of 2^31 - 9 (zig-zag varint) and no data.
    byte[] hugeLength = {
      0, 0, 0, 0, DebeziumAvro.KEY_ID, (byte) 0xEE, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, 0x0F
    };
    assertThatThrownBy(() -> decoder.decode(hugeLength))
        .isInstanceOf(PoisonPillException.class)
        .hasMessageContaining("corrupt Avro datum");
  }

  @Test
  void requiresBytesAndALookup() {
    assertThatThrownBy(() -> decoder.decode(null)).isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> new ConfluentAvroDecoder(null))
        .isInstanceOf(NullPointerException.class);
  }
}
