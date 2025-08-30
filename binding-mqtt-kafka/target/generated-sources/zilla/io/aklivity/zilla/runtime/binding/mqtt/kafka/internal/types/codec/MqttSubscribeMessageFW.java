// TODO: license
package io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types.codec;

import io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types.OctetsFW;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class MqttSubscribeMessageFW extends Flyweight {
  public static final int FIELD_OFFSET_EXTENSION_LENGTH = 0;

  private static final int FIELD_SIZE_EXTENSION_LENGTH = 4;

  public static final int FIELD_OFFSET_EXTENSION = FIELD_OFFSET_EXTENSION_LENGTH + FIELD_SIZE_EXTENSION_LENGTH;

  public static final int FIELD_OFFSET_PAYLOAD_LENGTH = 0;

  private static final int FIELD_SIZE_PAYLOAD_LENGTH = 4;

  public static final int FIELD_OFFSET_PAYLOAD = FIELD_OFFSET_PAYLOAD_LENGTH + FIELD_SIZE_PAYLOAD_LENGTH;

  private final OctetsFW extensionRO = new OctetsFW();

  private final OctetsFW payloadRO = new OctetsFW();

  public long extensionLength() {
    return (long)(buffer().getInt(offset() + FIELD_OFFSET_EXTENSION_LENGTH) & 0xFFFF_FFFFL);
  }

  public OctetsFW extension() {
    return extensionRO;
  }

  public long payloadLength() {
    return (long)(buffer().getInt(extensionRO.limit() + FIELD_OFFSET_PAYLOAD_LENGTH) & 0xFFFF_FFFFL);
  }

  public OctetsFW payload() {
    return payloadRO;
  }

  @Override
  public MqttSubscribeMessageFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    extensionRO.wrap(buffer, offset + FIELD_OFFSET_EXTENSION, offset + FIELD_OFFSET_EXTENSION + (int) extensionLength());
    payloadRO.wrap(buffer, extensionRO.limit() + FIELD_OFFSET_PAYLOAD, extensionRO.limit() + FIELD_OFFSET_PAYLOAD + (int) payloadLength());
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public MqttSubscribeMessageFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    int limit;
    limit = offset + FIELD_OFFSET_EXTENSION + (int) extensionLength();
    if (limit > maxLimit || null == extensionRO.tryWrap(buffer, offset + FIELD_OFFSET_EXTENSION, limit)) {
      return null;
    }
    limit = extensionRO.limit() + FIELD_OFFSET_PAYLOAD + (int) payloadLength();
    if (limit > maxLimit || null == payloadRO.tryWrap(buffer, extensionRO.limit() + FIELD_OFFSET_PAYLOAD, limit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return payloadRO.limit();
  }

  @Override
  public String toString() {
    return String.format("MQTT_SUBSCRIBE_MESSAGE [extensionLength=%d, extension=%s, payloadLength=%d, payload=%s]", extensionLength(), extension(), payloadLength(), payload());
  }

  public static final class Builder extends Flyweight.Builder<MqttSubscribeMessageFW> {
    public static final long DEFAULT_EXTENSION_LENGTH = 0;

    private static final int INDEX_EXTENSION = 0;

    public static final long DEFAULT_PAYLOAD_LENGTH = 0;

    private static final int INDEX_PAYLOAD = 1;

    private static final int FIELD_COUNT = 2;

    private int dynamicOffsetExtensionLength;

    private final OctetsFW.Builder extensionRW = new OctetsFW.Builder();

    private int dynamicOffsetPayloadLength;

    private final OctetsFW.Builder payloadRW = new OctetsFW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new MqttSubscribeMessageFW());
    }

    private Builder extensionLength(long value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"extensionLength\"", value));
      }
      if (value > 0xFFFFFFFFL) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"extensionLength\"", value));
      }
      int newLimit = limit() + FIELD_SIZE_EXTENSION_LENGTH;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), (int)(value & 0xFFFF_FFFFL));
      dynamicOffsetExtensionLength = limit();
      limit(newLimit);
      return this;
    }

    private OctetsFW.Builder extension() {
      extensionLength(DEFAULT_EXTENSION_LENGTH);
      assert lastFieldSet == INDEX_EXTENSION - 1;
      return extensionRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder extension(OctetsFW value) {
      int size$;
      int newLimit;
      OctetsFW.Builder extensionRW = extension();
      if (value == null) {
        throw new IllegalArgumentException("value cannot be null for field \"extension\" that does not default to null");
      }
      extensionRW.set(value);
      newLimit = extensionRW.build().limit();
      size$ = newLimit - limit();
      limit(dynamicOffsetExtensionLength);
      extensionLength(size$);
      limit(newLimit);
      lastFieldSet = INDEX_EXTENSION;
      return this;
    }

    public Builder extension(Consumer<OctetsFW.Builder> mutator) {
      OctetsFW.Builder extensionRW = extension();
      mutator.accept(extensionRW);
      int newLimit = extensionRW.build().limit();
      int size$ = newLimit - limit();
      limit(dynamicOffsetExtensionLength);
      extensionLength(size$);
      limit(newLimit);
      lastFieldSet = INDEX_EXTENSION;
      return this;
    }

    public Builder extension(DirectBuffer buffer, int offset, int length) {
      OctetsFW.Builder extensionRW = extension();
      extensionRW.set(buffer, offset, length);
      int newLimit = extensionRW.build().limit();
      int size$ = newLimit - limit();
      limit(dynamicOffsetExtensionLength);
      extensionLength(size$);
      limit(newLimit);
      lastFieldSet = INDEX_EXTENSION;
      return this;
    }

    private Builder payloadLength(long value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"payloadLength\"", value));
      }
      if (value > 0xFFFFFFFFL) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"payloadLength\"", value));
      }
      int newLimit = limit() + FIELD_SIZE_PAYLOAD_LENGTH;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), (int)(value & 0xFFFF_FFFFL));
      dynamicOffsetPayloadLength = limit();
      limit(newLimit);
      return this;
    }

    private OctetsFW.Builder payload() {
      payloadLength(DEFAULT_PAYLOAD_LENGTH);
      assert lastFieldSet == INDEX_PAYLOAD - 1;
      return payloadRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder payload(OctetsFW value) {
      int size$;
      int newLimit;
      OctetsFW.Builder payloadRW = payload();
      if (value == null) {
        throw new IllegalArgumentException("value cannot be null for field \"payload\" that does not default to null");
      }
      payloadRW.set(value);
      newLimit = payloadRW.build().limit();
      size$ = newLimit - limit();
      limit(dynamicOffsetPayloadLength);
      payloadLength(size$);
      limit(newLimit);
      lastFieldSet = INDEX_PAYLOAD;
      return this;
    }

    public Builder payload(Consumer<OctetsFW.Builder> mutator) {
      OctetsFW.Builder payloadRW = payload();
      mutator.accept(payloadRW);
      int newLimit = payloadRW.build().limit();
      int size$ = newLimit - limit();
      limit(dynamicOffsetPayloadLength);
      payloadLength(size$);
      limit(newLimit);
      lastFieldSet = INDEX_PAYLOAD;
      return this;
    }

    public Builder payload(DirectBuffer buffer, int offset, int length) {
      OctetsFW.Builder payloadRW = payload();
      payloadRW.set(buffer, offset, length);
      int newLimit = payloadRW.build().limit();
      int size$ = newLimit - limit();
      limit(dynamicOffsetPayloadLength);
      payloadLength(size$);
      limit(newLimit);
      lastFieldSet = INDEX_PAYLOAD;
      return this;
    }

    @Override
    public Builder wrap(MutableDirectBuffer buffer, int offset, int maxLimit) {
      super.wrap(buffer, offset, maxLimit);
      dynamicOffsetExtensionLength = -1;
      dynamicOffsetPayloadLength = -1;
      lastFieldSet = -1;
      limit(offset);
      return this;
    }

    @Override
    public Builder wrap(ArrayFW.Builder<?, ?, ?> array) {
      super.wrap(array);
      dynamicOffsetExtensionLength = -1;
      dynamicOffsetPayloadLength = -1;
      lastFieldSet = -1;
      return this;
    }

    @Override
    public Builder rewrap() {
      super.rewrap();
      return this;
    }

    @Override
    public Builder set(MqttSubscribeMessageFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public MqttSubscribeMessageFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
