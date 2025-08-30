// TODO: license
package io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types;

import java.util.function.Consumer;
import org.agrona.BitUtil;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class MqttSessionSignalFW extends Flyweight {
  private static final int FIELD_SIZE_KIND = BitUtil.SIZE_OF_BYTE;

  private static final int FIELD_OFFSET_KIND = 0;

  public static final int KIND_WILL = 0;

  public static final int FIELD_OFFSET_WILL = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  public static final int KIND_EXPIRY = 1;

  public static final int FIELD_OFFSET_EXPIRY = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  private MqttWillSignalFW willRO;

  private MqttExpirySignalFW expiryRO;

  public int kind() {
    return buffer().getByte(offset() + FIELD_OFFSET_KIND) & 0xFF;
  }

  public MqttWillSignalFW will() {
    if (willRO == null) {
      willRO = new MqttWillSignalFW();
    }
    return willRO;
  }

  public MqttExpirySignalFW expiry() {
    if (expiryRO == null) {
      expiryRO = new MqttExpirySignalFW();
    }
    return expiryRO;
  }

  @Override
  public MqttSessionSignalFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (super.tryWrap(buffer, offset, maxLimit) == null) {
      return null;
    }
    switch (kind()) {
      case KIND_WILL: {
        if (will().tryWrap(buffer, offset + FIELD_OFFSET_WILL, maxLimit) == null) {
          return null;
        }
        break;
      }
      case KIND_EXPIRY: {
        if (expiry().tryWrap(buffer, offset + FIELD_OFFSET_EXPIRY, maxLimit) == null) {
          return null;
        }
        break;
      }
      default: {
        break;
      }
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public MqttSessionSignalFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    switch (kind()) {
      case KIND_WILL: {
        will().wrap(buffer, offset + FIELD_OFFSET_WILL, maxLimit);
        break;
      }
      case KIND_EXPIRY: {
        expiry().wrap(buffer, offset + FIELD_OFFSET_EXPIRY, maxLimit);
        break;
      }
      default: {
        break;
      }
    }
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public int limit() {
    switch (kind()) {
      case KIND_WILL: {
        return will().limit();
      }
      case KIND_EXPIRY: {
        return expiry().limit();
      }
      default: {
        return offset();
      }
    }
  }

  @Override
  public String toString() {
    switch (kind()) {
      case KIND_WILL: {
        return String.format("MQTT_SESSION_SIGNAL [will=%s]", will());
      }
      case KIND_EXPIRY: {
        return String.format("MQTT_SESSION_SIGNAL [expiry=%s]", expiry());
      }
      default: {
        return String.format("MQTT_SESSION_SIGNAL [unknown]");
      }
    }
  }

  public static final class Builder extends Flyweight.Builder<MqttSessionSignalFW> {
    private MqttWillSignalFW.Builder willRW;

    private MqttExpirySignalFW.Builder expiryRW;

    public Builder() {
      super(new MqttSessionSignalFW());
    }

    public Builder kind(int value) {
      buffer().putByte(offset() + FIELD_OFFSET_KIND, (byte)(value & 0xFF));
      return this;
    }

    private MqttWillSignalFW.Builder will() {
      int newLimit = maxLimit();
      checkLimit(newLimit, maxLimit());
      if (willRW == null) {
        willRW = new MqttWillSignalFW.Builder();
      }
      return willRW.wrap(buffer(), offset() + FIELD_OFFSET_WILL, newLimit);
    }

    public Builder will(Consumer<MqttWillSignalFW.Builder> mutator) {
      kind(KIND_WILL);
      MqttWillSignalFW.Builder will = will();
      mutator.accept(will);
      limit(will.build().limit());
      return this;
    }

    public Builder will(MqttWillSignalFW field) {
      kind(KIND_WILL);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    private MqttExpirySignalFW.Builder expiry() {
      int newLimit = maxLimit();
      checkLimit(newLimit, maxLimit());
      if (expiryRW == null) {
        expiryRW = new MqttExpirySignalFW.Builder();
      }
      return expiryRW.wrap(buffer(), offset() + FIELD_OFFSET_EXPIRY, newLimit);
    }

    public Builder expiry(Consumer<MqttExpirySignalFW.Builder> mutator) {
      kind(KIND_EXPIRY);
      MqttExpirySignalFW.Builder expiry = expiry();
      mutator.accept(expiry);
      limit(expiry.build().limit());
      return this;
    }

    public Builder expiry(MqttExpirySignalFW field) {
      kind(KIND_EXPIRY);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    public Builder wrap(MutableDirectBuffer buffer, int offset, int maxLimit) {
      super.wrap(buffer, offset, maxLimit);
      return this;
    }
  }
}
