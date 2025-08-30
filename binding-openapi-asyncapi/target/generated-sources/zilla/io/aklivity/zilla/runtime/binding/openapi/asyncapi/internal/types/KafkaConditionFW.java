// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types;

import java.util.function.Consumer;
import org.agrona.BitUtil;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class KafkaConditionFW extends Flyweight {
  private static final int FIELD_SIZE_KIND = BitUtil.SIZE_OF_BYTE;

  private static final int FIELD_OFFSET_KIND = 0;

  public static final int KIND_KEY = 0;

  public static final int FIELD_OFFSET_KEY = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  public static final int KIND_HEADER = 1;

  public static final int FIELD_OFFSET_HEADER = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  public static final int KIND_NOT = 2;

  public static final int FIELD_OFFSET_NOT = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  public static final int KIND_HEADERS = 3;

  public static final int FIELD_OFFSET_HEADERS = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  private KafkaKeyFW keyRO;

  private KafkaHeaderFW headerRO;

  private KafkaNotFW notRO;

  private KafkaHeadersFW headersRO;

  public int kind() {
    return buffer().getByte(offset() + FIELD_OFFSET_KIND) & 0xFF;
  }

  public KafkaKeyFW key() {
    if (keyRO == null) {
      keyRO = new KafkaKeyFW();
    }
    return keyRO;
  }

  public KafkaHeaderFW header() {
    if (headerRO == null) {
      headerRO = new KafkaHeaderFW();
    }
    return headerRO;
  }

  public KafkaNotFW not() {
    if (notRO == null) {
      notRO = new KafkaNotFW();
    }
    return notRO;
  }

  public KafkaHeadersFW headers() {
    if (headersRO == null) {
      headersRO = new KafkaHeadersFW();
    }
    return headersRO;
  }

  @Override
  public KafkaConditionFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (super.tryWrap(buffer, offset, maxLimit) == null) {
      return null;
    }
    switch (kind()) {
      case KIND_KEY: {
        if (key().tryWrap(buffer, offset + FIELD_OFFSET_KEY, maxLimit) == null) {
          return null;
        }
        break;
      }
      case KIND_HEADER: {
        if (header().tryWrap(buffer, offset + FIELD_OFFSET_HEADER, maxLimit) == null) {
          return null;
        }
        break;
      }
      case KIND_NOT: {
        if (not().tryWrap(buffer, offset + FIELD_OFFSET_NOT, maxLimit) == null) {
          return null;
        }
        break;
      }
      case KIND_HEADERS: {
        if (headers().tryWrap(buffer, offset + FIELD_OFFSET_HEADERS, maxLimit) == null) {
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
  public KafkaConditionFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    switch (kind()) {
      case KIND_KEY: {
        key().wrap(buffer, offset + FIELD_OFFSET_KEY, maxLimit);
        break;
      }
      case KIND_HEADER: {
        header().wrap(buffer, offset + FIELD_OFFSET_HEADER, maxLimit);
        break;
      }
      case KIND_NOT: {
        not().wrap(buffer, offset + FIELD_OFFSET_NOT, maxLimit);
        break;
      }
      case KIND_HEADERS: {
        headers().wrap(buffer, offset + FIELD_OFFSET_HEADERS, maxLimit);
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
      case KIND_KEY: {
        return key().limit();
      }
      case KIND_HEADER: {
        return header().limit();
      }
      case KIND_NOT: {
        return not().limit();
      }
      case KIND_HEADERS: {
        return headers().limit();
      }
      default: {
        return offset();
      }
    }
  }

  @Override
  public String toString() {
    switch (kind()) {
      case KIND_KEY: {
        return String.format("KAFKA_CONDITION [key=%s]", key());
      }
      case KIND_HEADER: {
        return String.format("KAFKA_CONDITION [header=%s]", header());
      }
      case KIND_NOT: {
        return String.format("KAFKA_CONDITION [not=%s]", not());
      }
      case KIND_HEADERS: {
        return String.format("KAFKA_CONDITION [headers=%s]", headers());
      }
      default: {
        return String.format("KAFKA_CONDITION [unknown]");
      }
    }
  }

  public static final class Builder extends Flyweight.Builder<KafkaConditionFW> {
    private KafkaKeyFW.Builder keyRW;

    private KafkaHeaderFW.Builder headerRW;

    private KafkaNotFW.Builder notRW;

    private KafkaHeadersFW.Builder headersRW;

    public Builder() {
      super(new KafkaConditionFW());
    }

    public Builder kind(int value) {
      buffer().putByte(offset() + FIELD_OFFSET_KIND, (byte)(value & 0xFF));
      return this;
    }

    private KafkaKeyFW.Builder key() {
      int newLimit = maxLimit();
      checkLimit(newLimit, maxLimit());
      if (keyRW == null) {
        keyRW = new KafkaKeyFW.Builder();
      }
      return keyRW.wrap(buffer(), offset() + FIELD_OFFSET_KEY, newLimit);
    }

    public Builder key(Consumer<KafkaKeyFW.Builder> mutator) {
      kind(KIND_KEY);
      KafkaKeyFW.Builder key = key();
      mutator.accept(key);
      limit(key.build().limit());
      return this;
    }

    public Builder key(KafkaKeyFW field) {
      kind(KIND_KEY);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    private KafkaHeaderFW.Builder header() {
      int newLimit = maxLimit();
      checkLimit(newLimit, maxLimit());
      if (headerRW == null) {
        headerRW = new KafkaHeaderFW.Builder();
      }
      return headerRW.wrap(buffer(), offset() + FIELD_OFFSET_HEADER, newLimit);
    }

    public Builder header(Consumer<KafkaHeaderFW.Builder> mutator) {
      kind(KIND_HEADER);
      KafkaHeaderFW.Builder header = header();
      mutator.accept(header);
      limit(header.build().limit());
      return this;
    }

    public Builder header(KafkaHeaderFW field) {
      kind(KIND_HEADER);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    private KafkaNotFW.Builder not() {
      int newLimit = maxLimit();
      checkLimit(newLimit, maxLimit());
      if (notRW == null) {
        notRW = new KafkaNotFW.Builder();
      }
      return notRW.wrap(buffer(), offset() + FIELD_OFFSET_NOT, newLimit);
    }

    public Builder not(Consumer<KafkaNotFW.Builder> mutator) {
      kind(KIND_NOT);
      KafkaNotFW.Builder not = not();
      mutator.accept(not);
      limit(not.build().limit());
      return this;
    }

    public Builder not(KafkaNotFW field) {
      kind(KIND_NOT);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    private KafkaHeadersFW.Builder headers() {
      int newLimit = maxLimit();
      checkLimit(newLimit, maxLimit());
      if (headersRW == null) {
        headersRW = new KafkaHeadersFW.Builder();
      }
      return headersRW.wrap(buffer(), offset() + FIELD_OFFSET_HEADERS, newLimit);
    }

    public Builder headers(Consumer<KafkaHeadersFW.Builder> mutator) {
      kind(KIND_HEADERS);
      KafkaHeadersFW.Builder headers = headers();
      mutator.accept(headers);
      limit(headers.build().limit());
      return this;
    }

    public Builder headers(KafkaHeadersFW field) {
      kind(KIND_HEADERS);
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
