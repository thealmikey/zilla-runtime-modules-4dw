// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.codec.group;

import io.aklivity.zilla.runtime.binding.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.OctetsFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.String16FW;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class ProtocolMetadataFW extends Flyweight {
  public static final int FIELD_OFFSET_NAME = 0;

  public static final int FIELD_OFFSET_METADATA_LENGTH = 0;

  private static final int FIELD_SIZE_METADATA_LENGTH = 4;

  public static final int FIELD_OFFSET_METADATA = FIELD_OFFSET_METADATA_LENGTH + FIELD_SIZE_METADATA_LENGTH;

  private final String16FW nameRO = new String16FW(ByteOrder.BIG_ENDIAN);

  private final OctetsFW metadataRO = new OctetsFW();

  public String16FW name() {
    return nameRO;
  }

  public long metadataLength() {
    return (long)(buffer().getInt(nameRO.limit() + FIELD_OFFSET_METADATA_LENGTH, ByteOrder.BIG_ENDIAN) & 0xFFFF_FFFFL);
  }

  public OctetsFW metadata() {
    return metadataRO;
  }

  @Override
  public ProtocolMetadataFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    nameRO.wrap(buffer, offset + FIELD_OFFSET_NAME, maxLimit);
    metadataRO.wrap(buffer, nameRO.limit() + FIELD_OFFSET_METADATA, nameRO.limit() + FIELD_OFFSET_METADATA + (int) metadataLength());
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public ProtocolMetadataFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == nameRO.tryWrap(buffer, offset + FIELD_OFFSET_NAME, maxLimit)) {
      return null;
    }
    int limit;
    limit = nameRO.limit() + FIELD_OFFSET_METADATA + (int) metadataLength();
    if (limit > maxLimit || null == metadataRO.tryWrap(buffer, nameRO.limit() + FIELD_OFFSET_METADATA, limit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return metadataRO.limit();
  }

  @Override
  public String toString() {
    return String.format("PROTOCOL_METADATA [name=%s, metadataLength=%d, metadata=%s]", nameRO.asString(), metadataLength(), metadata());
  }

  public static final class Builder extends Flyweight.Builder<ProtocolMetadataFW> {
    private static final int INDEX_NAME = 0;

    public static final long DEFAULT_METADATA_LENGTH = 0;

    private static final int INDEX_METADATA = 1;

    private static final int FIELD_COUNT = 2;

    private final String16FW.Builder nameRW = new String16FW.Builder(ByteOrder.BIG_ENDIAN);

    private int dynamicOffsetMetadataLength;

    private final OctetsFW.Builder metadataRW = new OctetsFW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new ProtocolMetadataFW());
    }

    private String16FW.Builder name() {
      assert lastFieldSet == INDEX_NAME - 1;
      return nameRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder name(String value) {
      String16FW.Builder nameRW = name();
      nameRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_NAME;
      limit(nameRW.build().limit());
      return this;
    }

    public Builder name(String16FW value) {
      String16FW.Builder nameRW = name();
      nameRW.set(value);
      lastFieldSet = INDEX_NAME;
      limit(nameRW.build().limit());
      return this;
    }

    public Builder name(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder nameRW = name();
      nameRW.set(buffer, offset, length);
      lastFieldSet = INDEX_NAME;
      limit(nameRW.build().limit());
      return this;
    }

    private Builder metadataLength(long value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"metadataLength\"", value));
      }
      if (value > 0xFFFFFFFFL) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"metadataLength\"", value));
      }
      int newLimit = limit() + FIELD_SIZE_METADATA_LENGTH;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), (int)(value & 0xFFFF_FFFFL), ByteOrder.BIG_ENDIAN);
      dynamicOffsetMetadataLength = limit();
      limit(newLimit);
      return this;
    }

    private OctetsFW.Builder metadata() {
      metadataLength(DEFAULT_METADATA_LENGTH);
      assert lastFieldSet == INDEX_METADATA - 1;
      return metadataRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder metadata(OctetsFW value) {
      int size$;
      int newLimit;
      OctetsFW.Builder metadataRW = metadata();
      if (value == null) {
        throw new IllegalArgumentException("value cannot be null for field \"metadata\" that does not default to null");
      }
      metadataRW.set(value);
      newLimit = metadataRW.build().limit();
      size$ = newLimit - limit();
      limit(dynamicOffsetMetadataLength);
      metadataLength(size$);
      limit(newLimit);
      lastFieldSet = INDEX_METADATA;
      return this;
    }

    public Builder metadata(Consumer<OctetsFW.Builder> mutator) {
      OctetsFW.Builder metadataRW = metadata();
      mutator.accept(metadataRW);
      int newLimit = metadataRW.build().limit();
      int size$ = newLimit - limit();
      limit(dynamicOffsetMetadataLength);
      metadataLength(size$);
      limit(newLimit);
      lastFieldSet = INDEX_METADATA;
      return this;
    }

    public Builder metadata(DirectBuffer buffer, int offset, int length) {
      OctetsFW.Builder metadataRW = metadata();
      metadataRW.set(buffer, offset, length);
      int newLimit = metadataRW.build().limit();
      int size$ = newLimit - limit();
      limit(dynamicOffsetMetadataLength);
      metadataLength(size$);
      limit(newLimit);
      lastFieldSet = INDEX_METADATA;
      return this;
    }

    @Override
    public Builder wrap(MutableDirectBuffer buffer, int offset, int maxLimit) {
      super.wrap(buffer, offset, maxLimit);
      dynamicOffsetMetadataLength = -1;
      lastFieldSet = -1;
      limit(offset);
      return this;
    }

    @Override
    public Builder wrap(ArrayFW.Builder<?, ?, ?> array) {
      super.wrap(array);
      dynamicOffsetMetadataLength = -1;
      lastFieldSet = -1;
      return this;
    }

    @Override
    public Builder rewrap() {
      super.rewrap();
      return this;
    }

    @Override
    public Builder set(ProtocolMetadataFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public ProtocolMetadataFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
