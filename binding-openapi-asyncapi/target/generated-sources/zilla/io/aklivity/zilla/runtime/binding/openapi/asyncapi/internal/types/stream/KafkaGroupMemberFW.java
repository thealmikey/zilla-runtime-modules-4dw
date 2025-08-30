// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.stream;

import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.OctetsFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.String16FW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Varint32FW;
import java.nio.charset.StandardCharsets;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class KafkaGroupMemberFW extends Flyweight {
  public static final int FIELD_OFFSET_ID = 0;

  public static final int FIELD_OFFSET_METADATA_LEN = 0;

  public static final int FIELD_OFFSET_METADATA = 0;

  private final String16FW idRO = new String16FW();

  private final Varint32FW metadataLenRO = new Varint32FW();

  private OctetsFW metadataRO = new OctetsFW();

  public String16FW id() {
    return idRO;
  }

  public int metadataLen() {
    return metadataLenRO.value();
  }

  public OctetsFW metadata() {
    return metadataLen() == -1 ? null : metadataRO;
  }

  @Override
  public KafkaGroupMemberFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    idRO.wrap(buffer, offset + FIELD_OFFSET_ID, maxLimit);
    metadataLenRO.wrap(buffer, idRO.limit() + FIELD_OFFSET_METADATA_LEN, maxLimit);
    metadataRO.wrap(buffer, metadataLenRO.limit() + FIELD_OFFSET_METADATA, metadataLenRO.limit() + FIELD_OFFSET_METADATA + ((int) metadataLen() == -1 ? 0 : (int) metadataLen()));
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public KafkaGroupMemberFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == idRO.tryWrap(buffer, offset + FIELD_OFFSET_ID, maxLimit)) {
      return null;
    }
    if (null == metadataLenRO.tryWrap(buffer, idRO.limit() + FIELD_OFFSET_METADATA_LEN, maxLimit)) {
      return null;
    }
    int limit;
    limit = metadataLenRO.limit() + FIELD_OFFSET_METADATA + ((int) metadataLen() == -1 ? 0 : (int) metadataLen()) ;
    if (limit > maxLimit || null == metadataRO.tryWrap(buffer, metadataLenRO.limit() + FIELD_OFFSET_METADATA, limit)) {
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
    return String.format("KAFKA_GROUP_MEMBER [id=%s, metadataLen=%s, metadata=%s]", idRO.asString(), metadataLen(), metadata());
  }

  public static final class Builder extends Flyweight.Builder<KafkaGroupMemberFW> {
    private static final int INDEX_ID = 0;

    private static final int INDEX_METADATA_LEN = 1;

    public static final int DEFAULT_METADATA_LEN = 0;

    private static final int INDEX_METADATA = 2;

    private static final int FIELD_COUNT = 3;

    private final String16FW.Builder idRW = new String16FW.Builder();

    private int dynamicValueMetadataLen;

    private final Varint32FW.Builder metadataLenRW = new Varint32FW.Builder();

    private final OctetsFW.Builder metadataRW = new OctetsFW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new KafkaGroupMemberFW());
    }

    private String16FW.Builder id() {
      assert lastFieldSet == INDEX_ID - 1;
      return idRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder id(String value) {
      String16FW.Builder idRW = id();
      idRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_ID;
      limit(idRW.build().limit());
      return this;
    }

    public Builder id(String16FW value) {
      String16FW.Builder idRW = id();
      idRW.set(value);
      lastFieldSet = INDEX_ID;
      limit(idRW.build().limit());
      return this;
    }

    public Builder id(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder idRW = id();
      idRW.set(buffer, offset, length);
      lastFieldSet = INDEX_ID;
      limit(idRW.build().limit());
      return this;
    }

    public Builder metadataLen(int value) {
      assert lastFieldSet == INDEX_METADATA_LEN - 1;
      Varint32FW.Builder metadataLenRW = this.metadataLenRW.wrap(buffer(), limit(), maxLimit());
      metadataLenRW.set(value);
      dynamicValueMetadataLen = value;
      limit(metadataLenRW.build().limit());
      lastFieldSet = INDEX_METADATA_LEN;
      return this;
    }

    public Builder metadataLen(Varint32FW field) {
      assert lastFieldSet == INDEX_METADATA_LEN - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_METADATA_LEN;
      return this;
    }

    private OctetsFW.Builder metadata() {
      if (lastFieldSet < INDEX_METADATA_LEN) {
        metadataLen(DEFAULT_METADATA_LEN);
      }
      assert lastFieldSet == INDEX_METADATA - 1;
      return metadataRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder metadata(OctetsFW value) {
      int size$;
      int newLimit;
      OctetsFW.Builder metadataRW = metadata();
      if (value == null) {
        size$ = -1;
        newLimit = limit();
      } else {
        metadataRW.set(value);
        newLimit = metadataRW.build().limit();
        size$ = newLimit - limit();
      }
      if (size$ != dynamicValueMetadataLen) {
        throw new IllegalStateException(String.format("%d bytes have been set for field \"metadata\", does not match value %d set in %s", size$, dynamicValueMetadataLen, "metadataLen"));
      }
      limit(newLimit);
      lastFieldSet = INDEX_METADATA;
      return this;
    }

    public Builder metadata(Consumer<OctetsFW.Builder> mutator) {
      OctetsFW.Builder metadataRW = metadata();
      mutator.accept(metadataRW);
      int newLimit = metadataRW.build().limit();
      int size$ = newLimit - limit();
      if (size$ != dynamicValueMetadataLen) {
        throw new IllegalStateException(String.format("%d bytes have been set for field \"metadata\", does not match value %d set in %s", size$, dynamicValueMetadataLen, "metadataLen"));
      }
      limit(newLimit);
      lastFieldSet = INDEX_METADATA;
      return this;
    }

    public Builder metadata(DirectBuffer buffer, int offset, int length) {
      OctetsFW.Builder metadataRW = metadata();
      metadataRW.set(buffer, offset, length);
      int newLimit = metadataRW.build().limit();
      int size$ = newLimit - limit();
      if (size$ != dynamicValueMetadataLen) {
        throw new IllegalStateException(String.format("%d bytes have been set for field \"metadata\", does not match value %d set in %s", size$, dynamicValueMetadataLen, "metadataLen"));
      }
      limit(newLimit);
      lastFieldSet = INDEX_METADATA;
      return this;
    }

    @Override
    public Builder wrap(MutableDirectBuffer buffer, int offset, int maxLimit) {
      super.wrap(buffer, offset, maxLimit);
      lastFieldSet = -1;
      limit(offset);
      return this;
    }

    @Override
    public Builder wrap(ArrayFW.Builder<?, ?, ?> array) {
      super.wrap(array);
      lastFieldSet = -1;
      return this;
    }

    @Override
    public Builder rewrap() {
      super.rewrap();
      return this;
    }

    @Override
    public Builder set(KafkaGroupMemberFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public KafkaGroupMemberFW build() {
      if (lastFieldSet < INDEX_METADATA) {
        metadataLen(-1);
        lastFieldSet = INDEX_METADATA;
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
