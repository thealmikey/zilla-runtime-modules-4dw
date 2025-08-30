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

public final class MemberMetadataFW extends Flyweight {
  public static final int FIELD_OFFSET_MEMBER_ID = 0;

  public static final int FIELD_OFFSET_GROUP_INSTANCE_ID = 0;

  public static final int FIELD_OFFSET_LENGTH = 0;

  private static final int FIELD_SIZE_LENGTH = 4;

  public static final int FIELD_OFFSET_METADATA = FIELD_OFFSET_LENGTH + FIELD_SIZE_LENGTH;

  private final String16FW memberIdRO = new String16FW(ByteOrder.BIG_ENDIAN);

  private String16FW groupInstanceIdRO = new String16FW(ByteOrder.BIG_ENDIAN);

  private final OctetsFW metadataRO = new OctetsFW();

  public String16FW memberId() {
    return memberIdRO;
  }

  public String16FW groupInstanceId() {
    return groupInstanceIdRO;
  }

  public long length() {
    return (long)(buffer().getInt(groupInstanceIdRO.limit() + FIELD_OFFSET_LENGTH, ByteOrder.BIG_ENDIAN) & 0xFFFF_FFFFL);
  }

  public OctetsFW metadata() {
    return metadataRO;
  }

  @Override
  public MemberMetadataFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    memberIdRO.wrap(buffer, offset + FIELD_OFFSET_MEMBER_ID, maxLimit);
    groupInstanceIdRO.wrap(buffer, memberIdRO.limit() + FIELD_OFFSET_GROUP_INSTANCE_ID, maxLimit);
    metadataRO.wrap(buffer, groupInstanceIdRO.limit() + FIELD_OFFSET_METADATA, groupInstanceIdRO.limit() + FIELD_OFFSET_METADATA + (int) length());
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public MemberMetadataFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == memberIdRO.tryWrap(buffer, offset + FIELD_OFFSET_MEMBER_ID, maxLimit)) {
      return null;
    }
    if (null == groupInstanceIdRO.tryWrap(buffer, memberIdRO.limit() + FIELD_OFFSET_GROUP_INSTANCE_ID, maxLimit)) {
      return null;
    }
    int limit;
    limit = groupInstanceIdRO.limit() + FIELD_OFFSET_METADATA + (int) length();
    if (limit > maxLimit || null == metadataRO.tryWrap(buffer, groupInstanceIdRO.limit() + FIELD_OFFSET_METADATA, limit)) {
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
    return String.format("MEMBER_METADATA [memberId=%s, groupInstanceId=%s, length=%d, metadata=%s]", memberIdRO.asString(), groupInstanceIdRO.asString(), length(), metadata());
  }

  public static final class Builder extends Flyweight.Builder<MemberMetadataFW> {
    private static final int INDEX_MEMBER_ID = 0;

    private static final int INDEX_GROUP_INSTANCE_ID = 1;

    public static final String DEFAULT_GROUP_INSTANCE_ID = null;

    public static final long DEFAULT_LENGTH = 0;

    private static final int INDEX_METADATA = 2;

    private static final int FIELD_COUNT = 3;

    private final String16FW.Builder memberIdRW = new String16FW.Builder(ByteOrder.BIG_ENDIAN);

    private final String16FW.Builder groupInstanceIdRW = new String16FW.Builder(ByteOrder.BIG_ENDIAN);

    private int dynamicOffsetLength;

    private final OctetsFW.Builder metadataRW = new OctetsFW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new MemberMetadataFW());
    }

    private String16FW.Builder memberId() {
      assert lastFieldSet == INDEX_MEMBER_ID - 1;
      return memberIdRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder memberId(String value) {
      String16FW.Builder memberIdRW = memberId();
      memberIdRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_MEMBER_ID;
      limit(memberIdRW.build().limit());
      return this;
    }

    public Builder memberId(String16FW value) {
      String16FW.Builder memberIdRW = memberId();
      memberIdRW.set(value);
      lastFieldSet = INDEX_MEMBER_ID;
      limit(memberIdRW.build().limit());
      return this;
    }

    public Builder memberId(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder memberIdRW = memberId();
      memberIdRW.set(buffer, offset, length);
      lastFieldSet = INDEX_MEMBER_ID;
      limit(memberIdRW.build().limit());
      return this;
    }

    private String16FW.Builder groupInstanceId() {
      assert lastFieldSet == INDEX_GROUP_INSTANCE_ID - 1;
      return groupInstanceIdRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder groupInstanceId(String value) {
      String16FW.Builder groupInstanceIdRW = groupInstanceId();
      groupInstanceIdRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_GROUP_INSTANCE_ID;
      limit(groupInstanceIdRW.build().limit());
      return this;
    }

    public Builder groupInstanceId(String16FW value) {
      String16FW.Builder groupInstanceIdRW = groupInstanceId();
      groupInstanceIdRW.set(value);
      lastFieldSet = INDEX_GROUP_INSTANCE_ID;
      limit(groupInstanceIdRW.build().limit());
      return this;
    }

    public Builder groupInstanceId(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder groupInstanceIdRW = groupInstanceId();
      groupInstanceIdRW.set(buffer, offset, length);
      lastFieldSet = INDEX_GROUP_INSTANCE_ID;
      limit(groupInstanceIdRW.build().limit());
      return this;
    }

    private Builder length(long value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"length\"", value));
      }
      if (value > 0xFFFFFFFFL) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"length\"", value));
      }
      if (lastFieldSet < INDEX_GROUP_INSTANCE_ID) {
        groupInstanceId((String) null);
      }
      int newLimit = limit() + FIELD_SIZE_LENGTH;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), (int)(value & 0xFFFF_FFFFL), ByteOrder.BIG_ENDIAN);
      dynamicOffsetLength = limit();
      limit(newLimit);
      return this;
    }

    private OctetsFW.Builder metadata() {
      length(DEFAULT_LENGTH);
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
      limit(dynamicOffsetLength);
      length(size$);
      limit(newLimit);
      lastFieldSet = INDEX_METADATA;
      return this;
    }

    public Builder metadata(Consumer<OctetsFW.Builder> mutator) {
      OctetsFW.Builder metadataRW = metadata();
      mutator.accept(metadataRW);
      int newLimit = metadataRW.build().limit();
      int size$ = newLimit - limit();
      limit(dynamicOffsetLength);
      length(size$);
      limit(newLimit);
      lastFieldSet = INDEX_METADATA;
      return this;
    }

    public Builder metadata(DirectBuffer buffer, int offset, int length) {
      OctetsFW.Builder metadataRW = metadata();
      metadataRW.set(buffer, offset, length);
      int newLimit = metadataRW.build().limit();
      int size$ = newLimit - limit();
      limit(dynamicOffsetLength);
      length(size$);
      limit(newLimit);
      lastFieldSet = INDEX_METADATA;
      return this;
    }

    @Override
    public Builder wrap(MutableDirectBuffer buffer, int offset, int maxLimit) {
      super.wrap(buffer, offset, maxLimit);
      dynamicOffsetLength = -1;
      lastFieldSet = -1;
      limit(offset);
      return this;
    }

    @Override
    public Builder wrap(ArrayFW.Builder<?, ?, ?> array) {
      super.wrap(array);
      dynamicOffsetLength = -1;
      lastFieldSet = -1;
      return this;
    }

    @Override
    public Builder rewrap() {
      super.rewrap();
      return this;
    }

    @Override
    public Builder set(MemberMetadataFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public MemberMetadataFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
