// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.stream;

import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Array32FW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.String16FW;
import java.nio.charset.StandardCharsets;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class KafkaGroupFlushExFW extends Flyweight {
  public static final int FIELD_OFFSET_GENERATION_ID = 0;

  private static final int FIELD_SIZE_GENERATION_ID = 4;

  public static final int FIELD_OFFSET_LEADER_ID = FIELD_OFFSET_GENERATION_ID + FIELD_SIZE_GENERATION_ID;

  public static final int FIELD_OFFSET_MEMBER_ID = 0;

  public static final int FIELD_OFFSET_MEMBERS = 0;

  private final String16FW leaderIdRO = new String16FW();

  private final String16FW memberIdRO = new String16FW();

  private final Array32FW<KafkaGroupMemberFW> membersRO = new Array32FW<KafkaGroupMemberFW>(new KafkaGroupMemberFW());

  public int generationId() {
    return buffer().getInt(offset() + FIELD_OFFSET_GENERATION_ID);
  }

  public String16FW leaderId() {
    return leaderIdRO;
  }

  public String16FW memberId() {
    return memberIdRO;
  }

  public Array32FW<KafkaGroupMemberFW> members() {
    return membersRO;
  }

  @Override
  public KafkaGroupFlushExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    leaderIdRO.wrap(buffer, offset + FIELD_OFFSET_LEADER_ID, maxLimit);
    memberIdRO.wrap(buffer, leaderIdRO.limit() + FIELD_OFFSET_MEMBER_ID, maxLimit);
    membersRO.wrap(buffer, memberIdRO.limit() + FIELD_OFFSET_MEMBERS, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public KafkaGroupFlushExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == leaderIdRO.tryWrap(buffer, offset + FIELD_OFFSET_LEADER_ID, maxLimit)) {
      return null;
    }
    if (null == memberIdRO.tryWrap(buffer, leaderIdRO.limit() + FIELD_OFFSET_MEMBER_ID, maxLimit)) {
      return null;
    }
    if (null == membersRO.tryWrap(buffer, memberIdRO.limit() + FIELD_OFFSET_MEMBERS, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return membersRO.limit();
  }

  @Override
  public String toString() {
    return String.format("KAFKA_GROUP_FLUSH_EX [generationId=%d, leaderId=%s, memberId=%s, members=%s]", generationId(), leaderIdRO.asString(), memberIdRO.asString(), members());
  }

  public static final class Builder extends Flyweight.Builder<KafkaGroupFlushExFW> {
    private static final int INDEX_GENERATION_ID = 0;

    public static final int DEFAULT_GENERATION_ID = -1;

    private static final int INDEX_LEADER_ID = 1;

    private static final int INDEX_MEMBER_ID = 2;

    private static final int INDEX_MEMBERS = 3;

    private static final int FIELD_COUNT = 4;

    private final String16FW.Builder leaderIdRW = new String16FW.Builder();

    private final String16FW.Builder memberIdRW = new String16FW.Builder();

    private final Array32FW.Builder<KafkaGroupMemberFW.Builder, KafkaGroupMemberFW> membersRW = new Array32FW.Builder<KafkaGroupMemberFW.Builder, KafkaGroupMemberFW>(new KafkaGroupMemberFW.Builder(), new KafkaGroupMemberFW());

    private int lastFieldSet = -1;

    public Builder() {
      super(new KafkaGroupFlushExFW());
    }

    public Builder generationId(int value) {
      assert lastFieldSet == INDEX_GENERATION_ID - 1;
      int newLimit = limit() + FIELD_SIZE_GENERATION_ID;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value);
      lastFieldSet = INDEX_GENERATION_ID;
      limit(newLimit);
      return this;
    }

    private String16FW.Builder leaderId() {
      if (lastFieldSet < INDEX_GENERATION_ID) {
        generationId(DEFAULT_GENERATION_ID);
      }
      assert lastFieldSet == INDEX_LEADER_ID - 1;
      return leaderIdRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder leaderId(String value) {
      String16FW.Builder leaderIdRW = leaderId();
      leaderIdRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_LEADER_ID;
      limit(leaderIdRW.build().limit());
      return this;
    }

    public Builder leaderId(String16FW value) {
      String16FW.Builder leaderIdRW = leaderId();
      leaderIdRW.set(value);
      lastFieldSet = INDEX_LEADER_ID;
      limit(leaderIdRW.build().limit());
      return this;
    }

    public Builder leaderId(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder leaderIdRW = leaderId();
      leaderIdRW.set(buffer, offset, length);
      lastFieldSet = INDEX_LEADER_ID;
      limit(leaderIdRW.build().limit());
      return this;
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

    public Builder members(
        Consumer<Array32FW.Builder<KafkaGroupMemberFW.Builder, KafkaGroupMemberFW>> mutator) {
      assert lastFieldSet == INDEX_MEMBERS - 1;
      Array32FW.Builder<KafkaGroupMemberFW.Builder, KafkaGroupMemberFW> membersRW = this.membersRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(membersRW);
      limit(membersRW.build().limit());
      lastFieldSet = INDEX_MEMBERS;
      return this;
    }

    public Builder members(Array32FW<KafkaGroupMemberFW> field) {
      assert lastFieldSet == INDEX_MEMBERS - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_MEMBERS;
      return this;
    }

    public Builder membersItem(Consumer<KafkaGroupMemberFW.Builder> mutator) {
      assert lastFieldSet >= INDEX_MEMBERS - 1;
      if (lastFieldSet < INDEX_MEMBERS) {
        membersRW.wrap(buffer(), limit(), maxLimit());
      }
      membersRW.item(mutator);
      limit(membersRW.build().limit());
      lastFieldSet = INDEX_MEMBERS;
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
    public Builder set(KafkaGroupFlushExFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public KafkaGroupFlushExFW build() {
      if (lastFieldSet < INDEX_MEMBERS) {
        members(b -> { });
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
