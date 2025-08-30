// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.rebalance;

import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Array32FW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.String16FW;
import java.nio.charset.StandardCharsets;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class MemberAssignmentFW extends Flyweight {
  public static final int FIELD_OFFSET_MEMBER_ID = 0;

  public static final int FIELD_OFFSET_ASSIGNMENTS = 0;

  private final String16FW memberIdRO = new String16FW();

  private final Array32FW<TopicAssignmentFW> assignmentsRO = new Array32FW<TopicAssignmentFW>(new TopicAssignmentFW());

  public String16FW memberId() {
    return memberIdRO;
  }

  public Array32FW<TopicAssignmentFW> assignments() {
    return assignmentsRO;
  }

  @Override
  public MemberAssignmentFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    memberIdRO.wrap(buffer, offset + FIELD_OFFSET_MEMBER_ID, maxLimit);
    assignmentsRO.wrap(buffer, memberIdRO.limit() + FIELD_OFFSET_ASSIGNMENTS, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public MemberAssignmentFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == memberIdRO.tryWrap(buffer, offset + FIELD_OFFSET_MEMBER_ID, maxLimit)) {
      return null;
    }
    if (null == assignmentsRO.tryWrap(buffer, memberIdRO.limit() + FIELD_OFFSET_ASSIGNMENTS, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return assignmentsRO.limit();
  }

  @Override
  public String toString() {
    return String.format("MEMBER_ASSIGNMENT [memberId=%s, assignments=%s]", memberIdRO.asString(), assignments());
  }

  public static final class Builder extends Flyweight.Builder<MemberAssignmentFW> {
    private static final int INDEX_MEMBER_ID = 0;

    private static final int INDEX_ASSIGNMENTS = 1;

    private static final int FIELD_COUNT = 2;

    private final String16FW.Builder memberIdRW = new String16FW.Builder();

    private final Array32FW.Builder<TopicAssignmentFW.Builder, TopicAssignmentFW> assignmentsRW = new Array32FW.Builder<TopicAssignmentFW.Builder, TopicAssignmentFW>(new TopicAssignmentFW.Builder(), new TopicAssignmentFW());

    private int lastFieldSet = -1;

    public Builder() {
      super(new MemberAssignmentFW());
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

    public Builder assignments(
        Consumer<Array32FW.Builder<TopicAssignmentFW.Builder, TopicAssignmentFW>> mutator) {
      assert lastFieldSet == INDEX_ASSIGNMENTS - 1;
      Array32FW.Builder<TopicAssignmentFW.Builder, TopicAssignmentFW> assignmentsRW = this.assignmentsRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(assignmentsRW);
      limit(assignmentsRW.build().limit());
      lastFieldSet = INDEX_ASSIGNMENTS;
      return this;
    }

    public Builder assignments(Array32FW<TopicAssignmentFW> field) {
      assert lastFieldSet == INDEX_ASSIGNMENTS - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_ASSIGNMENTS;
      return this;
    }

    public Builder assignmentsItem(Consumer<TopicAssignmentFW.Builder> mutator) {
      assert lastFieldSet >= INDEX_ASSIGNMENTS - 1;
      if (lastFieldSet < INDEX_ASSIGNMENTS) {
        assignmentsRW.wrap(buffer(), limit(), maxLimit());
      }
      assignmentsRW.item(mutator);
      limit(assignmentsRW.build().limit());
      lastFieldSet = INDEX_ASSIGNMENTS;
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
    public Builder set(MemberAssignmentFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public MemberAssignmentFW build() {
      if (lastFieldSet < INDEX_ASSIGNMENTS) {
        assignments(b -> { });
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
