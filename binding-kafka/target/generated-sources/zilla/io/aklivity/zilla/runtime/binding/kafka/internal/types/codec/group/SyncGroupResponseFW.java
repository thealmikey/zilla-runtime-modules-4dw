// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.codec.group;

import io.aklivity.zilla.runtime.binding.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.OctetsFW;
import java.nio.ByteOrder;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class SyncGroupResponseFW extends Flyweight {
  public static final int FIELD_OFFSET_CORRELATION_ID = 0;

  private static final int FIELD_SIZE_CORRELATION_ID = 4;

  public static final int FIELD_OFFSET_THROTTLE_TIME_MILLIS = FIELD_OFFSET_CORRELATION_ID + FIELD_SIZE_CORRELATION_ID;

  private static final int FIELD_SIZE_THROTTLE_TIME_MILLIS = 4;

  public static final int FIELD_OFFSET_ERROR_CODE = FIELD_OFFSET_THROTTLE_TIME_MILLIS + FIELD_SIZE_THROTTLE_TIME_MILLIS;

  private static final int FIELD_SIZE_ERROR_CODE = 2;

  public static final int FIELD_OFFSET_ASSIGNMENT_LENGTH = FIELD_OFFSET_ERROR_CODE + FIELD_SIZE_ERROR_CODE;

  private static final int FIELD_SIZE_ASSIGNMENT_LENGTH = 4;

  public static final int FIELD_OFFSET_ASSIGNMENT = FIELD_OFFSET_ASSIGNMENT_LENGTH + FIELD_SIZE_ASSIGNMENT_LENGTH;

  private final OctetsFW assignmentRO = new OctetsFW();

  public int correlationId() {
    return buffer().getInt(offset() + FIELD_OFFSET_CORRELATION_ID, ByteOrder.BIG_ENDIAN);
  }

  public int throttleTimeMillis() {
    return buffer().getInt(offset() + FIELD_OFFSET_THROTTLE_TIME_MILLIS, ByteOrder.BIG_ENDIAN);
  }

  public short errorCode() {
    return buffer().getShort(offset() + FIELD_OFFSET_ERROR_CODE, ByteOrder.BIG_ENDIAN);
  }

  public long assignmentLength() {
    return (long)(buffer().getInt(offset() + FIELD_OFFSET_ASSIGNMENT_LENGTH, ByteOrder.BIG_ENDIAN) & 0xFFFF_FFFFL);
  }

  public OctetsFW assignment() {
    return assignmentRO;
  }

  @Override
  public SyncGroupResponseFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    assignmentRO.wrap(buffer, offset + FIELD_OFFSET_ASSIGNMENT, offset + FIELD_OFFSET_ASSIGNMENT + (int) assignmentLength());
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public SyncGroupResponseFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    int limit;
    limit = offset + FIELD_OFFSET_ASSIGNMENT + (int) assignmentLength();
    if (limit > maxLimit || null == assignmentRO.tryWrap(buffer, offset + FIELD_OFFSET_ASSIGNMENT, limit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return assignmentRO.limit();
  }

  @Override
  public String toString() {
    return String.format("SYNC_GROUP_RESPONSE [correlationId=%d, throttleTimeMillis=%d, errorCode=%d, assignmentLength=%d, assignment=%s]", correlationId(), throttleTimeMillis(), errorCode(), assignmentLength(), assignment());
  }

  public static final class Builder extends Flyweight.Builder<SyncGroupResponseFW> {
    private static final int INDEX_CORRELATION_ID = 0;

    private static final int INDEX_THROTTLE_TIME_MILLIS = 1;

    private static final int INDEX_ERROR_CODE = 2;

    public static final long DEFAULT_ASSIGNMENT_LENGTH = 0;

    private static final int INDEX_ASSIGNMENT = 3;

    private static final int FIELD_COUNT = 4;

    private int dynamicOffsetAssignmentLength;

    private final OctetsFW.Builder assignmentRW = new OctetsFW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new SyncGroupResponseFW());
    }

    public Builder correlationId(int value) {
      assert lastFieldSet == INDEX_CORRELATION_ID - 1;
      int newLimit = limit() + FIELD_SIZE_CORRELATION_ID;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_CORRELATION_ID;
      limit(newLimit);
      return this;
    }

    public Builder throttleTimeMillis(int value) {
      assert lastFieldSet == INDEX_THROTTLE_TIME_MILLIS - 1;
      int newLimit = limit() + FIELD_SIZE_THROTTLE_TIME_MILLIS;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_THROTTLE_TIME_MILLIS;
      limit(newLimit);
      return this;
    }

    public Builder errorCode(short value) {
      assert lastFieldSet == INDEX_ERROR_CODE - 1;
      int newLimit = limit() + FIELD_SIZE_ERROR_CODE;
      checkLimit(newLimit, maxLimit());
      buffer().putShort(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_ERROR_CODE;
      limit(newLimit);
      return this;
    }

    private Builder assignmentLength(long value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"assignmentLength\"", value));
      }
      if (value > 0xFFFFFFFFL) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"assignmentLength\"", value));
      }
      int newLimit = limit() + FIELD_SIZE_ASSIGNMENT_LENGTH;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), (int)(value & 0xFFFF_FFFFL), ByteOrder.BIG_ENDIAN);
      dynamicOffsetAssignmentLength = limit();
      limit(newLimit);
      return this;
    }

    private OctetsFW.Builder assignment() {
      assignmentLength(DEFAULT_ASSIGNMENT_LENGTH);
      assert lastFieldSet == INDEX_ASSIGNMENT - 1;
      return assignmentRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder assignment(OctetsFW value) {
      int size$;
      int newLimit;
      OctetsFW.Builder assignmentRW = assignment();
      if (value == null) {
        throw new IllegalArgumentException("value cannot be null for field \"assignment\" that does not default to null");
      }
      assignmentRW.set(value);
      newLimit = assignmentRW.build().limit();
      size$ = newLimit - limit();
      limit(dynamicOffsetAssignmentLength);
      assignmentLength(size$);
      limit(newLimit);
      lastFieldSet = INDEX_ASSIGNMENT;
      return this;
    }

    public Builder assignment(Consumer<OctetsFW.Builder> mutator) {
      OctetsFW.Builder assignmentRW = assignment();
      mutator.accept(assignmentRW);
      int newLimit = assignmentRW.build().limit();
      int size$ = newLimit - limit();
      limit(dynamicOffsetAssignmentLength);
      assignmentLength(size$);
      limit(newLimit);
      lastFieldSet = INDEX_ASSIGNMENT;
      return this;
    }

    public Builder assignment(DirectBuffer buffer, int offset, int length) {
      OctetsFW.Builder assignmentRW = assignment();
      assignmentRW.set(buffer, offset, length);
      int newLimit = assignmentRW.build().limit();
      int size$ = newLimit - limit();
      limit(dynamicOffsetAssignmentLength);
      assignmentLength(size$);
      limit(newLimit);
      lastFieldSet = INDEX_ASSIGNMENT;
      return this;
    }

    @Override
    public Builder wrap(MutableDirectBuffer buffer, int offset, int maxLimit) {
      super.wrap(buffer, offset, maxLimit);
      dynamicOffsetAssignmentLength = -1;
      lastFieldSet = -1;
      limit(offset);
      return this;
    }

    @Override
    public Builder wrap(ArrayFW.Builder<?, ?, ?> array) {
      super.wrap(array);
      dynamicOffsetAssignmentLength = -1;
      lastFieldSet = -1;
      return this;
    }

    @Override
    public Builder rewrap() {
      super.rewrap();
      return this;
    }

    @Override
    public Builder set(SyncGroupResponseFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public SyncGroupResponseFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
