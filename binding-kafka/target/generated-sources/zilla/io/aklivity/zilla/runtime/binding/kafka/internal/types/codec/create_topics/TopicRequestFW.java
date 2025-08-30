// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.internal.types.codec.create_topics;

import io.aklivity.zilla.runtime.binding.kafka.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.kafka.internal.types.String16FW;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class TopicRequestFW extends Flyweight {
  public static final int FIELD_OFFSET_NAME = 0;

  public static final int FIELD_OFFSET_PARTITIONS = 0;

  private static final int FIELD_SIZE_PARTITIONS = 4;

  public static final int FIELD_OFFSET_REPLICAS = FIELD_OFFSET_PARTITIONS + FIELD_SIZE_PARTITIONS;

  private static final int FIELD_SIZE_REPLICAS = 2;

  public static final int FIELD_OFFSET_ASSIGNMENT_COUNT = FIELD_OFFSET_REPLICAS + FIELD_SIZE_REPLICAS;

  private static final int FIELD_SIZE_ASSIGNMENT_COUNT = 4;

  private final String16FW nameRO = new String16FW(ByteOrder.BIG_ENDIAN);

  public String16FW name() {
    return nameRO;
  }

  public int partitions() {
    return buffer().getInt(nameRO.limit() + FIELD_OFFSET_PARTITIONS, ByteOrder.BIG_ENDIAN);
  }

  public short replicas() {
    return buffer().getShort(nameRO.limit() + FIELD_OFFSET_REPLICAS, ByteOrder.BIG_ENDIAN);
  }

  public int assignmentCount() {
    return buffer().getInt(nameRO.limit() + FIELD_OFFSET_ASSIGNMENT_COUNT, ByteOrder.BIG_ENDIAN);
  }

  @Override
  public TopicRequestFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    nameRO.wrap(buffer, offset + FIELD_OFFSET_NAME, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public TopicRequestFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == nameRO.tryWrap(buffer, offset + FIELD_OFFSET_NAME, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return nameRO.limit() + FIELD_OFFSET_ASSIGNMENT_COUNT + FIELD_SIZE_ASSIGNMENT_COUNT;
  }

  @Override
  public String toString() {
    return String.format("TOPIC_REQUEST [name=%s, partitions=%d, replicas=%d, assignmentCount=%d]", nameRO.asString(), partitions(), replicas(), assignmentCount());
  }

  public static final class Builder extends Flyweight.Builder<TopicRequestFW> {
    private static final int INDEX_NAME = 0;

    private static final int INDEX_PARTITIONS = 1;

    private static final int INDEX_REPLICAS = 2;

    private static final int INDEX_ASSIGNMENT_COUNT = 3;

    private static final int FIELD_COUNT = 4;

    private final String16FW.Builder nameRW = new String16FW.Builder(ByteOrder.BIG_ENDIAN);

    private int lastFieldSet = -1;

    public Builder() {
      super(new TopicRequestFW());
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

    public Builder partitions(int value) {
      assert lastFieldSet == INDEX_PARTITIONS - 1;
      int newLimit = limit() + FIELD_SIZE_PARTITIONS;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_PARTITIONS;
      limit(newLimit);
      return this;
    }

    public Builder replicas(short value) {
      assert lastFieldSet == INDEX_REPLICAS - 1;
      int newLimit = limit() + FIELD_SIZE_REPLICAS;
      checkLimit(newLimit, maxLimit());
      buffer().putShort(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_REPLICAS;
      limit(newLimit);
      return this;
    }

    public Builder assignmentCount(int value) {
      assert lastFieldSet == INDEX_ASSIGNMENT_COUNT - 1;
      int newLimit = limit() + FIELD_SIZE_ASSIGNMENT_COUNT;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value, ByteOrder.BIG_ENDIAN);
      lastFieldSet = INDEX_ASSIGNMENT_COUNT;
      limit(newLimit);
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
    public Builder set(TopicRequestFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public TopicRequestFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
