// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.stream;

import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.KafkaOffsetFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.String16FW;
import java.nio.charset.StandardCharsets;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class KafkaOffsetCommitDataExFW extends Flyweight {
  public static final int FIELD_OFFSET_TOPIC = 0;

  public static final int FIELD_OFFSET_PROGRESS = 0;

  public static final int FIELD_OFFSET_GENERATION_ID = 0;

  private static final int FIELD_SIZE_GENERATION_ID = 4;

  public static final int FIELD_OFFSET_LEADER_EPOCH = FIELD_OFFSET_GENERATION_ID + FIELD_SIZE_GENERATION_ID;

  private static final int FIELD_SIZE_LEADER_EPOCH = 4;

  private final String16FW topicRO = new String16FW();

  private final KafkaOffsetFW progressRO = new KafkaOffsetFW();

  public String16FW topic() {
    return topicRO;
  }

  public KafkaOffsetFW progress() {
    return progressRO;
  }

  public int generationId() {
    return buffer().getInt(progressRO.limit() + FIELD_OFFSET_GENERATION_ID);
  }

  public int leaderEpoch() {
    return buffer().getInt(progressRO.limit() + FIELD_OFFSET_LEADER_EPOCH);
  }

  @Override
  public KafkaOffsetCommitDataExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    topicRO.wrap(buffer, offset + FIELD_OFFSET_TOPIC, maxLimit);
    progressRO.wrap(buffer, topicRO.limit() + FIELD_OFFSET_PROGRESS, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public KafkaOffsetCommitDataExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == topicRO.tryWrap(buffer, offset + FIELD_OFFSET_TOPIC, maxLimit)) {
      return null;
    }
    if (null == progressRO.tryWrap(buffer, topicRO.limit() + FIELD_OFFSET_PROGRESS, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return progressRO.limit() + FIELD_OFFSET_LEADER_EPOCH + FIELD_SIZE_LEADER_EPOCH;
  }

  @Override
  public String toString() {
    return String.format("KAFKA_OFFSET_COMMIT_DATA_EX [topic=%s, progress=%s, generationId=%d, leaderEpoch=%d]", topicRO.asString(), progress(), generationId(), leaderEpoch());
  }

  public static final class Builder extends Flyweight.Builder<KafkaOffsetCommitDataExFW> {
    private static final int INDEX_TOPIC = 0;

    private static final int INDEX_PROGRESS = 1;

    private static final int INDEX_GENERATION_ID = 2;

    private static final int INDEX_LEADER_EPOCH = 3;

    private static final int FIELD_COUNT = 4;

    private final String16FW.Builder topicRW = new String16FW.Builder();

    private final KafkaOffsetFW.Builder progressRW = new KafkaOffsetFW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new KafkaOffsetCommitDataExFW());
    }

    private String16FW.Builder topic() {
      assert lastFieldSet == INDEX_TOPIC - 1;
      return topicRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder topic(String value) {
      String16FW.Builder topicRW = topic();
      topicRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_TOPIC;
      limit(topicRW.build().limit());
      return this;
    }

    public Builder topic(String16FW value) {
      String16FW.Builder topicRW = topic();
      topicRW.set(value);
      lastFieldSet = INDEX_TOPIC;
      limit(topicRW.build().limit());
      return this;
    }

    public Builder topic(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder topicRW = topic();
      topicRW.set(buffer, offset, length);
      lastFieldSet = INDEX_TOPIC;
      limit(topicRW.build().limit());
      return this;
    }

    public Builder progress(Consumer<KafkaOffsetFW.Builder> mutator) {
      assert lastFieldSet == INDEX_PROGRESS - 1;
      KafkaOffsetFW.Builder progressRW = this.progressRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(progressRW);
      limit(progressRW.build().limit());
      lastFieldSet = INDEX_PROGRESS;
      return this;
    }

    public Builder progress(KafkaOffsetFW field) {
      assert lastFieldSet == INDEX_PROGRESS - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_PROGRESS;
      return this;
    }

    public Builder generationId(int value) {
      if (lastFieldSet < INDEX_PROGRESS) {
        progress(b -> { });
      }
      assert lastFieldSet == INDEX_GENERATION_ID - 1;
      int newLimit = limit() + FIELD_SIZE_GENERATION_ID;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value);
      lastFieldSet = INDEX_GENERATION_ID;
      limit(newLimit);
      return this;
    }

    public Builder leaderEpoch(int value) {
      assert lastFieldSet == INDEX_LEADER_EPOCH - 1;
      int newLimit = limit() + FIELD_SIZE_LEADER_EPOCH;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value);
      lastFieldSet = INDEX_LEADER_EPOCH;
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
    public Builder set(KafkaOffsetCommitDataExFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public KafkaOffsetCommitDataExFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
