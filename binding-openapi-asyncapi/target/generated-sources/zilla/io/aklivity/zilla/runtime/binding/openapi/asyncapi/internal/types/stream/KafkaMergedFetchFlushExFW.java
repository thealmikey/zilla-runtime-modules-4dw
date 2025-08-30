// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.stream;

import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Array32FW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.KafkaCapabilities;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.KafkaCapabilitiesFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.KafkaFilterFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.KafkaKeyFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.KafkaOffsetFW;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class KafkaMergedFetchFlushExFW extends Flyweight {
  public static final int FIELD_OFFSET_PARTITION = 0;

  public static final int FIELD_OFFSET_PROGRESS = 0;

  public static final int FIELD_OFFSET_CAPABILITIES = 0;

  public static final int FIELD_OFFSET_FILTERS = 0;

  public static final int FIELD_OFFSET_KEY = 0;

  private final KafkaOffsetFW partitionRO = new KafkaOffsetFW();

  private final Array32FW<KafkaOffsetFW> progressRO = new Array32FW<KafkaOffsetFW>(new KafkaOffsetFW());

  private KafkaCapabilitiesFW capabilitiesRO = new KafkaCapabilitiesFW();

  private final Array32FW<KafkaFilterFW> filtersRO = new Array32FW<KafkaFilterFW>(new KafkaFilterFW());

  private final KafkaKeyFW keyRO = new KafkaKeyFW();

  public KafkaOffsetFW partition() {
    return partitionRO;
  }

  public Array32FW<KafkaOffsetFW> progress() {
    return progressRO;
  }

  public KafkaCapabilitiesFW capabilities() {
    return capabilitiesRO;
  }

  public Array32FW<KafkaFilterFW> filters() {
    return filtersRO;
  }

  public KafkaKeyFW key() {
    return keyRO;
  }

  @Override
  public KafkaMergedFetchFlushExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    partitionRO.wrap(buffer, offset + FIELD_OFFSET_PARTITION, maxLimit);
    progressRO.wrap(buffer, partitionRO.limit() + FIELD_OFFSET_PROGRESS, maxLimit);
    capabilitiesRO.wrap(buffer, progressRO.limit() + FIELD_OFFSET_CAPABILITIES, maxLimit);
    filtersRO.wrap(buffer, capabilitiesRO.limit() + FIELD_OFFSET_FILTERS, maxLimit);
    keyRO.wrap(buffer, filtersRO.limit() + FIELD_OFFSET_KEY, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public KafkaMergedFetchFlushExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == partitionRO.tryWrap(buffer, offset + FIELD_OFFSET_PARTITION, maxLimit)) {
      return null;
    }
    if (null == progressRO.tryWrap(buffer, partitionRO.limit() + FIELD_OFFSET_PROGRESS, maxLimit)) {
      return null;
    }
    if (null == capabilitiesRO.tryWrap(buffer, progressRO.limit() + FIELD_OFFSET_CAPABILITIES, maxLimit)) {
      return null;
    }
    if (null == filtersRO.tryWrap(buffer, capabilitiesRO.limit() + FIELD_OFFSET_FILTERS, maxLimit)) {
      return null;
    }
    if (null == keyRO.tryWrap(buffer, filtersRO.limit() + FIELD_OFFSET_KEY, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return keyRO.limit();
  }

  @Override
  public String toString() {
    return String.format("KAFKA_MERGED_FETCH_FLUSH_EX [partition=%s, progress=%s, capabilities=%s, filters=%s, key=%s]", partition(), progress(), capabilities(), filters(), key());
  }

  public static final class Builder extends Flyweight.Builder<KafkaMergedFetchFlushExFW> {
    private static final int INDEX_PARTITION = 0;

    private static final int INDEX_PROGRESS = 1;

    private static final int INDEX_CAPABILITIES = 2;

    public static final KafkaCapabilities DEFAULT_CAPABILITIES = KafkaCapabilities.PRODUCE_AND_FETCH;

    private static final int INDEX_FILTERS = 3;

    private static final int INDEX_KEY = 4;

    private static final int FIELD_COUNT = 5;

    private final KafkaOffsetFW.Builder partitionRW = new KafkaOffsetFW.Builder();

    private final Array32FW.Builder<KafkaOffsetFW.Builder, KafkaOffsetFW> progressRW = new Array32FW.Builder<KafkaOffsetFW.Builder, KafkaOffsetFW>(new KafkaOffsetFW.Builder(), new KafkaOffsetFW());

    private final KafkaCapabilitiesFW.Builder capabilitiesRW = new KafkaCapabilitiesFW.Builder();

    private final Array32FW.Builder<KafkaFilterFW.Builder, KafkaFilterFW> filtersRW = new Array32FW.Builder<KafkaFilterFW.Builder, KafkaFilterFW>(new KafkaFilterFW.Builder(), new KafkaFilterFW());

    private final KafkaKeyFW.Builder keyRW = new KafkaKeyFW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new KafkaMergedFetchFlushExFW());
    }

    public Builder partition(Consumer<KafkaOffsetFW.Builder> mutator) {
      assert lastFieldSet == INDEX_PARTITION - 1;
      KafkaOffsetFW.Builder partitionRW = this.partitionRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(partitionRW);
      limit(partitionRW.build().limit());
      lastFieldSet = INDEX_PARTITION;
      return this;
    }

    public Builder partition(KafkaOffsetFW field) {
      assert lastFieldSet == INDEX_PARTITION - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_PARTITION;
      return this;
    }

    public Builder progress(
        Consumer<Array32FW.Builder<KafkaOffsetFW.Builder, KafkaOffsetFW>> mutator) {
      if (lastFieldSet < INDEX_PARTITION) {
        partition(b -> { });
      }
      assert lastFieldSet == INDEX_PROGRESS - 1;
      Array32FW.Builder<KafkaOffsetFW.Builder, KafkaOffsetFW> progressRW = this.progressRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(progressRW);
      limit(progressRW.build().limit());
      lastFieldSet = INDEX_PROGRESS;
      return this;
    }

    public Builder progress(Array32FW<KafkaOffsetFW> field) {
      if (lastFieldSet < INDEX_PARTITION) {
        partition(b -> { });
      }
      assert lastFieldSet == INDEX_PROGRESS - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_PROGRESS;
      return this;
    }

    public Builder progressItem(Consumer<KafkaOffsetFW.Builder> mutator) {
      if (lastFieldSet < INDEX_PARTITION) {
        partition(b -> { });
      }
      assert lastFieldSet >= INDEX_PROGRESS - 1;
      if (lastFieldSet < INDEX_PROGRESS) {
        progressRW.wrap(buffer(), limit(), maxLimit());
      }
      progressRW.item(mutator);
      limit(progressRW.build().limit());
      lastFieldSet = INDEX_PROGRESS;
      return this;
    }

    public Builder capabilities(Consumer<KafkaCapabilitiesFW.Builder> mutator) {
      if (lastFieldSet < INDEX_PROGRESS) {
        progress(b -> { });
      }
      assert lastFieldSet == INDEX_CAPABILITIES - 1;
      KafkaCapabilitiesFW.Builder capabilitiesRW = this.capabilitiesRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(capabilitiesRW);
      limit(capabilitiesRW.build().limit());
      lastFieldSet = INDEX_CAPABILITIES;
      return this;
    }

    public Builder capabilities(KafkaCapabilitiesFW field) {
      if (lastFieldSet < INDEX_PROGRESS) {
        progress(b -> { });
      }
      assert lastFieldSet == INDEX_CAPABILITIES - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_CAPABILITIES;
      return this;
    }

    public Builder filters(
        Consumer<Array32FW.Builder<KafkaFilterFW.Builder, KafkaFilterFW>> mutator) {
      if (lastFieldSet < INDEX_CAPABILITIES) {
        capabilities(b -> b.set(DEFAULT_CAPABILITIES));
      }
      assert lastFieldSet == INDEX_FILTERS - 1;
      Array32FW.Builder<KafkaFilterFW.Builder, KafkaFilterFW> filtersRW = this.filtersRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(filtersRW);
      limit(filtersRW.build().limit());
      lastFieldSet = INDEX_FILTERS;
      return this;
    }

    public Builder filters(Array32FW<KafkaFilterFW> field) {
      if (lastFieldSet < INDEX_CAPABILITIES) {
        capabilities(b -> b.set(DEFAULT_CAPABILITIES));
      }
      assert lastFieldSet == INDEX_FILTERS - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_FILTERS;
      return this;
    }

    public Builder filtersItem(Consumer<KafkaFilterFW.Builder> mutator) {
      if (lastFieldSet < INDEX_CAPABILITIES) {
        capabilities(b -> b.set(DEFAULT_CAPABILITIES));
      }
      assert lastFieldSet >= INDEX_FILTERS - 1;
      if (lastFieldSet < INDEX_FILTERS) {
        filtersRW.wrap(buffer(), limit(), maxLimit());
      }
      filtersRW.item(mutator);
      limit(filtersRW.build().limit());
      lastFieldSet = INDEX_FILTERS;
      return this;
    }

    public Builder key(Consumer<KafkaKeyFW.Builder> mutator) {
      if (lastFieldSet < INDEX_FILTERS) {
        filters(b -> { });
      }
      assert lastFieldSet == INDEX_KEY - 1;
      KafkaKeyFW.Builder keyRW = this.keyRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(keyRW);
      limit(keyRW.build().limit());
      lastFieldSet = INDEX_KEY;
      return this;
    }

    public Builder key(KafkaKeyFW field) {
      if (lastFieldSet < INDEX_FILTERS) {
        filters(b -> { });
      }
      assert lastFieldSet == INDEX_KEY - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_KEY;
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
    public Builder set(KafkaMergedFetchFlushExFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public KafkaMergedFetchFlushExFW build() {
      if (lastFieldSet < INDEX_KEY) {
        key(b -> { });
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
