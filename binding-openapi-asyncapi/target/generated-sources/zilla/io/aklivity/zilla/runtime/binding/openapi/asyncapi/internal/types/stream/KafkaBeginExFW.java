// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.stream;

import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Flyweight;
import java.util.function.Consumer;
import org.agrona.BitUtil;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class KafkaBeginExFW extends Flyweight {
  private static final int FIELD_SIZE_COMPOSITE_ID = BitUtil.SIZE_OF_LONG;

  public static final int FIELD_OFFSET_COMPOSITE_ID = 0;

  private static final int FIELD_SIZE_TYPE_ID = BitUtil.SIZE_OF_INT;

  public static final int FIELD_OFFSET_TYPE_ID = FIELD_OFFSET_COMPOSITE_ID + FIELD_SIZE_COMPOSITE_ID;

  private static final int FIELD_SIZE_KIND = BitUtil.SIZE_OF_BYTE;

  private static final int FIELD_OFFSET_KIND = FIELD_OFFSET_TYPE_ID + FIELD_SIZE_TYPE_ID;

  public static final int KIND_REQUEST = 250;

  public static final int FIELD_OFFSET_REQUEST = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  public static final int KIND_RESPONSE = 251;

  public static final int FIELD_OFFSET_RESPONSE = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  public static final int KIND_CONSUMER = 252;

  public static final int FIELD_OFFSET_CONSUMER = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  public static final int KIND_GROUP = 253;

  public static final int FIELD_OFFSET_GROUP = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  public static final int KIND_BOOTSTRAP = 254;

  public static final int FIELD_OFFSET_BOOTSTRAP = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  public static final int KIND_MERGED = 255;

  public static final int FIELD_OFFSET_MERGED = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  public static final int KIND_INIT_PRODUCER_ID = 22;

  public static final int FIELD_OFFSET_INIT_PRODUCER_ID = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  public static final int KIND_META = 3;

  public static final int FIELD_OFFSET_META = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  public static final int KIND_OFFSET_COMMIT = 8;

  public static final int FIELD_OFFSET_OFFSET_COMMIT = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  public static final int KIND_OFFSET_FETCH = 9;

  public static final int FIELD_OFFSET_OFFSET_FETCH = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  public static final int KIND_DESCRIBE = 32;

  public static final int FIELD_OFFSET_DESCRIBE = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  public static final int KIND_FETCH = 1;

  public static final int FIELD_OFFSET_FETCH = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  public static final int KIND_PRODUCE = 0;

  public static final int FIELD_OFFSET_PRODUCE = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  private KafkaRequestBeginExFW requestRO;

  private KafkaResponseBeginExFW responseRO;

  private KafkaConsumerBeginExFW consumerRO;

  private KafkaGroupBeginExFW groupRO;

  private KafkaBootstrapBeginExFW bootstrapRO;

  private KafkaMergedBeginExFW mergedRO;

  private KafkaInitProducerIdBeginExFW initProducerIdRO;

  private KafkaMetaBeginExFW metaRO;

  private KafkaOffsetCommitBeginExFW offsetCommitRO;

  private KafkaOffsetFetchBeginExFW offsetFetchRO;

  private KafkaDescribeBeginExFW describeRO;

  private KafkaFetchBeginExFW fetchRO;

  private KafkaProduceBeginExFW produceRO;

  public int kind() {
    return buffer().getByte(offset() + FIELD_OFFSET_KIND) & 0xFF;
  }

  public long compositeId() {
    return buffer().getLong(offset() + FIELD_OFFSET_COMPOSITE_ID);
  }

  public int typeId() {
    return buffer().getInt(offset() + FIELD_OFFSET_TYPE_ID);
  }

  public KafkaRequestBeginExFW request() {
    if (requestRO == null) {
      requestRO = new KafkaRequestBeginExFW();
    }
    return requestRO;
  }

  public KafkaResponseBeginExFW response() {
    if (responseRO == null) {
      responseRO = new KafkaResponseBeginExFW();
    }
    return responseRO;
  }

  public KafkaConsumerBeginExFW consumer() {
    if (consumerRO == null) {
      consumerRO = new KafkaConsumerBeginExFW();
    }
    return consumerRO;
  }

  public KafkaGroupBeginExFW group() {
    if (groupRO == null) {
      groupRO = new KafkaGroupBeginExFW();
    }
    return groupRO;
  }

  public KafkaBootstrapBeginExFW bootstrap() {
    if (bootstrapRO == null) {
      bootstrapRO = new KafkaBootstrapBeginExFW();
    }
    return bootstrapRO;
  }

  public KafkaMergedBeginExFW merged() {
    if (mergedRO == null) {
      mergedRO = new KafkaMergedBeginExFW();
    }
    return mergedRO;
  }

  public KafkaInitProducerIdBeginExFW initProducerId() {
    if (initProducerIdRO == null) {
      initProducerIdRO = new KafkaInitProducerIdBeginExFW();
    }
    return initProducerIdRO;
  }

  public KafkaMetaBeginExFW meta() {
    if (metaRO == null) {
      metaRO = new KafkaMetaBeginExFW();
    }
    return metaRO;
  }

  public KafkaOffsetCommitBeginExFW offsetCommit() {
    if (offsetCommitRO == null) {
      offsetCommitRO = new KafkaOffsetCommitBeginExFW();
    }
    return offsetCommitRO;
  }

  public KafkaOffsetFetchBeginExFW offsetFetch() {
    if (offsetFetchRO == null) {
      offsetFetchRO = new KafkaOffsetFetchBeginExFW();
    }
    return offsetFetchRO;
  }

  public KafkaDescribeBeginExFW describe() {
    if (describeRO == null) {
      describeRO = new KafkaDescribeBeginExFW();
    }
    return describeRO;
  }

  public KafkaFetchBeginExFW fetch() {
    if (fetchRO == null) {
      fetchRO = new KafkaFetchBeginExFW();
    }
    return fetchRO;
  }

  public KafkaProduceBeginExFW produce() {
    if (produceRO == null) {
      produceRO = new KafkaProduceBeginExFW();
    }
    return produceRO;
  }

  @Override
  public KafkaBeginExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (super.tryWrap(buffer, offset, maxLimit) == null) {
      return null;
    }
    switch (kind()) {
      case KIND_REQUEST: {
        if (request().tryWrap(buffer, offset + FIELD_OFFSET_REQUEST, maxLimit) == null) {
          return null;
        }
        break;
      }
      case KIND_RESPONSE: {
        if (response().tryWrap(buffer, offset + FIELD_OFFSET_RESPONSE, maxLimit) == null) {
          return null;
        }
        break;
      }
      case KIND_CONSUMER: {
        if (consumer().tryWrap(buffer, offset + FIELD_OFFSET_CONSUMER, maxLimit) == null) {
          return null;
        }
        break;
      }
      case KIND_GROUP: {
        if (group().tryWrap(buffer, offset + FIELD_OFFSET_GROUP, maxLimit) == null) {
          return null;
        }
        break;
      }
      case KIND_BOOTSTRAP: {
        if (bootstrap().tryWrap(buffer, offset + FIELD_OFFSET_BOOTSTRAP, maxLimit) == null) {
          return null;
        }
        break;
      }
      case KIND_MERGED: {
        if (merged().tryWrap(buffer, offset + FIELD_OFFSET_MERGED, maxLimit) == null) {
          return null;
        }
        break;
      }
      case KIND_INIT_PRODUCER_ID: {
        if (initProducerId().tryWrap(buffer, offset + FIELD_OFFSET_INIT_PRODUCER_ID, maxLimit) == null) {
          return null;
        }
        break;
      }
      case KIND_META: {
        if (meta().tryWrap(buffer, offset + FIELD_OFFSET_META, maxLimit) == null) {
          return null;
        }
        break;
      }
      case KIND_OFFSET_COMMIT: {
        if (offsetCommit().tryWrap(buffer, offset + FIELD_OFFSET_OFFSET_COMMIT, maxLimit) == null) {
          return null;
        }
        break;
      }
      case KIND_OFFSET_FETCH: {
        if (offsetFetch().tryWrap(buffer, offset + FIELD_OFFSET_OFFSET_FETCH, maxLimit) == null) {
          return null;
        }
        break;
      }
      case KIND_DESCRIBE: {
        if (describe().tryWrap(buffer, offset + FIELD_OFFSET_DESCRIBE, maxLimit) == null) {
          return null;
        }
        break;
      }
      case KIND_FETCH: {
        if (fetch().tryWrap(buffer, offset + FIELD_OFFSET_FETCH, maxLimit) == null) {
          return null;
        }
        break;
      }
      case KIND_PRODUCE: {
        if (produce().tryWrap(buffer, offset + FIELD_OFFSET_PRODUCE, maxLimit) == null) {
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
  public KafkaBeginExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    switch (kind()) {
      case KIND_REQUEST: {
        request().wrap(buffer, offset + FIELD_OFFSET_REQUEST, maxLimit);
        break;
      }
      case KIND_RESPONSE: {
        response().wrap(buffer, offset + FIELD_OFFSET_RESPONSE, maxLimit);
        break;
      }
      case KIND_CONSUMER: {
        consumer().wrap(buffer, offset + FIELD_OFFSET_CONSUMER, maxLimit);
        break;
      }
      case KIND_GROUP: {
        group().wrap(buffer, offset + FIELD_OFFSET_GROUP, maxLimit);
        break;
      }
      case KIND_BOOTSTRAP: {
        bootstrap().wrap(buffer, offset + FIELD_OFFSET_BOOTSTRAP, maxLimit);
        break;
      }
      case KIND_MERGED: {
        merged().wrap(buffer, offset + FIELD_OFFSET_MERGED, maxLimit);
        break;
      }
      case KIND_INIT_PRODUCER_ID: {
        initProducerId().wrap(buffer, offset + FIELD_OFFSET_INIT_PRODUCER_ID, maxLimit);
        break;
      }
      case KIND_META: {
        meta().wrap(buffer, offset + FIELD_OFFSET_META, maxLimit);
        break;
      }
      case KIND_OFFSET_COMMIT: {
        offsetCommit().wrap(buffer, offset + FIELD_OFFSET_OFFSET_COMMIT, maxLimit);
        break;
      }
      case KIND_OFFSET_FETCH: {
        offsetFetch().wrap(buffer, offset + FIELD_OFFSET_OFFSET_FETCH, maxLimit);
        break;
      }
      case KIND_DESCRIBE: {
        describe().wrap(buffer, offset + FIELD_OFFSET_DESCRIBE, maxLimit);
        break;
      }
      case KIND_FETCH: {
        fetch().wrap(buffer, offset + FIELD_OFFSET_FETCH, maxLimit);
        break;
      }
      case KIND_PRODUCE: {
        produce().wrap(buffer, offset + FIELD_OFFSET_PRODUCE, maxLimit);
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
      case KIND_REQUEST: {
        return request().limit();
      }
      case KIND_RESPONSE: {
        return response().limit();
      }
      case KIND_CONSUMER: {
        return consumer().limit();
      }
      case KIND_GROUP: {
        return group().limit();
      }
      case KIND_BOOTSTRAP: {
        return bootstrap().limit();
      }
      case KIND_MERGED: {
        return merged().limit();
      }
      case KIND_INIT_PRODUCER_ID: {
        return initProducerId().limit();
      }
      case KIND_META: {
        return meta().limit();
      }
      case KIND_OFFSET_COMMIT: {
        return offsetCommit().limit();
      }
      case KIND_OFFSET_FETCH: {
        return offsetFetch().limit();
      }
      case KIND_DESCRIBE: {
        return describe().limit();
      }
      case KIND_FETCH: {
        return fetch().limit();
      }
      case KIND_PRODUCE: {
        return produce().limit();
      }
      default: {
        return offset() + FIELD_OFFSET_TYPE_ID + FIELD_SIZE_TYPE_ID;
      }
    }
  }

  @Override
  public String toString() {
    switch (kind()) {
      case KIND_REQUEST: {
        return String.format("KAFKA_BEGIN_EX [compositeId=%d, typeId=%d, request=%s]", compositeId(), typeId(), request());
      }
      case KIND_RESPONSE: {
        return String.format("KAFKA_BEGIN_EX [compositeId=%d, typeId=%d, response=%s]", compositeId(), typeId(), response());
      }
      case KIND_CONSUMER: {
        return String.format("KAFKA_BEGIN_EX [compositeId=%d, typeId=%d, consumer=%s]", compositeId(), typeId(), consumer());
      }
      case KIND_GROUP: {
        return String.format("KAFKA_BEGIN_EX [compositeId=%d, typeId=%d, group=%s]", compositeId(), typeId(), group());
      }
      case KIND_BOOTSTRAP: {
        return String.format("KAFKA_BEGIN_EX [compositeId=%d, typeId=%d, bootstrap=%s]", compositeId(), typeId(), bootstrap());
      }
      case KIND_MERGED: {
        return String.format("KAFKA_BEGIN_EX [compositeId=%d, typeId=%d, merged=%s]", compositeId(), typeId(), merged());
      }
      case KIND_INIT_PRODUCER_ID: {
        return String.format("KAFKA_BEGIN_EX [compositeId=%d, typeId=%d, initProducerId=%s]", compositeId(), typeId(), initProducerId());
      }
      case KIND_META: {
        return String.format("KAFKA_BEGIN_EX [compositeId=%d, typeId=%d, meta=%s]", compositeId(), typeId(), meta());
      }
      case KIND_OFFSET_COMMIT: {
        return String.format("KAFKA_BEGIN_EX [compositeId=%d, typeId=%d, offsetCommit=%s]", compositeId(), typeId(), offsetCommit());
      }
      case KIND_OFFSET_FETCH: {
        return String.format("KAFKA_BEGIN_EX [compositeId=%d, typeId=%d, offsetFetch=%s]", compositeId(), typeId(), offsetFetch());
      }
      case KIND_DESCRIBE: {
        return String.format("KAFKA_BEGIN_EX [compositeId=%d, typeId=%d, describe=%s]", compositeId(), typeId(), describe());
      }
      case KIND_FETCH: {
        return String.format("KAFKA_BEGIN_EX [compositeId=%d, typeId=%d, fetch=%s]", compositeId(), typeId(), fetch());
      }
      case KIND_PRODUCE: {
        return String.format("KAFKA_BEGIN_EX [compositeId=%d, typeId=%d, produce=%s]", compositeId(), typeId(), produce());
      }
      default: {
        return String.format("KAFKA_BEGIN_EX [typeId=%d]", typeId());
      }
    }
  }

  public static final class Builder extends Flyweight.Builder<KafkaBeginExFW> {
    private static final int INDEX_COMPOSITE_ID = 0;

    public static final long DEFAULT_COMPOSITE_ID = 0;

    private static final int INDEX_TYPE_ID = 1;

    private KafkaRequestBeginExFW.Builder requestRW;

    private KafkaResponseBeginExFW.Builder responseRW;

    private KafkaConsumerBeginExFW.Builder consumerRW;

    private KafkaGroupBeginExFW.Builder groupRW;

    private KafkaBootstrapBeginExFW.Builder bootstrapRW;

    private KafkaMergedBeginExFW.Builder mergedRW;

    private KafkaInitProducerIdBeginExFW.Builder initProducerIdRW;

    private KafkaMetaBeginExFW.Builder metaRW;

    private KafkaOffsetCommitBeginExFW.Builder offsetCommitRW;

    private KafkaOffsetFetchBeginExFW.Builder offsetFetchRW;

    private KafkaDescribeBeginExFW.Builder describeRW;

    private KafkaFetchBeginExFW.Builder fetchRW;

    private KafkaProduceBeginExFW.Builder produceRW;

    private int lastFieldSet = -1;

    public Builder() {
      super(new KafkaBeginExFW());
    }

    public Builder compositeId(long value) {
      assert lastFieldSet == INDEX_COMPOSITE_ID - 1;
      int newLimit = limit() + FIELD_SIZE_COMPOSITE_ID;
      checkLimit(newLimit, maxLimit());
      buffer().putLong(limit(), value);
      lastFieldSet = INDEX_COMPOSITE_ID;
      limit(newLimit);
      return this;
    }

    public Builder typeId(int value) {
      if (lastFieldSet < INDEX_COMPOSITE_ID) {
        compositeId(DEFAULT_COMPOSITE_ID);
      }
      assert lastFieldSet == INDEX_TYPE_ID - 1;
      int newLimit = limit() + FIELD_SIZE_TYPE_ID;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value);
      lastFieldSet = INDEX_TYPE_ID;
      limit(newLimit);
      return this;
    }

    public Builder kind(int value) {
      assert lastFieldSet == INDEX_TYPE_ID : "Field \"typeId\" is not set";
      buffer().putByte(offset() + FIELD_OFFSET_KIND, (byte)(value & 0xFF));
      return this;
    }

    private KafkaRequestBeginExFW.Builder request() {
      int newLimit = maxLimit();
      checkLimit(newLimit, maxLimit());
      if (requestRW == null) {
        requestRW = new KafkaRequestBeginExFW.Builder();
      }
      return requestRW.wrap(buffer(), offset() + FIELD_OFFSET_REQUEST, newLimit);
    }

    public Builder request(Consumer<KafkaRequestBeginExFW.Builder> mutator) {
      kind(KIND_REQUEST);
      KafkaRequestBeginExFW.Builder request = request();
      mutator.accept(request);
      limit(request.build().limit());
      return this;
    }

    public Builder request(KafkaRequestBeginExFW field) {
      kind(KIND_REQUEST);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    private KafkaResponseBeginExFW.Builder response() {
      int newLimit = maxLimit();
      checkLimit(newLimit, maxLimit());
      if (responseRW == null) {
        responseRW = new KafkaResponseBeginExFW.Builder();
      }
      return responseRW.wrap(buffer(), offset() + FIELD_OFFSET_RESPONSE, newLimit);
    }

    public Builder response(Consumer<KafkaResponseBeginExFW.Builder> mutator) {
      kind(KIND_RESPONSE);
      KafkaResponseBeginExFW.Builder response = response();
      mutator.accept(response);
      limit(response.build().limit());
      return this;
    }

    public Builder response(KafkaResponseBeginExFW field) {
      kind(KIND_RESPONSE);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    private KafkaConsumerBeginExFW.Builder consumer() {
      int newLimit = maxLimit();
      checkLimit(newLimit, maxLimit());
      if (consumerRW == null) {
        consumerRW = new KafkaConsumerBeginExFW.Builder();
      }
      return consumerRW.wrap(buffer(), offset() + FIELD_OFFSET_CONSUMER, newLimit);
    }

    public Builder consumer(Consumer<KafkaConsumerBeginExFW.Builder> mutator) {
      kind(KIND_CONSUMER);
      KafkaConsumerBeginExFW.Builder consumer = consumer();
      mutator.accept(consumer);
      limit(consumer.build().limit());
      return this;
    }

    public Builder consumer(KafkaConsumerBeginExFW field) {
      kind(KIND_CONSUMER);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    private KafkaGroupBeginExFW.Builder group() {
      int newLimit = maxLimit();
      checkLimit(newLimit, maxLimit());
      if (groupRW == null) {
        groupRW = new KafkaGroupBeginExFW.Builder();
      }
      return groupRW.wrap(buffer(), offset() + FIELD_OFFSET_GROUP, newLimit);
    }

    public Builder group(Consumer<KafkaGroupBeginExFW.Builder> mutator) {
      kind(KIND_GROUP);
      KafkaGroupBeginExFW.Builder group = group();
      mutator.accept(group);
      limit(group.build().limit());
      return this;
    }

    public Builder group(KafkaGroupBeginExFW field) {
      kind(KIND_GROUP);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    private KafkaBootstrapBeginExFW.Builder bootstrap() {
      int newLimit = maxLimit();
      checkLimit(newLimit, maxLimit());
      if (bootstrapRW == null) {
        bootstrapRW = new KafkaBootstrapBeginExFW.Builder();
      }
      return bootstrapRW.wrap(buffer(), offset() + FIELD_OFFSET_BOOTSTRAP, newLimit);
    }

    public Builder bootstrap(Consumer<KafkaBootstrapBeginExFW.Builder> mutator) {
      kind(KIND_BOOTSTRAP);
      KafkaBootstrapBeginExFW.Builder bootstrap = bootstrap();
      mutator.accept(bootstrap);
      limit(bootstrap.build().limit());
      return this;
    }

    public Builder bootstrap(KafkaBootstrapBeginExFW field) {
      kind(KIND_BOOTSTRAP);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    private KafkaMergedBeginExFW.Builder merged() {
      int newLimit = maxLimit();
      checkLimit(newLimit, maxLimit());
      if (mergedRW == null) {
        mergedRW = new KafkaMergedBeginExFW.Builder();
      }
      return mergedRW.wrap(buffer(), offset() + FIELD_OFFSET_MERGED, newLimit);
    }

    public Builder merged(Consumer<KafkaMergedBeginExFW.Builder> mutator) {
      kind(KIND_MERGED);
      KafkaMergedBeginExFW.Builder merged = merged();
      mutator.accept(merged);
      limit(merged.build().limit());
      return this;
    }

    public Builder merged(KafkaMergedBeginExFW field) {
      kind(KIND_MERGED);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    private KafkaInitProducerIdBeginExFW.Builder initProducerId() {
      int newLimit = maxLimit();
      checkLimit(newLimit, maxLimit());
      if (initProducerIdRW == null) {
        initProducerIdRW = new KafkaInitProducerIdBeginExFW.Builder();
      }
      return initProducerIdRW.wrap(buffer(), offset() + FIELD_OFFSET_INIT_PRODUCER_ID, newLimit);
    }

    public Builder initProducerId(Consumer<KafkaInitProducerIdBeginExFW.Builder> mutator) {
      kind(KIND_INIT_PRODUCER_ID);
      KafkaInitProducerIdBeginExFW.Builder initProducerId = initProducerId();
      mutator.accept(initProducerId);
      limit(initProducerId.build().limit());
      return this;
    }

    public Builder initProducerId(KafkaInitProducerIdBeginExFW field) {
      kind(KIND_INIT_PRODUCER_ID);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    private KafkaMetaBeginExFW.Builder meta() {
      int newLimit = maxLimit();
      checkLimit(newLimit, maxLimit());
      if (metaRW == null) {
        metaRW = new KafkaMetaBeginExFW.Builder();
      }
      return metaRW.wrap(buffer(), offset() + FIELD_OFFSET_META, newLimit);
    }

    public Builder meta(Consumer<KafkaMetaBeginExFW.Builder> mutator) {
      kind(KIND_META);
      KafkaMetaBeginExFW.Builder meta = meta();
      mutator.accept(meta);
      limit(meta.build().limit());
      return this;
    }

    public Builder meta(KafkaMetaBeginExFW field) {
      kind(KIND_META);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    private KafkaOffsetCommitBeginExFW.Builder offsetCommit() {
      int newLimit = maxLimit();
      checkLimit(newLimit, maxLimit());
      if (offsetCommitRW == null) {
        offsetCommitRW = new KafkaOffsetCommitBeginExFW.Builder();
      }
      return offsetCommitRW.wrap(buffer(), offset() + FIELD_OFFSET_OFFSET_COMMIT, newLimit);
    }

    public Builder offsetCommit(Consumer<KafkaOffsetCommitBeginExFW.Builder> mutator) {
      kind(KIND_OFFSET_COMMIT);
      KafkaOffsetCommitBeginExFW.Builder offsetCommit = offsetCommit();
      mutator.accept(offsetCommit);
      limit(offsetCommit.build().limit());
      return this;
    }

    public Builder offsetCommit(KafkaOffsetCommitBeginExFW field) {
      kind(KIND_OFFSET_COMMIT);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    private KafkaOffsetFetchBeginExFW.Builder offsetFetch() {
      int newLimit = maxLimit();
      checkLimit(newLimit, maxLimit());
      if (offsetFetchRW == null) {
        offsetFetchRW = new KafkaOffsetFetchBeginExFW.Builder();
      }
      return offsetFetchRW.wrap(buffer(), offset() + FIELD_OFFSET_OFFSET_FETCH, newLimit);
    }

    public Builder offsetFetch(Consumer<KafkaOffsetFetchBeginExFW.Builder> mutator) {
      kind(KIND_OFFSET_FETCH);
      KafkaOffsetFetchBeginExFW.Builder offsetFetch = offsetFetch();
      mutator.accept(offsetFetch);
      limit(offsetFetch.build().limit());
      return this;
    }

    public Builder offsetFetch(KafkaOffsetFetchBeginExFW field) {
      kind(KIND_OFFSET_FETCH);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    private KafkaDescribeBeginExFW.Builder describe() {
      int newLimit = maxLimit();
      checkLimit(newLimit, maxLimit());
      if (describeRW == null) {
        describeRW = new KafkaDescribeBeginExFW.Builder();
      }
      return describeRW.wrap(buffer(), offset() + FIELD_OFFSET_DESCRIBE, newLimit);
    }

    public Builder describe(Consumer<KafkaDescribeBeginExFW.Builder> mutator) {
      kind(KIND_DESCRIBE);
      KafkaDescribeBeginExFW.Builder describe = describe();
      mutator.accept(describe);
      limit(describe.build().limit());
      return this;
    }

    public Builder describe(KafkaDescribeBeginExFW field) {
      kind(KIND_DESCRIBE);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    private KafkaFetchBeginExFW.Builder fetch() {
      int newLimit = maxLimit();
      checkLimit(newLimit, maxLimit());
      if (fetchRW == null) {
        fetchRW = new KafkaFetchBeginExFW.Builder();
      }
      return fetchRW.wrap(buffer(), offset() + FIELD_OFFSET_FETCH, newLimit);
    }

    public Builder fetch(Consumer<KafkaFetchBeginExFW.Builder> mutator) {
      kind(KIND_FETCH);
      KafkaFetchBeginExFW.Builder fetch = fetch();
      mutator.accept(fetch);
      limit(fetch.build().limit());
      return this;
    }

    public Builder fetch(KafkaFetchBeginExFW field) {
      kind(KIND_FETCH);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    private KafkaProduceBeginExFW.Builder produce() {
      int newLimit = maxLimit();
      checkLimit(newLimit, maxLimit());
      if (produceRW == null) {
        produceRW = new KafkaProduceBeginExFW.Builder();
      }
      return produceRW.wrap(buffer(), offset() + FIELD_OFFSET_PRODUCE, newLimit);
    }

    public Builder produce(Consumer<KafkaProduceBeginExFW.Builder> mutator) {
      kind(KIND_PRODUCE);
      KafkaProduceBeginExFW.Builder produce = produce();
      mutator.accept(produce);
      limit(produce.build().limit());
      return this;
    }

    public Builder produce(KafkaProduceBeginExFW field) {
      kind(KIND_PRODUCE);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    @Override
    public KafkaBeginExFW build() {
      assert lastFieldSet == INDEX_TYPE_ID : "Field \"typeId\" is not set";
      return super.build();
    }

    public Builder wrap(MutableDirectBuffer buffer, int offset, int maxLimit) {
      super.wrap(buffer, offset, maxLimit);
      lastFieldSet = -1;
      return this;
    }
  }
}
