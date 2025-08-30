// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.grpc.internal.types.queue;

import io.aklivity.zilla.runtime.binding.kafka.grpc.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.kafka.grpc.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.kafka.grpc.internal.types.OctetsFW;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class GrpcQueueMessageFW extends Flyweight {
  public static final int FIELD_OFFSET_CORRELATION_ID_LENGTH = 0;

  private static final int FIELD_SIZE_CORRELATION_ID_LENGTH = 4;

  public static final int FIELD_OFFSET_CORRELATION_ID = FIELD_OFFSET_CORRELATION_ID_LENGTH + FIELD_SIZE_CORRELATION_ID_LENGTH;

  public static final int FIELD_OFFSET_SERVICE_LENGTH = 0;

  private static final int FIELD_SIZE_SERVICE_LENGTH = 4;

  public static final int FIELD_OFFSET_SERVICE = FIELD_OFFSET_SERVICE_LENGTH + FIELD_SIZE_SERVICE_LENGTH;

  public static final int FIELD_OFFSET_METHOD_LENGTH = 0;

  private static final int FIELD_SIZE_METHOD_LENGTH = 4;

  public static final int FIELD_OFFSET_METHOD = FIELD_OFFSET_METHOD_LENGTH + FIELD_SIZE_METHOD_LENGTH;

  public static final int FIELD_OFFSET_METADATA_LENGTH = 0;

  private static final int FIELD_SIZE_METADATA_LENGTH = 4;

  public static final int FIELD_OFFSET_METADATA = FIELD_OFFSET_METADATA_LENGTH + FIELD_SIZE_METADATA_LENGTH;

  public static final int FIELD_OFFSET_TRACE_ID = 0;

  private static final int FIELD_SIZE_TRACE_ID = 8;

  public static final int FIELD_OFFSET_AUTHORIZATION = FIELD_OFFSET_TRACE_ID + FIELD_SIZE_TRACE_ID;

  private static final int FIELD_SIZE_AUTHORIZATION = 8;

  public static final int FIELD_OFFSET_PARTITION_ID = FIELD_OFFSET_AUTHORIZATION + FIELD_SIZE_AUTHORIZATION;

  private static final int FIELD_SIZE_PARTITION_ID = 4;

  public static final int FIELD_OFFSET_PARTITION_OFFSET = FIELD_OFFSET_PARTITION_ID + FIELD_SIZE_PARTITION_ID;

  private static final int FIELD_SIZE_PARTITION_OFFSET = 8;

  public static final int FIELD_OFFSET_DEFERRED = FIELD_OFFSET_PARTITION_OFFSET + FIELD_SIZE_PARTITION_OFFSET;

  private static final int FIELD_SIZE_DEFERRED = 4;

  public static final int FIELD_OFFSET_FLAGS = FIELD_OFFSET_DEFERRED + FIELD_SIZE_DEFERRED;

  private static final int FIELD_SIZE_FLAGS = 1;

  public static final int FIELD_OFFSET_RESERVED = FIELD_OFFSET_FLAGS + FIELD_SIZE_FLAGS;

  private static final int FIELD_SIZE_RESERVED = 4;

  public static final int FIELD_OFFSET_VALUE_LENGTH = FIELD_OFFSET_RESERVED + FIELD_SIZE_RESERVED;

  private static final int FIELD_SIZE_VALUE_LENGTH = 4;

  public static final int FIELD_OFFSET_VALUE = FIELD_OFFSET_VALUE_LENGTH + FIELD_SIZE_VALUE_LENGTH;

  private OctetsFW correlationIdRO = new OctetsFW();

  private OctetsFW serviceRO = new OctetsFW();

  private OctetsFW methodRO = new OctetsFW();

  private OctetsFW metadataRO = new OctetsFW();

  private OctetsFW valueRO = new OctetsFW();

  public int correlationIdLength() {
    return buffer().getInt(offset() + FIELD_OFFSET_CORRELATION_ID_LENGTH);
  }

  public OctetsFW correlationId() {
    return correlationIdLength() == -1 ? null : correlationIdRO;
  }

  public int serviceLength() {
    return buffer().getInt(correlationIdRO.limit() + FIELD_OFFSET_SERVICE_LENGTH);
  }

  public OctetsFW service() {
    return serviceLength() == -1 ? null : serviceRO;
  }

  public int methodLength() {
    return buffer().getInt(serviceRO.limit() + FIELD_OFFSET_METHOD_LENGTH);
  }

  public OctetsFW method() {
    return methodLength() == -1 ? null : methodRO;
  }

  public int metadataLength() {
    return buffer().getInt(methodRO.limit() + FIELD_OFFSET_METADATA_LENGTH);
  }

  public OctetsFW metadata() {
    return metadataLength() == -1 ? null : metadataRO;
  }

  public long traceId() {
    return buffer().getLong(metadataRO.limit() + FIELD_OFFSET_TRACE_ID);
  }

  public long authorization() {
    return buffer().getLong(metadataRO.limit() + FIELD_OFFSET_AUTHORIZATION);
  }

  public int partitionId() {
    return buffer().getInt(metadataRO.limit() + FIELD_OFFSET_PARTITION_ID);
  }

  public long partitionOffset() {
    return buffer().getLong(metadataRO.limit() + FIELD_OFFSET_PARTITION_OFFSET);
  }

  public int deferred() {
    return buffer().getInt(metadataRO.limit() + FIELD_OFFSET_DEFERRED);
  }

  public int flags() {
    return (int)(buffer().getByte(metadataRO.limit() + FIELD_OFFSET_FLAGS) & 0xFF);
  }

  public int reserved() {
    return buffer().getInt(metadataRO.limit() + FIELD_OFFSET_RESERVED);
  }

  public int valueLength() {
    return buffer().getInt(metadataRO.limit() + FIELD_OFFSET_VALUE_LENGTH);
  }

  public OctetsFW value() {
    return valueLength() == -1 ? null : valueRO;
  }

  @Override
  public GrpcQueueMessageFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    correlationIdRO.wrap(buffer, offset + FIELD_OFFSET_CORRELATION_ID, offset + FIELD_OFFSET_CORRELATION_ID + ((int) correlationIdLength() == -1 ? 0 : (int) correlationIdLength()));
    serviceRO.wrap(buffer, correlationIdRO.limit() + FIELD_OFFSET_SERVICE, correlationIdRO.limit() + FIELD_OFFSET_SERVICE + ((int) serviceLength() == -1 ? 0 : (int) serviceLength()));
    methodRO.wrap(buffer, serviceRO.limit() + FIELD_OFFSET_METHOD, serviceRO.limit() + FIELD_OFFSET_METHOD + ((int) methodLength() == -1 ? 0 : (int) methodLength()));
    metadataRO.wrap(buffer, methodRO.limit() + FIELD_OFFSET_METADATA, methodRO.limit() + FIELD_OFFSET_METADATA + ((int) metadataLength() == -1 ? 0 : (int) metadataLength()));
    valueRO.wrap(buffer, metadataRO.limit() + FIELD_OFFSET_VALUE, metadataRO.limit() + FIELD_OFFSET_VALUE + ((int) valueLength() == -1 ? 0 : (int) valueLength()));
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public GrpcQueueMessageFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    int limit;
    limit = offset + FIELD_OFFSET_CORRELATION_ID + ((int) correlationIdLength() == -1 ? 0 : (int) correlationIdLength());
    if (limit > maxLimit || null == correlationIdRO.tryWrap(buffer, offset + FIELD_OFFSET_CORRELATION_ID, limit)) {
      return null;
    }
    limit = correlationIdRO.limit() + FIELD_OFFSET_SERVICE + ((int) serviceLength() == -1 ? 0 : (int) serviceLength()) ;
    if (limit > maxLimit || null == serviceRO.tryWrap(buffer, correlationIdRO.limit() + FIELD_OFFSET_SERVICE, limit)) {
      return null;
    }
    limit = serviceRO.limit() + FIELD_OFFSET_METHOD + ((int) methodLength() == -1 ? 0 : (int) methodLength()) ;
    if (limit > maxLimit || null == methodRO.tryWrap(buffer, serviceRO.limit() + FIELD_OFFSET_METHOD, limit)) {
      return null;
    }
    limit = methodRO.limit() + FIELD_OFFSET_METADATA + ((int) metadataLength() == -1 ? 0 : (int) metadataLength()) ;
    if (limit > maxLimit || null == metadataRO.tryWrap(buffer, methodRO.limit() + FIELD_OFFSET_METADATA, limit)) {
      return null;
    }
    limit = metadataRO.limit() + FIELD_OFFSET_VALUE + ((int) valueLength() == -1 ? 0 : (int) valueLength()) ;
    if (limit > maxLimit || null == valueRO.tryWrap(buffer, metadataRO.limit() + FIELD_OFFSET_VALUE, limit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return valueRO.limit();
  }

  @Override
  public String toString() {
    return String.format("GRPC_QUEUE_MESSAGE [correlationIdLength=%d, correlationId=%s, serviceLength=%d, service=%s, methodLength=%d, method=%s, metadataLength=%d, metadata=%s, traceId=%d, authorization=%d, partitionId=%d, partitionOffset=%d, deferred=%d, flags=%d, reserved=%d, valueLength=%d, value=%s]", correlationIdLength(), correlationId(), serviceLength(), service(), methodLength(), method(), metadataLength(), metadata(), traceId(), authorization(), partitionId(), partitionOffset(), deferred(), flags(), reserved(), valueLength(), value());
  }

  public static final class Builder extends Flyweight.Builder<GrpcQueueMessageFW> {
    public static final int DEFAULT_CORRELATION_ID_LENGTH = 0;

    private static final int INDEX_CORRELATION_ID = 0;

    public static final int DEFAULT_SERVICE_LENGTH = 0;

    private static final int INDEX_SERVICE = 1;

    public static final int DEFAULT_METHOD_LENGTH = 0;

    private static final int INDEX_METHOD = 2;

    public static final int DEFAULT_METADATA_LENGTH = 0;

    private static final int INDEX_METADATA = 3;

    private static final int INDEX_TRACE_ID = 4;

    private static final int INDEX_AUTHORIZATION = 5;

    private static final int INDEX_PARTITION_ID = 6;

    private static final int INDEX_PARTITION_OFFSET = 7;

    private static final int INDEX_DEFERRED = 8;

    private static final int INDEX_FLAGS = 9;

    public static final int DEFAULT_FLAGS = 3;

    private static final int INDEX_RESERVED = 10;

    public static final int DEFAULT_VALUE_LENGTH = 0;

    private static final int INDEX_VALUE = 11;

    private static final int FIELD_COUNT = 12;

    private int dynamicOffsetCorrelationIdLength;

    private final OctetsFW.Builder correlationIdRW = new OctetsFW.Builder();

    private int dynamicOffsetServiceLength;

    private final OctetsFW.Builder serviceRW = new OctetsFW.Builder();

    private int dynamicOffsetMethodLength;

    private final OctetsFW.Builder methodRW = new OctetsFW.Builder();

    private int dynamicOffsetMetadataLength;

    private final OctetsFW.Builder metadataRW = new OctetsFW.Builder();

    private int dynamicOffsetValueLength;

    private final OctetsFW.Builder valueRW = new OctetsFW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new GrpcQueueMessageFW());
    }

    private Builder correlationIdLength(int value) {
      int newLimit = limit() + FIELD_SIZE_CORRELATION_ID_LENGTH;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value);
      dynamicOffsetCorrelationIdLength = limit();
      limit(newLimit);
      return this;
    }

    private OctetsFW.Builder correlationId() {
      correlationIdLength(DEFAULT_CORRELATION_ID_LENGTH);
      assert lastFieldSet == INDEX_CORRELATION_ID - 1;
      return correlationIdRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder correlationId(OctetsFW value) {
      int size$;
      int newLimit;
      OctetsFW.Builder correlationIdRW = correlationId();
      if (value == null) {
        size$ = -1;
        newLimit = limit();
      } else {
        correlationIdRW.set(value);
        newLimit = correlationIdRW.build().limit();
        size$ = newLimit - limit();
      }
      limit(dynamicOffsetCorrelationIdLength);
      correlationIdLength(size$);
      limit(newLimit);
      lastFieldSet = INDEX_CORRELATION_ID;
      return this;
    }

    public Builder correlationId(Consumer<OctetsFW.Builder> mutator) {
      OctetsFW.Builder correlationIdRW = correlationId();
      mutator.accept(correlationIdRW);
      int newLimit = correlationIdRW.build().limit();
      int size$ = newLimit - limit();
      limit(dynamicOffsetCorrelationIdLength);
      correlationIdLength(size$);
      limit(newLimit);
      lastFieldSet = INDEX_CORRELATION_ID;
      return this;
    }

    public Builder correlationId(DirectBuffer buffer, int offset, int length) {
      OctetsFW.Builder correlationIdRW = correlationId();
      correlationIdRW.set(buffer, offset, length);
      int newLimit = correlationIdRW.build().limit();
      int size$ = newLimit - limit();
      limit(dynamicOffsetCorrelationIdLength);
      correlationIdLength(size$);
      limit(newLimit);
      lastFieldSet = INDEX_CORRELATION_ID;
      return this;
    }

    private Builder serviceLength(int value) {
      if (lastFieldSet < INDEX_CORRELATION_ID) {
        correlationId(b -> { });
        int limit = limit();
        limit(dynamicOffsetCorrelationIdLength);
        correlationIdLength(-1);
        limit(limit);
      }
      int newLimit = limit() + FIELD_SIZE_SERVICE_LENGTH;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value);
      dynamicOffsetServiceLength = limit();
      limit(newLimit);
      return this;
    }

    private OctetsFW.Builder service() {
      serviceLength(DEFAULT_SERVICE_LENGTH);
      assert lastFieldSet == INDEX_SERVICE - 1;
      return serviceRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder service(OctetsFW value) {
      int size$;
      int newLimit;
      OctetsFW.Builder serviceRW = service();
      if (value == null) {
        size$ = -1;
        newLimit = limit();
      } else {
        serviceRW.set(value);
        newLimit = serviceRW.build().limit();
        size$ = newLimit - limit();
      }
      limit(dynamicOffsetServiceLength);
      serviceLength(size$);
      limit(newLimit);
      lastFieldSet = INDEX_SERVICE;
      return this;
    }

    public Builder service(Consumer<OctetsFW.Builder> mutator) {
      OctetsFW.Builder serviceRW = service();
      mutator.accept(serviceRW);
      int newLimit = serviceRW.build().limit();
      int size$ = newLimit - limit();
      limit(dynamicOffsetServiceLength);
      serviceLength(size$);
      limit(newLimit);
      lastFieldSet = INDEX_SERVICE;
      return this;
    }

    public Builder service(DirectBuffer buffer, int offset, int length) {
      OctetsFW.Builder serviceRW = service();
      serviceRW.set(buffer, offset, length);
      int newLimit = serviceRW.build().limit();
      int size$ = newLimit - limit();
      limit(dynamicOffsetServiceLength);
      serviceLength(size$);
      limit(newLimit);
      lastFieldSet = INDEX_SERVICE;
      return this;
    }

    private Builder methodLength(int value) {
      if (lastFieldSet < INDEX_SERVICE) {
        service(b -> { });
        int limit = limit();
        limit(dynamicOffsetServiceLength);
        serviceLength(-1);
        limit(limit);
      }
      int newLimit = limit() + FIELD_SIZE_METHOD_LENGTH;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value);
      dynamicOffsetMethodLength = limit();
      limit(newLimit);
      return this;
    }

    private OctetsFW.Builder method() {
      methodLength(DEFAULT_METHOD_LENGTH);
      assert lastFieldSet == INDEX_METHOD - 1;
      return methodRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder method(OctetsFW value) {
      int size$;
      int newLimit;
      OctetsFW.Builder methodRW = method();
      if (value == null) {
        size$ = -1;
        newLimit = limit();
      } else {
        methodRW.set(value);
        newLimit = methodRW.build().limit();
        size$ = newLimit - limit();
      }
      limit(dynamicOffsetMethodLength);
      methodLength(size$);
      limit(newLimit);
      lastFieldSet = INDEX_METHOD;
      return this;
    }

    public Builder method(Consumer<OctetsFW.Builder> mutator) {
      OctetsFW.Builder methodRW = method();
      mutator.accept(methodRW);
      int newLimit = methodRW.build().limit();
      int size$ = newLimit - limit();
      limit(dynamicOffsetMethodLength);
      methodLength(size$);
      limit(newLimit);
      lastFieldSet = INDEX_METHOD;
      return this;
    }

    public Builder method(DirectBuffer buffer, int offset, int length) {
      OctetsFW.Builder methodRW = method();
      methodRW.set(buffer, offset, length);
      int newLimit = methodRW.build().limit();
      int size$ = newLimit - limit();
      limit(dynamicOffsetMethodLength);
      methodLength(size$);
      limit(newLimit);
      lastFieldSet = INDEX_METHOD;
      return this;
    }

    private Builder metadataLength(int value) {
      if (lastFieldSet < INDEX_METHOD) {
        method(b -> { });
        int limit = limit();
        limit(dynamicOffsetMethodLength);
        methodLength(-1);
        limit(limit);
      }
      int newLimit = limit() + FIELD_SIZE_METADATA_LENGTH;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value);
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
        size$ = -1;
        newLimit = limit();
      } else {
        metadataRW.set(value);
        newLimit = metadataRW.build().limit();
        size$ = newLimit - limit();
      }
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

    public Builder traceId(long value) {
      if (lastFieldSet < INDEX_METADATA) {
        metadata(b -> { });
        int limit = limit();
        limit(dynamicOffsetMetadataLength);
        metadataLength(-1);
        limit(limit);
      }
      assert lastFieldSet == INDEX_TRACE_ID - 1;
      int newLimit = limit() + FIELD_SIZE_TRACE_ID;
      checkLimit(newLimit, maxLimit());
      buffer().putLong(limit(), value);
      lastFieldSet = INDEX_TRACE_ID;
      limit(newLimit);
      return this;
    }

    public Builder authorization(long value) {
      assert lastFieldSet == INDEX_AUTHORIZATION - 1;
      int newLimit = limit() + FIELD_SIZE_AUTHORIZATION;
      checkLimit(newLimit, maxLimit());
      buffer().putLong(limit(), value);
      lastFieldSet = INDEX_AUTHORIZATION;
      limit(newLimit);
      return this;
    }

    public Builder partitionId(int value) {
      assert lastFieldSet == INDEX_PARTITION_ID - 1;
      int newLimit = limit() + FIELD_SIZE_PARTITION_ID;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value);
      lastFieldSet = INDEX_PARTITION_ID;
      limit(newLimit);
      return this;
    }

    public Builder partitionOffset(long value) {
      assert lastFieldSet == INDEX_PARTITION_OFFSET - 1;
      int newLimit = limit() + FIELD_SIZE_PARTITION_OFFSET;
      checkLimit(newLimit, maxLimit());
      buffer().putLong(limit(), value);
      lastFieldSet = INDEX_PARTITION_OFFSET;
      limit(newLimit);
      return this;
    }

    public Builder deferred(int value) {
      assert lastFieldSet == INDEX_DEFERRED - 1;
      int newLimit = limit() + FIELD_SIZE_DEFERRED;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value);
      lastFieldSet = INDEX_DEFERRED;
      limit(newLimit);
      return this;
    }

    public Builder flags(int value) {
      if (value < 0) {
        throw new IllegalArgumentException(String.format("Value %d too low for field \"flags\"", value));
      }
      if (value > 0XFF) {
        throw new IllegalArgumentException(String.format("Value %d too high for field \"flags\"", value));
      }
      assert lastFieldSet == INDEX_FLAGS - 1;
      int newLimit = limit() + FIELD_SIZE_FLAGS;
      checkLimit(newLimit, maxLimit());
      buffer().putByte(limit(), (byte)(value & 0xFF));
      lastFieldSet = INDEX_FLAGS;
      limit(newLimit);
      return this;
    }

    public Builder reserved(int value) {
      if (lastFieldSet < INDEX_FLAGS) {
        flags(DEFAULT_FLAGS);
      }
      assert lastFieldSet == INDEX_RESERVED - 1;
      int newLimit = limit() + FIELD_SIZE_RESERVED;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value);
      lastFieldSet = INDEX_RESERVED;
      limit(newLimit);
      return this;
    }

    private Builder valueLength(int value) {
      int newLimit = limit() + FIELD_SIZE_VALUE_LENGTH;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value);
      dynamicOffsetValueLength = limit();
      limit(newLimit);
      return this;
    }

    private OctetsFW.Builder value() {
      valueLength(DEFAULT_VALUE_LENGTH);
      assert lastFieldSet == INDEX_VALUE - 1;
      return valueRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder value(OctetsFW value) {
      int size$;
      int newLimit;
      OctetsFW.Builder valueRW = value();
      if (value == null) {
        size$ = -1;
        newLimit = limit();
      } else {
        valueRW.set(value);
        newLimit = valueRW.build().limit();
        size$ = newLimit - limit();
      }
      limit(dynamicOffsetValueLength);
      valueLength(size$);
      limit(newLimit);
      lastFieldSet = INDEX_VALUE;
      return this;
    }

    public Builder value(Consumer<OctetsFW.Builder> mutator) {
      OctetsFW.Builder valueRW = value();
      mutator.accept(valueRW);
      int newLimit = valueRW.build().limit();
      int size$ = newLimit - limit();
      limit(dynamicOffsetValueLength);
      valueLength(size$);
      limit(newLimit);
      lastFieldSet = INDEX_VALUE;
      return this;
    }

    public Builder value(DirectBuffer buffer, int offset, int length) {
      OctetsFW.Builder valueRW = value();
      valueRW.set(buffer, offset, length);
      int newLimit = valueRW.build().limit();
      int size$ = newLimit - limit();
      limit(dynamicOffsetValueLength);
      valueLength(size$);
      limit(newLimit);
      lastFieldSet = INDEX_VALUE;
      return this;
    }

    @Override
    public Builder wrap(MutableDirectBuffer buffer, int offset, int maxLimit) {
      super.wrap(buffer, offset, maxLimit);
      dynamicOffsetCorrelationIdLength = -1;
      dynamicOffsetServiceLength = -1;
      dynamicOffsetMethodLength = -1;
      dynamicOffsetMetadataLength = -1;
      dynamicOffsetValueLength = -1;
      lastFieldSet = -1;
      limit(offset);
      return this;
    }

    @Override
    public Builder wrap(ArrayFW.Builder<?, ?, ?> array) {
      super.wrap(array);
      dynamicOffsetCorrelationIdLength = -1;
      dynamicOffsetServiceLength = -1;
      dynamicOffsetMethodLength = -1;
      dynamicOffsetMetadataLength = -1;
      dynamicOffsetValueLength = -1;
      lastFieldSet = -1;
      return this;
    }

    @Override
    public Builder rewrap() {
      super.rewrap();
      return this;
    }

    @Override
    public Builder set(GrpcQueueMessageFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public GrpcQueueMessageFW build() {
      if (lastFieldSet < INDEX_VALUE) {
        value(b -> { });
        int limit = limit();
        limit(dynamicOffsetValueLength);
        valueLength(-1);
        limit(limit);
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
