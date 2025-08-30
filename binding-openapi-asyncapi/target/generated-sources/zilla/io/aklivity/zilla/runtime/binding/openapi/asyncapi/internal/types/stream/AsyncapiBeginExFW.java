// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.stream;

import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.OctetsFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.String16FW;
import java.nio.charset.StandardCharsets;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class AsyncapiBeginExFW extends Flyweight {
  public static final int FIELD_OFFSET_COMPOSITE_ID = 0;

  private static final int FIELD_SIZE_COMPOSITE_ID = 8;

  public static final int FIELD_OFFSET_TYPE_ID = FIELD_OFFSET_COMPOSITE_ID + FIELD_SIZE_COMPOSITE_ID;

  private static final int FIELD_SIZE_TYPE_ID = 4;

  public static final int FIELD_OFFSET_API_ID = FIELD_OFFSET_TYPE_ID + FIELD_SIZE_TYPE_ID;

  private static final int FIELD_SIZE_API_ID = 8;

  public static final int FIELD_OFFSET_OPERATION_ID = FIELD_OFFSET_API_ID + FIELD_SIZE_API_ID;

  public static final int FIELD_OFFSET_EXTENSION = 0;

  private String16FW operationIdRO = new String16FW();

  private final OctetsFW extensionRO = new OctetsFW();

  public long compositeId() {
    return buffer().getLong(offset() + FIELD_OFFSET_COMPOSITE_ID);
  }

  public int typeId() {
    return buffer().getInt(offset() + FIELD_OFFSET_TYPE_ID);
  }

  public long apiId() {
    return buffer().getLong(offset() + FIELD_OFFSET_API_ID);
  }

  public String16FW operationId() {
    return operationIdRO;
  }

  public OctetsFW extension() {
    return extensionRO;
  }

  @Override
  public AsyncapiBeginExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    operationIdRO.wrap(buffer, offset + FIELD_OFFSET_OPERATION_ID, maxLimit);
    extensionRO.wrap(buffer, operationIdRO.limit() + FIELD_OFFSET_EXTENSION, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public AsyncapiBeginExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == operationIdRO.tryWrap(buffer, offset + FIELD_OFFSET_OPERATION_ID, maxLimit)) {
      return null;
    }
    if (null == extensionRO.tryWrap(buffer, operationIdRO.limit() + FIELD_OFFSET_EXTENSION, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return extensionRO.limit();
  }

  @Override
  public String toString() {
    return String.format("ASYNCAPI_BEGIN_EX [compositeId=%d, typeId=%d, apiId=%d, operationId=%s, extension=%s]", compositeId(), typeId(), apiId(), operationIdRO.asString(), extension());
  }

  public static final class Builder extends Flyweight.Builder<AsyncapiBeginExFW> {
    private static final int INDEX_COMPOSITE_ID = 0;

    public static final long DEFAULT_COMPOSITE_ID = 0;

    private static final int INDEX_TYPE_ID = 1;

    private static final int INDEX_API_ID = 2;

    public static final long DEFAULT_API_ID = 0;

    private static final int INDEX_OPERATION_ID = 3;

    public static final String DEFAULT_OPERATION_ID = null;

    private static final int INDEX_EXTENSION = 4;

    private static final int FIELD_COUNT = 5;

    private final String16FW.Builder operationIdRW = new String16FW.Builder();

    private final OctetsFW.Builder extensionRW = new OctetsFW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new AsyncapiBeginExFW());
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

    public Builder apiId(long value) {
      assert lastFieldSet == INDEX_API_ID - 1;
      int newLimit = limit() + FIELD_SIZE_API_ID;
      checkLimit(newLimit, maxLimit());
      buffer().putLong(limit(), value);
      lastFieldSet = INDEX_API_ID;
      limit(newLimit);
      return this;
    }

    private String16FW.Builder operationId() {
      if (lastFieldSet < INDEX_API_ID) {
        apiId(DEFAULT_API_ID);
      }
      assert lastFieldSet == INDEX_OPERATION_ID - 1;
      return operationIdRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder operationId(String value) {
      String16FW.Builder operationIdRW = operationId();
      operationIdRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_OPERATION_ID;
      limit(operationIdRW.build().limit());
      return this;
    }

    public Builder operationId(String16FW value) {
      String16FW.Builder operationIdRW = operationId();
      operationIdRW.set(value);
      lastFieldSet = INDEX_OPERATION_ID;
      limit(operationIdRW.build().limit());
      return this;
    }

    public Builder operationId(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder operationIdRW = operationId();
      operationIdRW.set(buffer, offset, length);
      lastFieldSet = INDEX_OPERATION_ID;
      limit(operationIdRW.build().limit());
      return this;
    }

    private OctetsFW.Builder extension() {
      if (lastFieldSet < INDEX_OPERATION_ID) {
        operationId((String) null);
      }
      assert lastFieldSet == INDEX_EXTENSION - 1;
      return extensionRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder extension(OctetsFW value) {
      OctetsFW.Builder extensionRW = extension();
      extensionRW.set(value);
      limit(extensionRW.build().limit());
      lastFieldSet = INDEX_EXTENSION;
      return this;
    }

    public Builder extension(Consumer<OctetsFW.Builder> mutator) {
      OctetsFW.Builder extensionRW = extension();
      mutator.accept(extensionRW);
      limit(extensionRW.build().limit());
      lastFieldSet = INDEX_EXTENSION;
      return this;
    }

    public Builder extension(DirectBuffer buffer, int offset, int length) {
      OctetsFW.Builder extensionRW = extension();
      extensionRW.set(buffer, offset, length);
      limit(extensionRW.build().limit());
      lastFieldSet = INDEX_EXTENSION;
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
    public Builder set(AsyncapiBeginExFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public AsyncapiBeginExFW build() {
      if (lastFieldSet < INDEX_EXTENSION) {
        extension(b -> { });
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
