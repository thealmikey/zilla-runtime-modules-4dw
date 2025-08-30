// TODO: license
package io.aklivity.zilla.runtime.binding.http.filesystem.internal.types.stream;

import io.aklivity.zilla.runtime.binding.http.filesystem.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.http.filesystem.internal.types.Flyweight;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class FileSystemResetExFW extends Flyweight {
  public static final int FIELD_OFFSET_COMPOSITE_ID = 0;

  private static final int FIELD_SIZE_COMPOSITE_ID = 8;

  public static final int FIELD_OFFSET_TYPE_ID = FIELD_OFFSET_COMPOSITE_ID + FIELD_SIZE_COMPOSITE_ID;

  private static final int FIELD_SIZE_TYPE_ID = 4;

  public static final int FIELD_OFFSET_ERROR = FIELD_OFFSET_TYPE_ID + FIELD_SIZE_TYPE_ID;

  private final FileSystemErrorFW errorRO = new FileSystemErrorFW();

  public long compositeId() {
    return buffer().getLong(offset() + FIELD_OFFSET_COMPOSITE_ID);
  }

  public int typeId() {
    return buffer().getInt(offset() + FIELD_OFFSET_TYPE_ID);
  }

  public FileSystemErrorFW error() {
    return errorRO;
  }

  @Override
  public FileSystemResetExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    errorRO.wrap(buffer, offset + FIELD_OFFSET_ERROR, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public FileSystemResetExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == errorRO.tryWrap(buffer, offset + FIELD_OFFSET_ERROR, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return errorRO.limit();
  }

  @Override
  public String toString() {
    return String.format("FILE_SYSTEM_RESET_EX [compositeId=%d, typeId=%d, error=%s]", compositeId(), typeId(), error());
  }

  public static final class Builder extends Flyweight.Builder<FileSystemResetExFW> {
    private static final int INDEX_COMPOSITE_ID = 0;

    public static final long DEFAULT_COMPOSITE_ID = 0;

    private static final int INDEX_TYPE_ID = 1;

    private static final int INDEX_ERROR = 2;

    private static final int FIELD_COUNT = 3;

    private final FileSystemErrorFW.Builder errorRW = new FileSystemErrorFW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new FileSystemResetExFW());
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

    public Builder error(Consumer<FileSystemErrorFW.Builder> mutator) {
      assert lastFieldSet == INDEX_ERROR - 1;
      FileSystemErrorFW.Builder errorRW = this.errorRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(errorRW);
      limit(errorRW.build().limit());
      lastFieldSet = INDEX_ERROR;
      return this;
    }

    public Builder error(FileSystemErrorFW field) {
      assert lastFieldSet == INDEX_ERROR - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_ERROR;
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
    public Builder set(FileSystemResetExFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public FileSystemResetExFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
