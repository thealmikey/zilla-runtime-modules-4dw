// TODO: license
package io.aklivity.zilla.runtime.catalog.filesystem.internal.types.event;

import io.aklivity.zilla.runtime.catalog.filesystem.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.catalog.filesystem.internal.types.Flyweight;
import io.aklivity.zilla.runtime.catalog.filesystem.internal.types.String16FW;
import java.nio.charset.StandardCharsets;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class FilesystemFileNotFoundExFW extends Flyweight {
  public static final int FIELD_OFFSET_COMPOSITE_ID = 0;

  private static final int FIELD_SIZE_COMPOSITE_ID = 8;

  public static final int FIELD_OFFSET_TYPE_ID = FIELD_OFFSET_COMPOSITE_ID + FIELD_SIZE_COMPOSITE_ID;

  private static final int FIELD_SIZE_TYPE_ID = 4;

  public static final int FIELD_OFFSET_LOCATION = FIELD_OFFSET_TYPE_ID + FIELD_SIZE_TYPE_ID;

  private final String16FW locationRO = new String16FW();

  public long compositeId() {
    return buffer().getLong(offset() + FIELD_OFFSET_COMPOSITE_ID);
  }

  public int typeId() {
    return buffer().getInt(offset() + FIELD_OFFSET_TYPE_ID);
  }

  public String16FW location() {
    return locationRO;
  }

  @Override
  public FilesystemFileNotFoundExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    locationRO.wrap(buffer, offset + FIELD_OFFSET_LOCATION, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public FilesystemFileNotFoundExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == locationRO.tryWrap(buffer, offset + FIELD_OFFSET_LOCATION, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return locationRO.limit();
  }

  @Override
  public String toString() {
    return String.format("FILESYSTEM_FILE_NOT_FOUND_EX [compositeId=%d, typeId=%d, location=%s]", compositeId(), typeId(), locationRO.asString());
  }

  public static final class Builder extends Flyweight.Builder<FilesystemFileNotFoundExFW> {
    private static final int INDEX_COMPOSITE_ID = 0;

    public static final long DEFAULT_COMPOSITE_ID = 0;

    private static final int INDEX_TYPE_ID = 1;

    private static final int INDEX_LOCATION = 2;

    private static final int FIELD_COUNT = 3;

    private final String16FW.Builder locationRW = new String16FW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new FilesystemFileNotFoundExFW());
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

    private String16FW.Builder location() {
      assert lastFieldSet == INDEX_LOCATION - 1;
      return locationRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder location(String value) {
      String16FW.Builder locationRW = location();
      locationRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_LOCATION;
      limit(locationRW.build().limit());
      return this;
    }

    public Builder location(String16FW value) {
      String16FW.Builder locationRW = location();
      locationRW.set(value);
      lastFieldSet = INDEX_LOCATION;
      limit(locationRW.build().limit());
      return this;
    }

    public Builder location(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder locationRW = location();
      locationRW.set(buffer, offset, length);
      lastFieldSet = INDEX_LOCATION;
      limit(locationRW.build().limit());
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
    public Builder set(FilesystemFileNotFoundExFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public FilesystemFileNotFoundExFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
