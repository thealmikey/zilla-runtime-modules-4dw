// TODO: license
package io.aklivity.zilla.runtime.binding.http.filesystem.internal.types.stream;

import io.aklivity.zilla.runtime.binding.http.filesystem.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.http.filesystem.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.http.filesystem.internal.types.String16FW;
import java.nio.charset.StandardCharsets;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class FileSystemBeginExFW extends Flyweight {
  public static final int FIELD_OFFSET_COMPOSITE_ID = 0;

  private static final int FIELD_SIZE_COMPOSITE_ID = 8;

  public static final int FIELD_OFFSET_TYPE_ID = FIELD_OFFSET_COMPOSITE_ID + FIELD_SIZE_COMPOSITE_ID;

  private static final int FIELD_SIZE_TYPE_ID = 4;

  public static final int FIELD_OFFSET_CAPABILITIES = FIELD_OFFSET_TYPE_ID + FIELD_SIZE_TYPE_ID;

  private static final int FIELD_SIZE_CAPABILITIES = 4;

  public static final int FIELD_OFFSET_DIRECTORY = FIELD_OFFSET_CAPABILITIES + FIELD_SIZE_CAPABILITIES;

  public static final int FIELD_OFFSET_PATH = 0;

  public static final int FIELD_OFFSET_TYPE = 0;

  public static final int FIELD_OFFSET_PAYLOAD_SIZE = 0;

  private static final int FIELD_SIZE_PAYLOAD_SIZE = 8;

  public static final int FIELD_OFFSET_TAG = FIELD_OFFSET_PAYLOAD_SIZE + FIELD_SIZE_PAYLOAD_SIZE;

  public static final int FIELD_OFFSET_TIMEOUT = 0;

  private static final int FIELD_SIZE_TIMEOUT = 8;

  private String16FW directoryRO = new String16FW();

  private String16FW pathRO = new String16FW();

  private String16FW typeRO = new String16FW();

  private String16FW tagRO = new String16FW();

  public long compositeId() {
    return buffer().getLong(offset() + FIELD_OFFSET_COMPOSITE_ID);
  }

  public int typeId() {
    return buffer().getInt(offset() + FIELD_OFFSET_TYPE_ID);
  }

  public int capabilities() {
    return buffer().getInt(offset() + FIELD_OFFSET_CAPABILITIES);
  }

  public String16FW directory() {
    return directoryRO;
  }

  public String16FW path() {
    return pathRO;
  }

  public String16FW type() {
    return typeRO;
  }

  public long payloadSize() {
    return buffer().getLong(typeRO.limit() + FIELD_OFFSET_PAYLOAD_SIZE);
  }

  public String16FW tag() {
    return tagRO;
  }

  public long timeout() {
    return buffer().getLong(tagRO.limit() + FIELD_OFFSET_TIMEOUT);
  }

  @Override
  public FileSystemBeginExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    directoryRO.wrap(buffer, offset + FIELD_OFFSET_DIRECTORY, maxLimit);
    pathRO.wrap(buffer, directoryRO.limit() + FIELD_OFFSET_PATH, maxLimit);
    typeRO.wrap(buffer, pathRO.limit() + FIELD_OFFSET_TYPE, maxLimit);
    tagRO.wrap(buffer, typeRO.limit() + FIELD_OFFSET_TAG, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public FileSystemBeginExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == directoryRO.tryWrap(buffer, offset + FIELD_OFFSET_DIRECTORY, maxLimit)) {
      return null;
    }
    if (null == pathRO.tryWrap(buffer, directoryRO.limit() + FIELD_OFFSET_PATH, maxLimit)) {
      return null;
    }
    if (null == typeRO.tryWrap(buffer, pathRO.limit() + FIELD_OFFSET_TYPE, maxLimit)) {
      return null;
    }
    if (null == tagRO.tryWrap(buffer, typeRO.limit() + FIELD_OFFSET_TAG, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return tagRO.limit() + FIELD_OFFSET_TIMEOUT + FIELD_SIZE_TIMEOUT;
  }

  @Override
  public String toString() {
    return String.format("FILE_SYSTEM_BEGIN_EX [compositeId=%d, typeId=%d, capabilities=%d, directory=%s, path=%s, type=%s, payloadSize=%d, tag=%s, timeout=%d]", compositeId(), typeId(), capabilities(), directoryRO.asString(), pathRO.asString(), typeRO.asString(), payloadSize(), tagRO.asString(), timeout());
  }

  public static final class Builder extends Flyweight.Builder<FileSystemBeginExFW> {
    private static final int INDEX_COMPOSITE_ID = 0;

    public static final long DEFAULT_COMPOSITE_ID = 0;

    private static final int INDEX_TYPE_ID = 1;

    private static final int INDEX_CAPABILITIES = 2;

    public static final int DEFAULT_CAPABILITIES = 3;

    private static final int INDEX_DIRECTORY = 3;

    public static final String DEFAULT_DIRECTORY = null;

    private static final int INDEX_PATH = 4;

    public static final String DEFAULT_PATH = null;

    private static final int INDEX_TYPE = 5;

    public static final String DEFAULT_TYPE = null;

    private static final int INDEX_PAYLOAD_SIZE = 6;

    public static final long DEFAULT_PAYLOAD_SIZE = -1;

    private static final int INDEX_TAG = 7;

    public static final String DEFAULT_TAG = null;

    private static final int INDEX_TIMEOUT = 8;

    public static final long DEFAULT_TIMEOUT = 0;

    private static final int FIELD_COUNT = 9;

    private final String16FW.Builder directoryRW = new String16FW.Builder();

    private final String16FW.Builder pathRW = new String16FW.Builder();

    private final String16FW.Builder typeRW = new String16FW.Builder();

    private final String16FW.Builder tagRW = new String16FW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new FileSystemBeginExFW());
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

    public Builder capabilities(int value) {
      assert lastFieldSet == INDEX_CAPABILITIES - 1;
      int newLimit = limit() + FIELD_SIZE_CAPABILITIES;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value);
      lastFieldSet = INDEX_CAPABILITIES;
      limit(newLimit);
      return this;
    }

    private String16FW.Builder directory() {
      if (lastFieldSet < INDEX_CAPABILITIES) {
        capabilities(DEFAULT_CAPABILITIES);
      }
      assert lastFieldSet == INDEX_DIRECTORY - 1;
      return directoryRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder directory(String value) {
      String16FW.Builder directoryRW = directory();
      directoryRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_DIRECTORY;
      limit(directoryRW.build().limit());
      return this;
    }

    public Builder directory(String16FW value) {
      String16FW.Builder directoryRW = directory();
      directoryRW.set(value);
      lastFieldSet = INDEX_DIRECTORY;
      limit(directoryRW.build().limit());
      return this;
    }

    public Builder directory(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder directoryRW = directory();
      directoryRW.set(buffer, offset, length);
      lastFieldSet = INDEX_DIRECTORY;
      limit(directoryRW.build().limit());
      return this;
    }

    private String16FW.Builder path() {
      if (lastFieldSet < INDEX_DIRECTORY) {
        directory((String) null);
      }
      assert lastFieldSet == INDEX_PATH - 1;
      return pathRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder path(String value) {
      String16FW.Builder pathRW = path();
      pathRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_PATH;
      limit(pathRW.build().limit());
      return this;
    }

    public Builder path(String16FW value) {
      String16FW.Builder pathRW = path();
      pathRW.set(value);
      lastFieldSet = INDEX_PATH;
      limit(pathRW.build().limit());
      return this;
    }

    public Builder path(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder pathRW = path();
      pathRW.set(buffer, offset, length);
      lastFieldSet = INDEX_PATH;
      limit(pathRW.build().limit());
      return this;
    }

    private String16FW.Builder type() {
      if (lastFieldSet < INDEX_PATH) {
        path((String) null);
      }
      assert lastFieldSet == INDEX_TYPE - 1;
      return typeRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder type(String value) {
      String16FW.Builder typeRW = type();
      typeRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_TYPE;
      limit(typeRW.build().limit());
      return this;
    }

    public Builder type(String16FW value) {
      String16FW.Builder typeRW = type();
      typeRW.set(value);
      lastFieldSet = INDEX_TYPE;
      limit(typeRW.build().limit());
      return this;
    }

    public Builder type(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder typeRW = type();
      typeRW.set(buffer, offset, length);
      lastFieldSet = INDEX_TYPE;
      limit(typeRW.build().limit());
      return this;
    }

    public Builder payloadSize(long value) {
      if (lastFieldSet < INDEX_TYPE) {
        type((String) null);
      }
      assert lastFieldSet == INDEX_PAYLOAD_SIZE - 1;
      int newLimit = limit() + FIELD_SIZE_PAYLOAD_SIZE;
      checkLimit(newLimit, maxLimit());
      buffer().putLong(limit(), value);
      lastFieldSet = INDEX_PAYLOAD_SIZE;
      limit(newLimit);
      return this;
    }

    private String16FW.Builder tag() {
      if (lastFieldSet < INDEX_PAYLOAD_SIZE) {
        payloadSize(DEFAULT_PAYLOAD_SIZE);
      }
      assert lastFieldSet == INDEX_TAG - 1;
      return tagRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder tag(String value) {
      String16FW.Builder tagRW = tag();
      tagRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_TAG;
      limit(tagRW.build().limit());
      return this;
    }

    public Builder tag(String16FW value) {
      String16FW.Builder tagRW = tag();
      tagRW.set(value);
      lastFieldSet = INDEX_TAG;
      limit(tagRW.build().limit());
      return this;
    }

    public Builder tag(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder tagRW = tag();
      tagRW.set(buffer, offset, length);
      lastFieldSet = INDEX_TAG;
      limit(tagRW.build().limit());
      return this;
    }

    public Builder timeout(long value) {
      if (lastFieldSet < INDEX_TAG) {
        tag((String) null);
      }
      assert lastFieldSet == INDEX_TIMEOUT - 1;
      int newLimit = limit() + FIELD_SIZE_TIMEOUT;
      checkLimit(newLimit, maxLimit());
      buffer().putLong(limit(), value);
      lastFieldSet = INDEX_TIMEOUT;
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
    public Builder set(FileSystemBeginExFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public FileSystemBeginExFW build() {
      if (lastFieldSet < INDEX_TIMEOUT) {
        timeout(DEFAULT_TIMEOUT);
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
