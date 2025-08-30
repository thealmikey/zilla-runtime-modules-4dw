// TODO: license
package io.aklivity.zilla.runtime.catalog.filesystem.internal.types.event;

import io.aklivity.zilla.runtime.catalog.filesystem.internal.types.Flyweight;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class FilesystemEventExFW extends Flyweight {
  public static final FilesystemEventType KIND_FILE_NOT_FOUND = FilesystemEventType.FILE_NOT_FOUND;

  private final FilesystemEventTypeFW filesystemEventTypeRO = new FilesystemEventTypeFW();

  private FilesystemFileNotFoundExFW fileNotFoundRO;

  public FilesystemEventType kind() {
    return filesystemEventTypeRO.get();
  }

  public FilesystemFileNotFoundExFW fileNotFound() {
    if (fileNotFoundRO == null) {
      fileNotFoundRO = new FilesystemFileNotFoundExFW();
    }
    return fileNotFoundRO;
  }

  @Override
  public FilesystemEventExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (super.tryWrap(buffer, offset, maxLimit) == null) {
      return null;
    }
    final FilesystemEventTypeFW filesystemEventType = filesystemEventTypeRO.tryWrap(buffer, offset, maxLimit);
    if (filesystemEventType == null) {
      return null;
    }
    switch (kind()) {
      case FILE_NOT_FOUND: {
        if (fileNotFound().tryWrap(buffer, offset + filesystemEventType.sizeof(), maxLimit) == null) {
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
  public FilesystemEventExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    final FilesystemEventTypeFW filesystemEventType = filesystemEventTypeRO.wrap(buffer, offset, maxLimit);
    switch (kind()) {
      case FILE_NOT_FOUND: {
        fileNotFound().wrap(buffer, offset + filesystemEventType.sizeof(), maxLimit);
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
      case FILE_NOT_FOUND: {
        return fileNotFound().limit();
      }
      default: {
        return offset();
      }
    }
  }

  @Override
  public String toString() {
    switch (kind()) {
      case FILE_NOT_FOUND: {
        return String.format("FILESYSTEM_EVENT_EX [fileNotFound=%s]", fileNotFound());
      }
      default: {
        return String.format("FILESYSTEM_EVENT_EX [unknown]");
      }
    }
  }

  public static final class Builder extends Flyweight.Builder<FilesystemEventExFW> {
    private final FilesystemEventTypeFW.Builder filesystemEventTypeRW = new FilesystemEventTypeFW.Builder();

    private FilesystemFileNotFoundExFW.Builder fileNotFoundRW;

    public Builder() {
      super(new FilesystemEventExFW());
    }

    public Builder kind(FilesystemEventType value) {
      filesystemEventTypeRW.wrap(buffer(), offset(), maxLimit());
      filesystemEventTypeRW.set(value);
      limit(filesystemEventTypeRW.build().limit());
      return this;
    }

    private FilesystemFileNotFoundExFW.Builder fileNotFound() {
      if (fileNotFoundRW == null) {
        fileNotFoundRW = new FilesystemFileNotFoundExFW.Builder();
      }
      return fileNotFoundRW.wrap(buffer(), offset() + filesystemEventTypeRW.sizeof(), maxLimit());
    }

    public Builder fileNotFound(Consumer<FilesystemFileNotFoundExFW.Builder> mutator) {
      kind(KIND_FILE_NOT_FOUND);
      FilesystemFileNotFoundExFW.Builder fileNotFound = fileNotFound();
      mutator.accept(fileNotFound);
      limit(fileNotFound.build().limit());
      return this;
    }

    public Builder fileNotFound(FilesystemFileNotFoundExFW field) {
      kind(KIND_FILE_NOT_FOUND);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    public Builder wrap(MutableDirectBuffer buffer, int offset, int maxLimit) {
      super.wrap(buffer, offset, maxLimit);
      return this;
    }
  }
}
