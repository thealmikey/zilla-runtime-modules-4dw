// TODO: license
package io.aklivity.zilla.runtime.catalog.filesystem.internal.types.event;

public enum FilesystemEventType {
  FILE_NOT_FOUND(1);

  private final int value;

  FilesystemEventType(int value) {
    this.value = value;
  }

  public int value() {
    return value;
  }

  public static FilesystemEventType valueOf(int value) {
    switch (value) {
      case 1: {
        return FILE_NOT_FOUND;
      }
    }
    return null;
  }
}
