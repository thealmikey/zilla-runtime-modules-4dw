// TODO: license
package io.aklivity.zilla.runtime.binding.http.filesystem.internal.types.stream;

public enum FileSystemError {
  FILE_NOT_FOUND,

  FILE_EXISTS,

  FILE_MODIFIED,

  FILE_TAG_MISSING,

  DIRECTORY_EXISTS,

  DIRECTORY_NOT_FOUND,

  DIRECTORY_NOT_EMPTY;

  public static FileSystemError valueOf(int ordinal) {
    switch (ordinal) {
      case 0: {
        return FILE_NOT_FOUND;
      }
      case 1: {
        return FILE_EXISTS;
      }
      case 2: {
        return FILE_MODIFIED;
      }
      case 3: {
        return FILE_TAG_MISSING;
      }
      case 4: {
        return DIRECTORY_EXISTS;
      }
      case 5: {
        return DIRECTORY_NOT_FOUND;
      }
      case 6: {
        return DIRECTORY_NOT_EMPTY;
      }
    }
    return null;
  }
}
