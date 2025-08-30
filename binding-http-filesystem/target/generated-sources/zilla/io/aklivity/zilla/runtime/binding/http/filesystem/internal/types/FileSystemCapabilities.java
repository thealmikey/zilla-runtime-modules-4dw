// TODO: license
package io.aklivity.zilla.runtime.binding.http.filesystem.internal.types;

public enum FileSystemCapabilities {
  CREATE_DIRECTORY,

  CREATE_FILE,

  DELETE_DIRECTORY,

  DELETE_FILE,

  READ_DIRECTORY,

  READ_FILE,

  READ_FILE_CHANGES,

  READ_METADATA,

  WRITE_FILE;

  public static FileSystemCapabilities valueOf(int ordinal) {
    switch (ordinal) {
      case 0: {
        return CREATE_DIRECTORY;
      }
      case 1: {
        return CREATE_FILE;
      }
      case 2: {
        return DELETE_DIRECTORY;
      }
      case 3: {
        return DELETE_FILE;
      }
      case 4: {
        return READ_DIRECTORY;
      }
      case 5: {
        return READ_FILE;
      }
      case 6: {
        return READ_FILE_CHANGES;
      }
      case 7: {
        return READ_METADATA;
      }
      case 8: {
        return WRITE_FILE;
      }
    }
    return null;
  }
}
