// TODO: license
package io.aklivity.zilla.runtime.binding.grpc.kafka.internal.types.stream;

public enum GrpcType {
  TEXT,

  BASE64;

  public static GrpcType valueOf(int ordinal) {
    switch (ordinal) {
      case 0: {
        return TEXT;
      }
      case 1: {
        return BASE64;
      }
    }
    return null;
  }
}
