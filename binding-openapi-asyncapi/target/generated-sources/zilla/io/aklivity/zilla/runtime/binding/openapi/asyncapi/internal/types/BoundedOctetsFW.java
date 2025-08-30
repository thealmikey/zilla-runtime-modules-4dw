// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types;

import org.agrona.DirectBuffer;

public abstract class BoundedOctetsFW extends Flyweight {
  public abstract DirectBuffer value();

  public abstract <T> T get(Flyweight.Visitor<T> visitor);

  public abstract int length();

  public abstract static class Builder<T extends BoundedOctetsFW> extends Flyweight.Builder<T> {
    public Builder(T flyweight) {
      super(flyweight);
    }

    public abstract Builder<T> set(BoundedOctetsFW value);

    public abstract Builder<T> set(DirectBuffer value, int offset, int length);

    public abstract Builder<T> set(byte[] value);
  }
}
