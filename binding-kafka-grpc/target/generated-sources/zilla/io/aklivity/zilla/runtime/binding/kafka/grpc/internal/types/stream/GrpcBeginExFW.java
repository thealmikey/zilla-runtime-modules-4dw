// TODO: license
package io.aklivity.zilla.runtime.binding.kafka.grpc.internal.types.stream;

import io.aklivity.zilla.runtime.binding.kafka.grpc.internal.types.Array32FW;
import io.aklivity.zilla.runtime.binding.kafka.grpc.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.kafka.grpc.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.kafka.grpc.internal.types.String16FW;
import java.nio.charset.StandardCharsets;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class GrpcBeginExFW extends Flyweight {
  public static final int FIELD_OFFSET_COMPOSITE_ID = 0;

  private static final int FIELD_SIZE_COMPOSITE_ID = 8;

  public static final int FIELD_OFFSET_TYPE_ID = FIELD_OFFSET_COMPOSITE_ID + FIELD_SIZE_COMPOSITE_ID;

  private static final int FIELD_SIZE_TYPE_ID = 4;

  public static final int FIELD_OFFSET_SCHEME = FIELD_OFFSET_TYPE_ID + FIELD_SIZE_TYPE_ID;

  public static final int FIELD_OFFSET_AUTHORITY = 0;

  public static final int FIELD_OFFSET_SERVICE = 0;

  public static final int FIELD_OFFSET_METHOD = 0;

  public static final int FIELD_OFFSET_METADATA = 0;

  private String16FW schemeRO = new String16FW();

  private String16FW authorityRO = new String16FW();

  private String16FW serviceRO = new String16FW();

  private String16FW methodRO = new String16FW();

  private final Array32FW<GrpcMetadataFW> metadataRO = new Array32FW<GrpcMetadataFW>(new GrpcMetadataFW());

  public long compositeId() {
    return buffer().getLong(offset() + FIELD_OFFSET_COMPOSITE_ID);
  }

  public int typeId() {
    return buffer().getInt(offset() + FIELD_OFFSET_TYPE_ID);
  }

  public String16FW scheme() {
    return schemeRO;
  }

  public String16FW authority() {
    return authorityRO;
  }

  public String16FW service() {
    return serviceRO;
  }

  public String16FW method() {
    return methodRO;
  }

  public Array32FW<GrpcMetadataFW> metadata() {
    return metadataRO;
  }

  @Override
  public GrpcBeginExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    schemeRO.wrap(buffer, offset + FIELD_OFFSET_SCHEME, maxLimit);
    authorityRO.wrap(buffer, schemeRO.limit() + FIELD_OFFSET_AUTHORITY, maxLimit);
    serviceRO.wrap(buffer, authorityRO.limit() + FIELD_OFFSET_SERVICE, maxLimit);
    methodRO.wrap(buffer, serviceRO.limit() + FIELD_OFFSET_METHOD, maxLimit);
    metadataRO.wrap(buffer, methodRO.limit() + FIELD_OFFSET_METADATA, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public GrpcBeginExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == schemeRO.tryWrap(buffer, offset + FIELD_OFFSET_SCHEME, maxLimit)) {
      return null;
    }
    if (null == authorityRO.tryWrap(buffer, schemeRO.limit() + FIELD_OFFSET_AUTHORITY, maxLimit)) {
      return null;
    }
    if (null == serviceRO.tryWrap(buffer, authorityRO.limit() + FIELD_OFFSET_SERVICE, maxLimit)) {
      return null;
    }
    if (null == methodRO.tryWrap(buffer, serviceRO.limit() + FIELD_OFFSET_METHOD, maxLimit)) {
      return null;
    }
    if (null == metadataRO.tryWrap(buffer, methodRO.limit() + FIELD_OFFSET_METADATA, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return metadataRO.limit();
  }

  @Override
  public String toString() {
    return String.format("GRPC_BEGIN_EX [compositeId=%d, typeId=%d, scheme=%s, authority=%s, service=%s, method=%s, metadata=%s]", compositeId(), typeId(), schemeRO.asString(), authorityRO.asString(), serviceRO.asString(), methodRO.asString(), metadata());
  }

  public static final class Builder extends Flyweight.Builder<GrpcBeginExFW> {
    private static final int INDEX_COMPOSITE_ID = 0;

    public static final long DEFAULT_COMPOSITE_ID = 0;

    private static final int INDEX_TYPE_ID = 1;

    private static final int INDEX_SCHEME = 2;

    public static final String DEFAULT_SCHEME = null;

    private static final int INDEX_AUTHORITY = 3;

    public static final String DEFAULT_AUTHORITY = null;

    private static final int INDEX_SERVICE = 4;

    public static final String DEFAULT_SERVICE = null;

    private static final int INDEX_METHOD = 5;

    public static final String DEFAULT_METHOD = null;

    private static final int INDEX_METADATA = 6;

    private static final int FIELD_COUNT = 7;

    private final String16FW.Builder schemeRW = new String16FW.Builder();

    private final String16FW.Builder authorityRW = new String16FW.Builder();

    private final String16FW.Builder serviceRW = new String16FW.Builder();

    private final String16FW.Builder methodRW = new String16FW.Builder();

    private final Array32FW.Builder<GrpcMetadataFW.Builder, GrpcMetadataFW> metadataRW = new Array32FW.Builder<GrpcMetadataFW.Builder, GrpcMetadataFW>(new GrpcMetadataFW.Builder(), new GrpcMetadataFW());

    private int lastFieldSet = -1;

    public Builder() {
      super(new GrpcBeginExFW());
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

    private String16FW.Builder scheme() {
      assert lastFieldSet == INDEX_SCHEME - 1;
      return schemeRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder scheme(String value) {
      String16FW.Builder schemeRW = scheme();
      schemeRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_SCHEME;
      limit(schemeRW.build().limit());
      return this;
    }

    public Builder scheme(String16FW value) {
      String16FW.Builder schemeRW = scheme();
      schemeRW.set(value);
      lastFieldSet = INDEX_SCHEME;
      limit(schemeRW.build().limit());
      return this;
    }

    public Builder scheme(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder schemeRW = scheme();
      schemeRW.set(buffer, offset, length);
      lastFieldSet = INDEX_SCHEME;
      limit(schemeRW.build().limit());
      return this;
    }

    private String16FW.Builder authority() {
      if (lastFieldSet < INDEX_SCHEME) {
        scheme((String) null);
      }
      assert lastFieldSet == INDEX_AUTHORITY - 1;
      return authorityRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder authority(String value) {
      String16FW.Builder authorityRW = authority();
      authorityRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_AUTHORITY;
      limit(authorityRW.build().limit());
      return this;
    }

    public Builder authority(String16FW value) {
      String16FW.Builder authorityRW = authority();
      authorityRW.set(value);
      lastFieldSet = INDEX_AUTHORITY;
      limit(authorityRW.build().limit());
      return this;
    }

    public Builder authority(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder authorityRW = authority();
      authorityRW.set(buffer, offset, length);
      lastFieldSet = INDEX_AUTHORITY;
      limit(authorityRW.build().limit());
      return this;
    }

    private String16FW.Builder service() {
      if (lastFieldSet < INDEX_AUTHORITY) {
        authority((String) null);
      }
      assert lastFieldSet == INDEX_SERVICE - 1;
      return serviceRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder service(String value) {
      String16FW.Builder serviceRW = service();
      serviceRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_SERVICE;
      limit(serviceRW.build().limit());
      return this;
    }

    public Builder service(String16FW value) {
      String16FW.Builder serviceRW = service();
      serviceRW.set(value);
      lastFieldSet = INDEX_SERVICE;
      limit(serviceRW.build().limit());
      return this;
    }

    public Builder service(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder serviceRW = service();
      serviceRW.set(buffer, offset, length);
      lastFieldSet = INDEX_SERVICE;
      limit(serviceRW.build().limit());
      return this;
    }

    private String16FW.Builder method() {
      if (lastFieldSet < INDEX_SERVICE) {
        service((String) null);
      }
      assert lastFieldSet == INDEX_METHOD - 1;
      return methodRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder method(String value) {
      String16FW.Builder methodRW = method();
      methodRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_METHOD;
      limit(methodRW.build().limit());
      return this;
    }

    public Builder method(String16FW value) {
      String16FW.Builder methodRW = method();
      methodRW.set(value);
      lastFieldSet = INDEX_METHOD;
      limit(methodRW.build().limit());
      return this;
    }

    public Builder method(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder methodRW = method();
      methodRW.set(buffer, offset, length);
      lastFieldSet = INDEX_METHOD;
      limit(methodRW.build().limit());
      return this;
    }

    public Builder metadata(
        Consumer<Array32FW.Builder<GrpcMetadataFW.Builder, GrpcMetadataFW>> mutator) {
      if (lastFieldSet < INDEX_METHOD) {
        method((String) null);
      }
      assert lastFieldSet == INDEX_METADATA - 1;
      Array32FW.Builder<GrpcMetadataFW.Builder, GrpcMetadataFW> metadataRW = this.metadataRW.wrap(buffer(), limit(), maxLimit());
      mutator.accept(metadataRW);
      limit(metadataRW.build().limit());
      lastFieldSet = INDEX_METADATA;
      return this;
    }

    public Builder metadata(Array32FW<GrpcMetadataFW> field) {
      if (lastFieldSet < INDEX_METHOD) {
        method((String) null);
      }
      assert lastFieldSet == INDEX_METADATA - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_METADATA;
      return this;
    }

    public Builder metadataItem(Consumer<GrpcMetadataFW.Builder> mutator) {
      if (lastFieldSet < INDEX_METHOD) {
        method((String) null);
      }
      assert lastFieldSet >= INDEX_METADATA - 1;
      if (lastFieldSet < INDEX_METADATA) {
        metadataRW.wrap(buffer(), limit(), maxLimit());
      }
      metadataRW.item(mutator);
      limit(metadataRW.build().limit());
      lastFieldSet = INDEX_METADATA;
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
    public Builder set(GrpcBeginExFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public GrpcBeginExFW build() {
      if (lastFieldSet < INDEX_METADATA) {
        metadata(b -> { });
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
