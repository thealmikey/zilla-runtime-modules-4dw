// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.stream;

import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.OctetsFW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.String16FW;
import io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.Varint32FW;
import java.nio.charset.StandardCharsets;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class KafkaGroupBeginExFW extends Flyweight {
  public static final int FIELD_OFFSET_GROUP_ID = 0;

  public static final int FIELD_OFFSET_PROTOCOL = 0;

  public static final int FIELD_OFFSET_INSTANCE_ID = 0;

  public static final int FIELD_OFFSET_HOST = 0;

  public static final int FIELD_OFFSET_PORT = 0;

  private static final int FIELD_SIZE_PORT = 4;

  public static final int FIELD_OFFSET_TIMEOUT = FIELD_OFFSET_PORT + FIELD_SIZE_PORT;

  private static final int FIELD_SIZE_TIMEOUT = 4;

  public static final int FIELD_OFFSET_METADATA_LEN = FIELD_OFFSET_TIMEOUT + FIELD_SIZE_TIMEOUT;

  public static final int FIELD_OFFSET_METADATA = 0;

  private final String16FW groupIdRO = new String16FW();

  private final String16FW protocolRO = new String16FW();

  private String16FW instanceIdRO = new String16FW();

  private String16FW hostRO = new String16FW();

  private final Varint32FW metadataLenRO = new Varint32FW();

  private OctetsFW metadataRO = new OctetsFW();

  public String16FW groupId() {
    return groupIdRO;
  }

  public String16FW protocol() {
    return protocolRO;
  }

  public String16FW instanceId() {
    return instanceIdRO;
  }

  public String16FW host() {
    return hostRO;
  }

  public int port() {
    return buffer().getInt(hostRO.limit() + FIELD_OFFSET_PORT);
  }

  public int timeout() {
    return buffer().getInt(hostRO.limit() + FIELD_OFFSET_TIMEOUT);
  }

  public int metadataLen() {
    return metadataLenRO.value();
  }

  public OctetsFW metadata() {
    return metadataLen() == -1 ? null : metadataRO;
  }

  @Override
  public KafkaGroupBeginExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    groupIdRO.wrap(buffer, offset + FIELD_OFFSET_GROUP_ID, maxLimit);
    protocolRO.wrap(buffer, groupIdRO.limit() + FIELD_OFFSET_PROTOCOL, maxLimit);
    instanceIdRO.wrap(buffer, protocolRO.limit() + FIELD_OFFSET_INSTANCE_ID, maxLimit);
    hostRO.wrap(buffer, instanceIdRO.limit() + FIELD_OFFSET_HOST, maxLimit);
    metadataLenRO.wrap(buffer, hostRO.limit() + FIELD_OFFSET_METADATA_LEN, maxLimit);
    metadataRO.wrap(buffer, metadataLenRO.limit() + FIELD_OFFSET_METADATA, metadataLenRO.limit() + FIELD_OFFSET_METADATA + ((int) metadataLen() == -1 ? 0 : (int) metadataLen()));
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public KafkaGroupBeginExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == groupIdRO.tryWrap(buffer, offset + FIELD_OFFSET_GROUP_ID, maxLimit)) {
      return null;
    }
    if (null == protocolRO.tryWrap(buffer, groupIdRO.limit() + FIELD_OFFSET_PROTOCOL, maxLimit)) {
      return null;
    }
    if (null == instanceIdRO.tryWrap(buffer, protocolRO.limit() + FIELD_OFFSET_INSTANCE_ID, maxLimit)) {
      return null;
    }
    if (null == hostRO.tryWrap(buffer, instanceIdRO.limit() + FIELD_OFFSET_HOST, maxLimit)) {
      return null;
    }
    if (null == metadataLenRO.tryWrap(buffer, hostRO.limit() + FIELD_OFFSET_METADATA_LEN, maxLimit)) {
      return null;
    }
    int limit;
    limit = metadataLenRO.limit() + FIELD_OFFSET_METADATA + ((int) metadataLen() == -1 ? 0 : (int) metadataLen()) ;
    if (limit > maxLimit || null == metadataRO.tryWrap(buffer, metadataLenRO.limit() + FIELD_OFFSET_METADATA, limit)) {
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
    return String.format("KAFKA_GROUP_BEGIN_EX [groupId=%s, protocol=%s, instanceId=%s, host=%s, port=%d, timeout=%d, metadataLen=%s, metadata=%s]", groupIdRO.asString(), protocolRO.asString(), instanceIdRO.asString(), hostRO.asString(), port(), timeout(), metadataLen(), metadata());
  }

  public static final class Builder extends Flyweight.Builder<KafkaGroupBeginExFW> {
    private static final int INDEX_GROUP_ID = 0;

    private static final int INDEX_PROTOCOL = 1;

    private static final int INDEX_INSTANCE_ID = 2;

    public static final String DEFAULT_INSTANCE_ID = null;

    private static final int INDEX_HOST = 3;

    public static final String DEFAULT_HOST = null;

    private static final int INDEX_PORT = 4;

    public static final int DEFAULT_PORT = 0;

    private static final int INDEX_TIMEOUT = 5;

    private static final int INDEX_METADATA_LEN = 6;

    public static final int DEFAULT_METADATA_LEN = 0;

    private static final int INDEX_METADATA = 7;

    private static final int FIELD_COUNT = 8;

    private final String16FW.Builder groupIdRW = new String16FW.Builder();

    private final String16FW.Builder protocolRW = new String16FW.Builder();

    private final String16FW.Builder instanceIdRW = new String16FW.Builder();

    private final String16FW.Builder hostRW = new String16FW.Builder();

    private int dynamicValueMetadataLen;

    private final Varint32FW.Builder metadataLenRW = new Varint32FW.Builder();

    private final OctetsFW.Builder metadataRW = new OctetsFW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new KafkaGroupBeginExFW());
    }

    private String16FW.Builder groupId() {
      assert lastFieldSet == INDEX_GROUP_ID - 1;
      return groupIdRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder groupId(String value) {
      String16FW.Builder groupIdRW = groupId();
      groupIdRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_GROUP_ID;
      limit(groupIdRW.build().limit());
      return this;
    }

    public Builder groupId(String16FW value) {
      String16FW.Builder groupIdRW = groupId();
      groupIdRW.set(value);
      lastFieldSet = INDEX_GROUP_ID;
      limit(groupIdRW.build().limit());
      return this;
    }

    public Builder groupId(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder groupIdRW = groupId();
      groupIdRW.set(buffer, offset, length);
      lastFieldSet = INDEX_GROUP_ID;
      limit(groupIdRW.build().limit());
      return this;
    }

    private String16FW.Builder protocol() {
      assert lastFieldSet == INDEX_PROTOCOL - 1;
      return protocolRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder protocol(String value) {
      String16FW.Builder protocolRW = protocol();
      protocolRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_PROTOCOL;
      limit(protocolRW.build().limit());
      return this;
    }

    public Builder protocol(String16FW value) {
      String16FW.Builder protocolRW = protocol();
      protocolRW.set(value);
      lastFieldSet = INDEX_PROTOCOL;
      limit(protocolRW.build().limit());
      return this;
    }

    public Builder protocol(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder protocolRW = protocol();
      protocolRW.set(buffer, offset, length);
      lastFieldSet = INDEX_PROTOCOL;
      limit(protocolRW.build().limit());
      return this;
    }

    private String16FW.Builder instanceId() {
      assert lastFieldSet == INDEX_INSTANCE_ID - 1;
      return instanceIdRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder instanceId(String value) {
      String16FW.Builder instanceIdRW = instanceId();
      instanceIdRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_INSTANCE_ID;
      limit(instanceIdRW.build().limit());
      return this;
    }

    public Builder instanceId(String16FW value) {
      String16FW.Builder instanceIdRW = instanceId();
      instanceIdRW.set(value);
      lastFieldSet = INDEX_INSTANCE_ID;
      limit(instanceIdRW.build().limit());
      return this;
    }

    public Builder instanceId(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder instanceIdRW = instanceId();
      instanceIdRW.set(buffer, offset, length);
      lastFieldSet = INDEX_INSTANCE_ID;
      limit(instanceIdRW.build().limit());
      return this;
    }

    private String16FW.Builder host() {
      if (lastFieldSet < INDEX_INSTANCE_ID) {
        instanceId((String) null);
      }
      assert lastFieldSet == INDEX_HOST - 1;
      return hostRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder host(String value) {
      String16FW.Builder hostRW = host();
      hostRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_HOST;
      limit(hostRW.build().limit());
      return this;
    }

    public Builder host(String16FW value) {
      String16FW.Builder hostRW = host();
      hostRW.set(value);
      lastFieldSet = INDEX_HOST;
      limit(hostRW.build().limit());
      return this;
    }

    public Builder host(DirectBuffer buffer, int offset, int length) {
      String16FW.Builder hostRW = host();
      hostRW.set(buffer, offset, length);
      lastFieldSet = INDEX_HOST;
      limit(hostRW.build().limit());
      return this;
    }

    public Builder port(int value) {
      if (lastFieldSet < INDEX_HOST) {
        host((String) null);
      }
      assert lastFieldSet == INDEX_PORT - 1;
      int newLimit = limit() + FIELD_SIZE_PORT;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value);
      lastFieldSet = INDEX_PORT;
      limit(newLimit);
      return this;
    }

    public Builder timeout(int value) {
      if (lastFieldSet < INDEX_PORT) {
        port(DEFAULT_PORT);
      }
      assert lastFieldSet == INDEX_TIMEOUT - 1;
      int newLimit = limit() + FIELD_SIZE_TIMEOUT;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value);
      lastFieldSet = INDEX_TIMEOUT;
      limit(newLimit);
      return this;
    }

    public Builder metadataLen(int value) {
      assert lastFieldSet == INDEX_METADATA_LEN - 1;
      Varint32FW.Builder metadataLenRW = this.metadataLenRW.wrap(buffer(), limit(), maxLimit());
      metadataLenRW.set(value);
      dynamicValueMetadataLen = value;
      limit(metadataLenRW.build().limit());
      lastFieldSet = INDEX_METADATA_LEN;
      return this;
    }

    public Builder metadataLen(Varint32FW field) {
      assert lastFieldSet == INDEX_METADATA_LEN - 1;
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      lastFieldSet = INDEX_METADATA_LEN;
      return this;
    }

    private OctetsFW.Builder metadata() {
      if (lastFieldSet < INDEX_METADATA_LEN) {
        metadataLen(DEFAULT_METADATA_LEN);
      }
      assert lastFieldSet == INDEX_METADATA - 1;
      return metadataRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder metadata(OctetsFW value) {
      int size$;
      int newLimit;
      OctetsFW.Builder metadataRW = metadata();
      if (value == null) {
        size$ = -1;
        newLimit = limit();
      } else {
        metadataRW.set(value);
        newLimit = metadataRW.build().limit();
        size$ = newLimit - limit();
      }
      if (size$ != dynamicValueMetadataLen) {
        throw new IllegalStateException(String.format("%d bytes have been set for field \"metadata\", does not match value %d set in %s", size$, dynamicValueMetadataLen, "metadataLen"));
      }
      limit(newLimit);
      lastFieldSet = INDEX_METADATA;
      return this;
    }

    public Builder metadata(Consumer<OctetsFW.Builder> mutator) {
      OctetsFW.Builder metadataRW = metadata();
      mutator.accept(metadataRW);
      int newLimit = metadataRW.build().limit();
      int size$ = newLimit - limit();
      if (size$ != dynamicValueMetadataLen) {
        throw new IllegalStateException(String.format("%d bytes have been set for field \"metadata\", does not match value %d set in %s", size$, dynamicValueMetadataLen, "metadataLen"));
      }
      limit(newLimit);
      lastFieldSet = INDEX_METADATA;
      return this;
    }

    public Builder metadata(DirectBuffer buffer, int offset, int length) {
      OctetsFW.Builder metadataRW = metadata();
      metadataRW.set(buffer, offset, length);
      int newLimit = metadataRW.build().limit();
      int size$ = newLimit - limit();
      if (size$ != dynamicValueMetadataLen) {
        throw new IllegalStateException(String.format("%d bytes have been set for field \"metadata\", does not match value %d set in %s", size$, dynamicValueMetadataLen, "metadataLen"));
      }
      limit(newLimit);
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
    public Builder set(KafkaGroupBeginExFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public KafkaGroupBeginExFW build() {
      if (lastFieldSet < INDEX_METADATA) {
        metadataLen(-1);
        lastFieldSet = INDEX_METADATA;
      }
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
