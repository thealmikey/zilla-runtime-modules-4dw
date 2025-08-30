// TODO: license
package io.aklivity.zilla.runtime.catalog.schema.registry.internal.types.event;

import io.aklivity.zilla.runtime.catalog.schema.registry.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.catalog.schema.registry.internal.types.Flyweight;
import io.aklivity.zilla.runtime.catalog.schema.registry.internal.types.String8FW;
import java.nio.charset.StandardCharsets;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class SchemaRegistryUnretrievableSchemaSubjectVersionStaleSchemaExFW extends Flyweight {
  public static final int FIELD_OFFSET_COMPOSITE_ID = 0;

  private static final int FIELD_SIZE_COMPOSITE_ID = 8;

  public static final int FIELD_OFFSET_TYPE_ID = FIELD_OFFSET_COMPOSITE_ID + FIELD_SIZE_COMPOSITE_ID;

  private static final int FIELD_SIZE_TYPE_ID = 4;

  public static final int FIELD_OFFSET_SUBJECT = FIELD_OFFSET_TYPE_ID + FIELD_SIZE_TYPE_ID;

  public static final int FIELD_OFFSET_VERSION = 0;

  public static final int FIELD_OFFSET_SCHEMA_ID = 0;

  private static final int FIELD_SIZE_SCHEMA_ID = 4;

  private final String8FW subjectRO = new String8FW();

  private final String8FW versionRO = new String8FW();

  public long compositeId() {
    return buffer().getLong(offset() + FIELD_OFFSET_COMPOSITE_ID);
  }

  public int typeId() {
    return buffer().getInt(offset() + FIELD_OFFSET_TYPE_ID);
  }

  public String8FW subject() {
    return subjectRO;
  }

  public String8FW version() {
    return versionRO;
  }

  public int schemaId() {
    return buffer().getInt(versionRO.limit() + FIELD_OFFSET_SCHEMA_ID);
  }

  @Override
  public SchemaRegistryUnretrievableSchemaSubjectVersionStaleSchemaExFW wrap(DirectBuffer buffer,
      int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    subjectRO.wrap(buffer, offset + FIELD_OFFSET_SUBJECT, maxLimit);
    versionRO.wrap(buffer, subjectRO.limit() + FIELD_OFFSET_VERSION, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public SchemaRegistryUnretrievableSchemaSubjectVersionStaleSchemaExFW tryWrap(DirectBuffer buffer,
      int offset, int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (null == subjectRO.tryWrap(buffer, offset + FIELD_OFFSET_SUBJECT, maxLimit)) {
      return null;
    }
    if (null == versionRO.tryWrap(buffer, subjectRO.limit() + FIELD_OFFSET_VERSION, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return versionRO.limit() + FIELD_OFFSET_SCHEMA_ID + FIELD_SIZE_SCHEMA_ID;
  }

  @Override
  public String toString() {
    return String.format("SCHEMA_REGISTRY_UNRETRIEVABLE_SCHEMA_SUBJECT_VERSION_STALE_SCHEMA_EX [compositeId=%d, typeId=%d, subject=%s, version=%s, schemaId=%d]", compositeId(), typeId(), subjectRO.asString(), versionRO.asString(), schemaId());
  }

  public static final class Builder extends Flyweight.Builder<SchemaRegistryUnretrievableSchemaSubjectVersionStaleSchemaExFW> {
    private static final int INDEX_COMPOSITE_ID = 0;

    public static final long DEFAULT_COMPOSITE_ID = 0;

    private static final int INDEX_TYPE_ID = 1;

    private static final int INDEX_SUBJECT = 2;

    private static final int INDEX_VERSION = 3;

    private static final int INDEX_SCHEMA_ID = 4;

    private static final int FIELD_COUNT = 5;

    private final String8FW.Builder subjectRW = new String8FW.Builder();

    private final String8FW.Builder versionRW = new String8FW.Builder();

    private int lastFieldSet = -1;

    public Builder() {
      super(new SchemaRegistryUnretrievableSchemaSubjectVersionStaleSchemaExFW());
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

    private String8FW.Builder subject() {
      assert lastFieldSet == INDEX_SUBJECT - 1;
      return subjectRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder subject(String value) {
      String8FW.Builder subjectRW = subject();
      subjectRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_SUBJECT;
      limit(subjectRW.build().limit());
      return this;
    }

    public Builder subject(String8FW value) {
      String8FW.Builder subjectRW = subject();
      subjectRW.set(value);
      lastFieldSet = INDEX_SUBJECT;
      limit(subjectRW.build().limit());
      return this;
    }

    public Builder subject(DirectBuffer buffer, int offset, int length) {
      String8FW.Builder subjectRW = subject();
      subjectRW.set(buffer, offset, length);
      lastFieldSet = INDEX_SUBJECT;
      limit(subjectRW.build().limit());
      return this;
    }

    private String8FW.Builder version() {
      assert lastFieldSet == INDEX_VERSION - 1;
      return versionRW.wrap(buffer(), limit(), maxLimit());
    }

    public Builder version(String value) {
      String8FW.Builder versionRW = version();
      versionRW.set(value, StandardCharsets.UTF_8);
      lastFieldSet = INDEX_VERSION;
      limit(versionRW.build().limit());
      return this;
    }

    public Builder version(String8FW value) {
      String8FW.Builder versionRW = version();
      versionRW.set(value);
      lastFieldSet = INDEX_VERSION;
      limit(versionRW.build().limit());
      return this;
    }

    public Builder version(DirectBuffer buffer, int offset, int length) {
      String8FW.Builder versionRW = version();
      versionRW.set(buffer, offset, length);
      lastFieldSet = INDEX_VERSION;
      limit(versionRW.build().limit());
      return this;
    }

    public Builder schemaId(int value) {
      assert lastFieldSet == INDEX_SCHEMA_ID - 1;
      int newLimit = limit() + FIELD_SIZE_SCHEMA_ID;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value);
      lastFieldSet = INDEX_SCHEMA_ID;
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
    public Builder set(SchemaRegistryUnretrievableSchemaSubjectVersionStaleSchemaExFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public SchemaRegistryUnretrievableSchemaSubjectVersionStaleSchemaExFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
