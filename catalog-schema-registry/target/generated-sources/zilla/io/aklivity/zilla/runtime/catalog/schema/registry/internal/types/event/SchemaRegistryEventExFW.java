// TODO: license
package io.aklivity.zilla.runtime.catalog.schema.registry.internal.types.event;

import io.aklivity.zilla.runtime.catalog.schema.registry.internal.types.Flyweight;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class SchemaRegistryEventExFW extends Flyweight {
  public static final SchemaRegistryEventType KIND_UNRETRIEVABLE_SCHEMA_SUBJECT_VERSION = SchemaRegistryEventType.UNRETRIEVABLE_SCHEMA_SUBJECT_VERSION;

  public static final SchemaRegistryEventType KIND_UNRETRIEVABLE_SCHEMA_SUBJECT_VERSION_STALE_SCHEMA = SchemaRegistryEventType.UNRETRIEVABLE_SCHEMA_SUBJECT_VERSION_STALE_SCHEMA;

  public static final SchemaRegistryEventType KIND_UNRETRIEVABLE_SCHEMA_ID = SchemaRegistryEventType.UNRETRIEVABLE_SCHEMA_ID;

  public static final SchemaRegistryEventType KIND_RETRIEVABLE_SCHEMA_SUBJECT_VERSION = SchemaRegistryEventType.RETRIEVED_SCHEMA_SUBJECT_VERSION;

  public static final SchemaRegistryEventType KIND_RETRIEVABLE_SCHEMA_ID = SchemaRegistryEventType.RETRIEVED_SCHEMA_ID;

  private final SchemaRegistryEventTypeFW schemaRegistryEventTypeRO = new SchemaRegistryEventTypeFW();

  private SchemaRegistryUnretrievableSchemaSubjectVersionExFW unretrievableSchemaSubjectVersionRO;

  private SchemaRegistryUnretrievableSchemaSubjectVersionStaleSchemaExFW unretrievableSchemaSubjectVersionStaleSchemaRO;

  private SchemaRegistryUnretrievableSchemaIdExFW unretrievableSchemaIdRO;

  private SchemaRegistryRetrievableSchemaSubjectVersionExFW retrievableSchemaSubjectVersionRO;

  private SchemaRegistryRetrievableSchemaIdExFW retrievableSchemaIdRO;

  public SchemaRegistryEventType kind() {
    return schemaRegistryEventTypeRO.get();
  }

  public SchemaRegistryUnretrievableSchemaSubjectVersionExFW unretrievableSchemaSubjectVersion() {
    if (unretrievableSchemaSubjectVersionRO == null) {
      unretrievableSchemaSubjectVersionRO = new SchemaRegistryUnretrievableSchemaSubjectVersionExFW();
    }
    return unretrievableSchemaSubjectVersionRO;
  }

  public SchemaRegistryUnretrievableSchemaSubjectVersionStaleSchemaExFW unretrievableSchemaSubjectVersionStaleSchema(
      ) {
    if (unretrievableSchemaSubjectVersionStaleSchemaRO == null) {
      unretrievableSchemaSubjectVersionStaleSchemaRO = new SchemaRegistryUnretrievableSchemaSubjectVersionStaleSchemaExFW();
    }
    return unretrievableSchemaSubjectVersionStaleSchemaRO;
  }

  public SchemaRegistryUnretrievableSchemaIdExFW unretrievableSchemaId() {
    if (unretrievableSchemaIdRO == null) {
      unretrievableSchemaIdRO = new SchemaRegistryUnretrievableSchemaIdExFW();
    }
    return unretrievableSchemaIdRO;
  }

  public SchemaRegistryRetrievableSchemaSubjectVersionExFW retrievableSchemaSubjectVersion() {
    if (retrievableSchemaSubjectVersionRO == null) {
      retrievableSchemaSubjectVersionRO = new SchemaRegistryRetrievableSchemaSubjectVersionExFW();
    }
    return retrievableSchemaSubjectVersionRO;
  }

  public SchemaRegistryRetrievableSchemaIdExFW retrievableSchemaId() {
    if (retrievableSchemaIdRO == null) {
      retrievableSchemaIdRO = new SchemaRegistryRetrievableSchemaIdExFW();
    }
    return retrievableSchemaIdRO;
  }

  @Override
  public SchemaRegistryEventExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (super.tryWrap(buffer, offset, maxLimit) == null) {
      return null;
    }
    final SchemaRegistryEventTypeFW schemaRegistryEventType = schemaRegistryEventTypeRO.tryWrap(buffer, offset, maxLimit);
    if (schemaRegistryEventType == null) {
      return null;
    }
    switch (kind()) {
      case UNRETRIEVABLE_SCHEMA_SUBJECT_VERSION: {
        if (unretrievableSchemaSubjectVersion().tryWrap(buffer, offset + schemaRegistryEventType.sizeof(), maxLimit) == null) {
          return null;
        }
        break;
      }
      case UNRETRIEVABLE_SCHEMA_SUBJECT_VERSION_STALE_SCHEMA: {
        if (unretrievableSchemaSubjectVersionStaleSchema().tryWrap(buffer, offset + schemaRegistryEventType.sizeof(), maxLimit) == null) {
          return null;
        }
        break;
      }
      case UNRETRIEVABLE_SCHEMA_ID: {
        if (unretrievableSchemaId().tryWrap(buffer, offset + schemaRegistryEventType.sizeof(), maxLimit) == null) {
          return null;
        }
        break;
      }
      case RETRIEVED_SCHEMA_SUBJECT_VERSION: {
        if (retrievableSchemaSubjectVersion().tryWrap(buffer, offset + schemaRegistryEventType.sizeof(), maxLimit) == null) {
          return null;
        }
        break;
      }
      case RETRIEVED_SCHEMA_ID: {
        if (retrievableSchemaId().tryWrap(buffer, offset + schemaRegistryEventType.sizeof(), maxLimit) == null) {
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
  public SchemaRegistryEventExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    final SchemaRegistryEventTypeFW schemaRegistryEventType = schemaRegistryEventTypeRO.wrap(buffer, offset, maxLimit);
    switch (kind()) {
      case UNRETRIEVABLE_SCHEMA_SUBJECT_VERSION: {
        unretrievableSchemaSubjectVersion().wrap(buffer, offset + schemaRegistryEventType.sizeof(), maxLimit);
        break;
      }
      case UNRETRIEVABLE_SCHEMA_SUBJECT_VERSION_STALE_SCHEMA: {
        unretrievableSchemaSubjectVersionStaleSchema().wrap(buffer, offset + schemaRegistryEventType.sizeof(), maxLimit);
        break;
      }
      case UNRETRIEVABLE_SCHEMA_ID: {
        unretrievableSchemaId().wrap(buffer, offset + schemaRegistryEventType.sizeof(), maxLimit);
        break;
      }
      case RETRIEVED_SCHEMA_SUBJECT_VERSION: {
        retrievableSchemaSubjectVersion().wrap(buffer, offset + schemaRegistryEventType.sizeof(), maxLimit);
        break;
      }
      case RETRIEVED_SCHEMA_ID: {
        retrievableSchemaId().wrap(buffer, offset + schemaRegistryEventType.sizeof(), maxLimit);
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
      case UNRETRIEVABLE_SCHEMA_SUBJECT_VERSION: {
        return unretrievableSchemaSubjectVersion().limit();
      }
      case UNRETRIEVABLE_SCHEMA_SUBJECT_VERSION_STALE_SCHEMA: {
        return unretrievableSchemaSubjectVersionStaleSchema().limit();
      }
      case UNRETRIEVABLE_SCHEMA_ID: {
        return unretrievableSchemaId().limit();
      }
      case RETRIEVED_SCHEMA_SUBJECT_VERSION: {
        return retrievableSchemaSubjectVersion().limit();
      }
      case RETRIEVED_SCHEMA_ID: {
        return retrievableSchemaId().limit();
      }
      default: {
        return offset();
      }
    }
  }

  @Override
  public String toString() {
    switch (kind()) {
      case UNRETRIEVABLE_SCHEMA_SUBJECT_VERSION: {
        return String.format("SCHEMA_REGISTRY_EVENT_EX [unretrievableSchemaSubjectVersion=%s]", unretrievableSchemaSubjectVersion());
      }
      case UNRETRIEVABLE_SCHEMA_SUBJECT_VERSION_STALE_SCHEMA: {
        return String.format("SCHEMA_REGISTRY_EVENT_EX [unretrievableSchemaSubjectVersionStaleSchema=%s]", unretrievableSchemaSubjectVersionStaleSchema());
      }
      case UNRETRIEVABLE_SCHEMA_ID: {
        return String.format("SCHEMA_REGISTRY_EVENT_EX [unretrievableSchemaId=%s]", unretrievableSchemaId());
      }
      case RETRIEVED_SCHEMA_SUBJECT_VERSION: {
        return String.format("SCHEMA_REGISTRY_EVENT_EX [retrievableSchemaSubjectVersion=%s]", retrievableSchemaSubjectVersion());
      }
      case RETRIEVED_SCHEMA_ID: {
        return String.format("SCHEMA_REGISTRY_EVENT_EX [retrievableSchemaId=%s]", retrievableSchemaId());
      }
      default: {
        return String.format("SCHEMA_REGISTRY_EVENT_EX [unknown]");
      }
    }
  }

  public static final class Builder extends Flyweight.Builder<SchemaRegistryEventExFW> {
    private final SchemaRegistryEventTypeFW.Builder schemaRegistryEventTypeRW = new SchemaRegistryEventTypeFW.Builder();

    private SchemaRegistryUnretrievableSchemaSubjectVersionExFW.Builder unretrievableSchemaSubjectVersionRW;

    private SchemaRegistryUnretrievableSchemaSubjectVersionStaleSchemaExFW.Builder unretrievableSchemaSubjectVersionStaleSchemaRW;

    private SchemaRegistryUnretrievableSchemaIdExFW.Builder unretrievableSchemaIdRW;

    private SchemaRegistryRetrievableSchemaSubjectVersionExFW.Builder retrievableSchemaSubjectVersionRW;

    private SchemaRegistryRetrievableSchemaIdExFW.Builder retrievableSchemaIdRW;

    public Builder() {
      super(new SchemaRegistryEventExFW());
    }

    public Builder kind(SchemaRegistryEventType value) {
      schemaRegistryEventTypeRW.wrap(buffer(), offset(), maxLimit());
      schemaRegistryEventTypeRW.set(value);
      limit(schemaRegistryEventTypeRW.build().limit());
      return this;
    }

    private SchemaRegistryUnretrievableSchemaSubjectVersionExFW.Builder unretrievableSchemaSubjectVersion(
        ) {
      if (unretrievableSchemaSubjectVersionRW == null) {
        unretrievableSchemaSubjectVersionRW = new SchemaRegistryUnretrievableSchemaSubjectVersionExFW.Builder();
      }
      return unretrievableSchemaSubjectVersionRW.wrap(buffer(), offset() + schemaRegistryEventTypeRW.sizeof(), maxLimit());
    }

    public Builder unretrievableSchemaSubjectVersion(
        Consumer<SchemaRegistryUnretrievableSchemaSubjectVersionExFW.Builder> mutator) {
      kind(KIND_UNRETRIEVABLE_SCHEMA_SUBJECT_VERSION);
      SchemaRegistryUnretrievableSchemaSubjectVersionExFW.Builder unretrievableSchemaSubjectVersion = unretrievableSchemaSubjectVersion();
      mutator.accept(unretrievableSchemaSubjectVersion);
      limit(unretrievableSchemaSubjectVersion.build().limit());
      return this;
    }

    public Builder unretrievableSchemaSubjectVersion(
        SchemaRegistryUnretrievableSchemaSubjectVersionExFW field) {
      kind(KIND_UNRETRIEVABLE_SCHEMA_SUBJECT_VERSION);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    private SchemaRegistryUnretrievableSchemaSubjectVersionStaleSchemaExFW.Builder unretrievableSchemaSubjectVersionStaleSchema(
        ) {
      if (unretrievableSchemaSubjectVersionStaleSchemaRW == null) {
        unretrievableSchemaSubjectVersionStaleSchemaRW = new SchemaRegistryUnretrievableSchemaSubjectVersionStaleSchemaExFW.Builder();
      }
      return unretrievableSchemaSubjectVersionStaleSchemaRW.wrap(buffer(), offset() + schemaRegistryEventTypeRW.sizeof(), maxLimit());
    }

    public Builder unretrievableSchemaSubjectVersionStaleSchema(
        Consumer<SchemaRegistryUnretrievableSchemaSubjectVersionStaleSchemaExFW.Builder> mutator) {
      kind(KIND_UNRETRIEVABLE_SCHEMA_SUBJECT_VERSION_STALE_SCHEMA);
      SchemaRegistryUnretrievableSchemaSubjectVersionStaleSchemaExFW.Builder unretrievableSchemaSubjectVersionStaleSchema = unretrievableSchemaSubjectVersionStaleSchema();
      mutator.accept(unretrievableSchemaSubjectVersionStaleSchema);
      limit(unretrievableSchemaSubjectVersionStaleSchema.build().limit());
      return this;
    }

    public Builder unretrievableSchemaSubjectVersionStaleSchema(
        SchemaRegistryUnretrievableSchemaSubjectVersionStaleSchemaExFW field) {
      kind(KIND_UNRETRIEVABLE_SCHEMA_SUBJECT_VERSION_STALE_SCHEMA);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    private SchemaRegistryUnretrievableSchemaIdExFW.Builder unretrievableSchemaId() {
      if (unretrievableSchemaIdRW == null) {
        unretrievableSchemaIdRW = new SchemaRegistryUnretrievableSchemaIdExFW.Builder();
      }
      return unretrievableSchemaIdRW.wrap(buffer(), offset() + schemaRegistryEventTypeRW.sizeof(), maxLimit());
    }

    public Builder unretrievableSchemaId(
        Consumer<SchemaRegistryUnretrievableSchemaIdExFW.Builder> mutator) {
      kind(KIND_UNRETRIEVABLE_SCHEMA_ID);
      SchemaRegistryUnretrievableSchemaIdExFW.Builder unretrievableSchemaId = unretrievableSchemaId();
      mutator.accept(unretrievableSchemaId);
      limit(unretrievableSchemaId.build().limit());
      return this;
    }

    public Builder unretrievableSchemaId(SchemaRegistryUnretrievableSchemaIdExFW field) {
      kind(KIND_UNRETRIEVABLE_SCHEMA_ID);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    private SchemaRegistryRetrievableSchemaSubjectVersionExFW.Builder retrievableSchemaSubjectVersion(
        ) {
      if (retrievableSchemaSubjectVersionRW == null) {
        retrievableSchemaSubjectVersionRW = new SchemaRegistryRetrievableSchemaSubjectVersionExFW.Builder();
      }
      return retrievableSchemaSubjectVersionRW.wrap(buffer(), offset() + schemaRegistryEventTypeRW.sizeof(), maxLimit());
    }

    public Builder retrievableSchemaSubjectVersion(
        Consumer<SchemaRegistryRetrievableSchemaSubjectVersionExFW.Builder> mutator) {
      kind(KIND_RETRIEVABLE_SCHEMA_SUBJECT_VERSION);
      SchemaRegistryRetrievableSchemaSubjectVersionExFW.Builder retrievableSchemaSubjectVersion = retrievableSchemaSubjectVersion();
      mutator.accept(retrievableSchemaSubjectVersion);
      limit(retrievableSchemaSubjectVersion.build().limit());
      return this;
    }

    public Builder retrievableSchemaSubjectVersion(
        SchemaRegistryRetrievableSchemaSubjectVersionExFW field) {
      kind(KIND_RETRIEVABLE_SCHEMA_SUBJECT_VERSION);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    private SchemaRegistryRetrievableSchemaIdExFW.Builder retrievableSchemaId() {
      if (retrievableSchemaIdRW == null) {
        retrievableSchemaIdRW = new SchemaRegistryRetrievableSchemaIdExFW.Builder();
      }
      return retrievableSchemaIdRW.wrap(buffer(), offset() + schemaRegistryEventTypeRW.sizeof(), maxLimit());
    }

    public Builder retrievableSchemaId(
        Consumer<SchemaRegistryRetrievableSchemaIdExFW.Builder> mutator) {
      kind(KIND_RETRIEVABLE_SCHEMA_ID);
      SchemaRegistryRetrievableSchemaIdExFW.Builder retrievableSchemaId = retrievableSchemaId();
      mutator.accept(retrievableSchemaId);
      limit(retrievableSchemaId.build().limit());
      return this;
    }

    public Builder retrievableSchemaId(SchemaRegistryRetrievableSchemaIdExFW field) {
      kind(KIND_RETRIEVABLE_SCHEMA_ID);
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
