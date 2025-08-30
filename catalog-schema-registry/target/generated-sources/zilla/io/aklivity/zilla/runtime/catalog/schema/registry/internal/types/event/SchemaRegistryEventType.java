// TODO: license
package io.aklivity.zilla.runtime.catalog.schema.registry.internal.types.event;

public enum SchemaRegistryEventType {
  UNRETRIEVABLE_SCHEMA_SUBJECT_VERSION(1),

  UNRETRIEVABLE_SCHEMA_SUBJECT_VERSION_STALE_SCHEMA(2),

  UNRETRIEVABLE_SCHEMA_ID(3),

  RETRIEVED_SCHEMA_SUBJECT_VERSION(4),

  RETRIEVED_SCHEMA_ID(5);

  private final int value;

  SchemaRegistryEventType(int value) {
    this.value = value;
  }

  public int value() {
    return value;
  }

  public static SchemaRegistryEventType valueOf(int value) {
    switch (value) {
      case 1: {
        return UNRETRIEVABLE_SCHEMA_SUBJECT_VERSION;
      }
      case 2: {
        return UNRETRIEVABLE_SCHEMA_SUBJECT_VERSION_STALE_SCHEMA;
      }
      case 3: {
        return UNRETRIEVABLE_SCHEMA_ID;
      }
      case 4: {
        return RETRIEVED_SCHEMA_SUBJECT_VERSION;
      }
      case 5: {
        return RETRIEVED_SCHEMA_ID;
      }
    }
    return null;
  }
}
