// TODO: license
package io.aklivity.zilla.runtime.catalog.apicurio.internal.types.event;

public enum ApicurioEventType {
  UNRETRIEVABLE_ARTIFACT_SUBJECT_VERSION(1),

  UNRETRIEVABLE_ARTIFACT_SUBJECT_VERSION_STALE_ARTIFACT(2),

  UNRETRIEVABLE_ARTIFACT_ID(3),

  RETRIEVED_ARTIFACT_SUBJECT_VERSION(4),

  RETRIEVED_ARTIFACT_ID(5);

  private final int value;

  ApicurioEventType(int value) {
    this.value = value;
  }

  public int value() {
    return value;
  }

  public static ApicurioEventType valueOf(int value) {
    switch (value) {
      case 1: {
        return UNRETRIEVABLE_ARTIFACT_SUBJECT_VERSION;
      }
      case 2: {
        return UNRETRIEVABLE_ARTIFACT_SUBJECT_VERSION_STALE_ARTIFACT;
      }
      case 3: {
        return UNRETRIEVABLE_ARTIFACT_ID;
      }
      case 4: {
        return RETRIEVED_ARTIFACT_SUBJECT_VERSION;
      }
      case 5: {
        return RETRIEVED_ARTIFACT_ID;
      }
    }
    return null;
  }
}
