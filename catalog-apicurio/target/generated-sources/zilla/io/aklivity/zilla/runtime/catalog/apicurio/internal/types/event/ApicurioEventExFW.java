// TODO: license
package io.aklivity.zilla.runtime.catalog.apicurio.internal.types.event;

import io.aklivity.zilla.runtime.catalog.apicurio.internal.types.Flyweight;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class ApicurioEventExFW extends Flyweight {
  public static final ApicurioEventType KIND_UNRETRIEVABLE_ARTIFACT_SUBJECT_VERSION = ApicurioEventType.UNRETRIEVABLE_ARTIFACT_SUBJECT_VERSION;

  public static final ApicurioEventType KIND_UNRETRIEVABLE_ARTIFACT_SUBJECT_VERSION_STALE_ARTIFACT = ApicurioEventType.UNRETRIEVABLE_ARTIFACT_SUBJECT_VERSION_STALE_ARTIFACT;

  public static final ApicurioEventType KIND_UNRETRIEVABLE_ARTIFACT_ID = ApicurioEventType.UNRETRIEVABLE_ARTIFACT_ID;

  public static final ApicurioEventType KIND_RETRIEVED_ARTIFACT_SUBJECT_VERSION = ApicurioEventType.RETRIEVED_ARTIFACT_SUBJECT_VERSION;

  public static final ApicurioEventType KIND_RETRIEVED_ARTIFACT_ID = ApicurioEventType.RETRIEVED_ARTIFACT_ID;

  private final ApicurioEventTypeFW apicurioEventTypeRO = new ApicurioEventTypeFW();

  private ApicurioUnretrievableArtifactSubjectVersionExFW unretrievableArtifactSubjectVersionRO;

  private ApicurioUnretrievableArtifactSubjectVersionStaleArtifactExFW unretrievableArtifactSubjectVersionStaleArtifactRO;

  private ApicurioUnretrievableArtifactIdExFW unretrievableArtifactIdRO;

  private ApicurioRetrievedArtifactSubjectVersionExFW retrievedArtifactSubjectVersionRO;

  private ApicurioRetrievedArtifactIdExFW retrievedArtifactIdRO;

  public ApicurioEventType kind() {
    return apicurioEventTypeRO.get();
  }

  public ApicurioUnretrievableArtifactSubjectVersionExFW unretrievableArtifactSubjectVersion() {
    if (unretrievableArtifactSubjectVersionRO == null) {
      unretrievableArtifactSubjectVersionRO = new ApicurioUnretrievableArtifactSubjectVersionExFW();
    }
    return unretrievableArtifactSubjectVersionRO;
  }

  public ApicurioUnretrievableArtifactSubjectVersionStaleArtifactExFW unretrievableArtifactSubjectVersionStaleArtifact(
      ) {
    if (unretrievableArtifactSubjectVersionStaleArtifactRO == null) {
      unretrievableArtifactSubjectVersionStaleArtifactRO = new ApicurioUnretrievableArtifactSubjectVersionStaleArtifactExFW();
    }
    return unretrievableArtifactSubjectVersionStaleArtifactRO;
  }

  public ApicurioUnretrievableArtifactIdExFW unretrievableArtifactId() {
    if (unretrievableArtifactIdRO == null) {
      unretrievableArtifactIdRO = new ApicurioUnretrievableArtifactIdExFW();
    }
    return unretrievableArtifactIdRO;
  }

  public ApicurioRetrievedArtifactSubjectVersionExFW retrievedArtifactSubjectVersion() {
    if (retrievedArtifactSubjectVersionRO == null) {
      retrievedArtifactSubjectVersionRO = new ApicurioRetrievedArtifactSubjectVersionExFW();
    }
    return retrievedArtifactSubjectVersionRO;
  }

  public ApicurioRetrievedArtifactIdExFW retrievedArtifactId() {
    if (retrievedArtifactIdRO == null) {
      retrievedArtifactIdRO = new ApicurioRetrievedArtifactIdExFW();
    }
    return retrievedArtifactIdRO;
  }

  @Override
  public ApicurioEventExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (super.tryWrap(buffer, offset, maxLimit) == null) {
      return null;
    }
    final ApicurioEventTypeFW apicurioEventType = apicurioEventTypeRO.tryWrap(buffer, offset, maxLimit);
    if (apicurioEventType == null) {
      return null;
    }
    switch (kind()) {
      case UNRETRIEVABLE_ARTIFACT_SUBJECT_VERSION: {
        if (unretrievableArtifactSubjectVersion().tryWrap(buffer, offset + apicurioEventType.sizeof(), maxLimit) == null) {
          return null;
        }
        break;
      }
      case UNRETRIEVABLE_ARTIFACT_SUBJECT_VERSION_STALE_ARTIFACT: {
        if (unretrievableArtifactSubjectVersionStaleArtifact().tryWrap(buffer, offset + apicurioEventType.sizeof(), maxLimit) == null) {
          return null;
        }
        break;
      }
      case UNRETRIEVABLE_ARTIFACT_ID: {
        if (unretrievableArtifactId().tryWrap(buffer, offset + apicurioEventType.sizeof(), maxLimit) == null) {
          return null;
        }
        break;
      }
      case RETRIEVED_ARTIFACT_SUBJECT_VERSION: {
        if (retrievedArtifactSubjectVersion().tryWrap(buffer, offset + apicurioEventType.sizeof(), maxLimit) == null) {
          return null;
        }
        break;
      }
      case RETRIEVED_ARTIFACT_ID: {
        if (retrievedArtifactId().tryWrap(buffer, offset + apicurioEventType.sizeof(), maxLimit) == null) {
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
  public ApicurioEventExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    final ApicurioEventTypeFW apicurioEventType = apicurioEventTypeRO.wrap(buffer, offset, maxLimit);
    switch (kind()) {
      case UNRETRIEVABLE_ARTIFACT_SUBJECT_VERSION: {
        unretrievableArtifactSubjectVersion().wrap(buffer, offset + apicurioEventType.sizeof(), maxLimit);
        break;
      }
      case UNRETRIEVABLE_ARTIFACT_SUBJECT_VERSION_STALE_ARTIFACT: {
        unretrievableArtifactSubjectVersionStaleArtifact().wrap(buffer, offset + apicurioEventType.sizeof(), maxLimit);
        break;
      }
      case UNRETRIEVABLE_ARTIFACT_ID: {
        unretrievableArtifactId().wrap(buffer, offset + apicurioEventType.sizeof(), maxLimit);
        break;
      }
      case RETRIEVED_ARTIFACT_SUBJECT_VERSION: {
        retrievedArtifactSubjectVersion().wrap(buffer, offset + apicurioEventType.sizeof(), maxLimit);
        break;
      }
      case RETRIEVED_ARTIFACT_ID: {
        retrievedArtifactId().wrap(buffer, offset + apicurioEventType.sizeof(), maxLimit);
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
      case UNRETRIEVABLE_ARTIFACT_SUBJECT_VERSION: {
        return unretrievableArtifactSubjectVersion().limit();
      }
      case UNRETRIEVABLE_ARTIFACT_SUBJECT_VERSION_STALE_ARTIFACT: {
        return unretrievableArtifactSubjectVersionStaleArtifact().limit();
      }
      case UNRETRIEVABLE_ARTIFACT_ID: {
        return unretrievableArtifactId().limit();
      }
      case RETRIEVED_ARTIFACT_SUBJECT_VERSION: {
        return retrievedArtifactSubjectVersion().limit();
      }
      case RETRIEVED_ARTIFACT_ID: {
        return retrievedArtifactId().limit();
      }
      default: {
        return offset();
      }
    }
  }

  @Override
  public String toString() {
    switch (kind()) {
      case UNRETRIEVABLE_ARTIFACT_SUBJECT_VERSION: {
        return String.format("APICURIO_EVENT_EX [unretrievableArtifactSubjectVersion=%s]", unretrievableArtifactSubjectVersion());
      }
      case UNRETRIEVABLE_ARTIFACT_SUBJECT_VERSION_STALE_ARTIFACT: {
        return String.format("APICURIO_EVENT_EX [unretrievableArtifactSubjectVersionStaleArtifact=%s]", unretrievableArtifactSubjectVersionStaleArtifact());
      }
      case UNRETRIEVABLE_ARTIFACT_ID: {
        return String.format("APICURIO_EVENT_EX [unretrievableArtifactId=%s]", unretrievableArtifactId());
      }
      case RETRIEVED_ARTIFACT_SUBJECT_VERSION: {
        return String.format("APICURIO_EVENT_EX [retrievedArtifactSubjectVersion=%s]", retrievedArtifactSubjectVersion());
      }
      case RETRIEVED_ARTIFACT_ID: {
        return String.format("APICURIO_EVENT_EX [retrievedArtifactId=%s]", retrievedArtifactId());
      }
      default: {
        return String.format("APICURIO_EVENT_EX [unknown]");
      }
    }
  }

  public static final class Builder extends Flyweight.Builder<ApicurioEventExFW> {
    private final ApicurioEventTypeFW.Builder apicurioEventTypeRW = new ApicurioEventTypeFW.Builder();

    private ApicurioUnretrievableArtifactSubjectVersionExFW.Builder unretrievableArtifactSubjectVersionRW;

    private ApicurioUnretrievableArtifactSubjectVersionStaleArtifactExFW.Builder unretrievableArtifactSubjectVersionStaleArtifactRW;

    private ApicurioUnretrievableArtifactIdExFW.Builder unretrievableArtifactIdRW;

    private ApicurioRetrievedArtifactSubjectVersionExFW.Builder retrievedArtifactSubjectVersionRW;

    private ApicurioRetrievedArtifactIdExFW.Builder retrievedArtifactIdRW;

    public Builder() {
      super(new ApicurioEventExFW());
    }

    public Builder kind(ApicurioEventType value) {
      apicurioEventTypeRW.wrap(buffer(), offset(), maxLimit());
      apicurioEventTypeRW.set(value);
      limit(apicurioEventTypeRW.build().limit());
      return this;
    }

    private ApicurioUnretrievableArtifactSubjectVersionExFW.Builder unretrievableArtifactSubjectVersion(
        ) {
      if (unretrievableArtifactSubjectVersionRW == null) {
        unretrievableArtifactSubjectVersionRW = new ApicurioUnretrievableArtifactSubjectVersionExFW.Builder();
      }
      return unretrievableArtifactSubjectVersionRW.wrap(buffer(), offset() + apicurioEventTypeRW.sizeof(), maxLimit());
    }

    public Builder unretrievableArtifactSubjectVersion(
        Consumer<ApicurioUnretrievableArtifactSubjectVersionExFW.Builder> mutator) {
      kind(KIND_UNRETRIEVABLE_ARTIFACT_SUBJECT_VERSION);
      ApicurioUnretrievableArtifactSubjectVersionExFW.Builder unretrievableArtifactSubjectVersion = unretrievableArtifactSubjectVersion();
      mutator.accept(unretrievableArtifactSubjectVersion);
      limit(unretrievableArtifactSubjectVersion.build().limit());
      return this;
    }

    public Builder unretrievableArtifactSubjectVersion(
        ApicurioUnretrievableArtifactSubjectVersionExFW field) {
      kind(KIND_UNRETRIEVABLE_ARTIFACT_SUBJECT_VERSION);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    private ApicurioUnretrievableArtifactSubjectVersionStaleArtifactExFW.Builder unretrievableArtifactSubjectVersionStaleArtifact(
        ) {
      if (unretrievableArtifactSubjectVersionStaleArtifactRW == null) {
        unretrievableArtifactSubjectVersionStaleArtifactRW = new ApicurioUnretrievableArtifactSubjectVersionStaleArtifactExFW.Builder();
      }
      return unretrievableArtifactSubjectVersionStaleArtifactRW.wrap(buffer(), offset() + apicurioEventTypeRW.sizeof(), maxLimit());
    }

    public Builder unretrievableArtifactSubjectVersionStaleArtifact(
        Consumer<ApicurioUnretrievableArtifactSubjectVersionStaleArtifactExFW.Builder> mutator) {
      kind(KIND_UNRETRIEVABLE_ARTIFACT_SUBJECT_VERSION_STALE_ARTIFACT);
      ApicurioUnretrievableArtifactSubjectVersionStaleArtifactExFW.Builder unretrievableArtifactSubjectVersionStaleArtifact = unretrievableArtifactSubjectVersionStaleArtifact();
      mutator.accept(unretrievableArtifactSubjectVersionStaleArtifact);
      limit(unretrievableArtifactSubjectVersionStaleArtifact.build().limit());
      return this;
    }

    public Builder unretrievableArtifactSubjectVersionStaleArtifact(
        ApicurioUnretrievableArtifactSubjectVersionStaleArtifactExFW field) {
      kind(KIND_UNRETRIEVABLE_ARTIFACT_SUBJECT_VERSION_STALE_ARTIFACT);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    private ApicurioUnretrievableArtifactIdExFW.Builder unretrievableArtifactId() {
      if (unretrievableArtifactIdRW == null) {
        unretrievableArtifactIdRW = new ApicurioUnretrievableArtifactIdExFW.Builder();
      }
      return unretrievableArtifactIdRW.wrap(buffer(), offset() + apicurioEventTypeRW.sizeof(), maxLimit());
    }

    public Builder unretrievableArtifactId(
        Consumer<ApicurioUnretrievableArtifactIdExFW.Builder> mutator) {
      kind(KIND_UNRETRIEVABLE_ARTIFACT_ID);
      ApicurioUnretrievableArtifactIdExFW.Builder unretrievableArtifactId = unretrievableArtifactId();
      mutator.accept(unretrievableArtifactId);
      limit(unretrievableArtifactId.build().limit());
      return this;
    }

    public Builder unretrievableArtifactId(ApicurioUnretrievableArtifactIdExFW field) {
      kind(KIND_UNRETRIEVABLE_ARTIFACT_ID);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    private ApicurioRetrievedArtifactSubjectVersionExFW.Builder retrievedArtifactSubjectVersion() {
      if (retrievedArtifactSubjectVersionRW == null) {
        retrievedArtifactSubjectVersionRW = new ApicurioRetrievedArtifactSubjectVersionExFW.Builder();
      }
      return retrievedArtifactSubjectVersionRW.wrap(buffer(), offset() + apicurioEventTypeRW.sizeof(), maxLimit());
    }

    public Builder retrievedArtifactSubjectVersion(
        Consumer<ApicurioRetrievedArtifactSubjectVersionExFW.Builder> mutator) {
      kind(KIND_RETRIEVED_ARTIFACT_SUBJECT_VERSION);
      ApicurioRetrievedArtifactSubjectVersionExFW.Builder retrievedArtifactSubjectVersion = retrievedArtifactSubjectVersion();
      mutator.accept(retrievedArtifactSubjectVersion);
      limit(retrievedArtifactSubjectVersion.build().limit());
      return this;
    }

    public Builder retrievedArtifactSubjectVersion(
        ApicurioRetrievedArtifactSubjectVersionExFW field) {
      kind(KIND_RETRIEVED_ARTIFACT_SUBJECT_VERSION);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    private ApicurioRetrievedArtifactIdExFW.Builder retrievedArtifactId() {
      if (retrievedArtifactIdRW == null) {
        retrievedArtifactIdRW = new ApicurioRetrievedArtifactIdExFW.Builder();
      }
      return retrievedArtifactIdRW.wrap(buffer(), offset() + apicurioEventTypeRW.sizeof(), maxLimit());
    }

    public Builder retrievedArtifactId(Consumer<ApicurioRetrievedArtifactIdExFW.Builder> mutator) {
      kind(KIND_RETRIEVED_ARTIFACT_ID);
      ApicurioRetrievedArtifactIdExFW.Builder retrievedArtifactId = retrievedArtifactId();
      mutator.accept(retrievedArtifactId);
      limit(retrievedArtifactId.build().limit());
      return this;
    }

    public Builder retrievedArtifactId(ApicurioRetrievedArtifactIdExFW field) {
      kind(KIND_RETRIEVED_ARTIFACT_ID);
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
