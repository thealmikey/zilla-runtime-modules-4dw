// TODO: license
package io.aklivity.zilla.runtime.catalog.apicurio.internal.types.event;

import io.aklivity.zilla.runtime.catalog.apicurio.internal.types.ArrayFW;
import io.aklivity.zilla.runtime.catalog.apicurio.internal.types.Flyweight;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class ApicurioUnretrievableArtifactIdExFW extends Flyweight {
  public static final int FIELD_OFFSET_COMPOSITE_ID = 0;

  private static final int FIELD_SIZE_COMPOSITE_ID = 8;

  public static final int FIELD_OFFSET_TYPE_ID = FIELD_OFFSET_COMPOSITE_ID + FIELD_SIZE_COMPOSITE_ID;

  private static final int FIELD_SIZE_TYPE_ID = 4;

  public static final int FIELD_OFFSET_ARTIFACT_ID = FIELD_OFFSET_TYPE_ID + FIELD_SIZE_TYPE_ID;

  private static final int FIELD_SIZE_ARTIFACT_ID = 4;

  public long compositeId() {
    return buffer().getLong(offset() + FIELD_OFFSET_COMPOSITE_ID);
  }

  public int typeId() {
    return buffer().getInt(offset() + FIELD_OFFSET_TYPE_ID);
  }

  public int artifactId() {
    return buffer().getInt(offset() + FIELD_OFFSET_ARTIFACT_ID);
  }

  @Override
  public ApicurioUnretrievableArtifactIdExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    checkLimit(limit(), maxLimit);
    return this;
  }

  @Override
  public ApicurioUnretrievableArtifactIdExFW tryWrap(DirectBuffer buffer, int offset,
      int maxLimit) {
    if (null == super.tryWrap(buffer, offset, maxLimit)) {
      return null;
    }
    if (limit() > maxLimit) {
      return null;
    }
    return this;
  }

  @Override
  public int limit() {
    return offset() + FIELD_OFFSET_ARTIFACT_ID + FIELD_SIZE_ARTIFACT_ID;
  }

  @Override
  public String toString() {
    return String.format("APICURIO_UNRETRIEVABLE_ARTIFACT_ID_EX [compositeId=%d, typeId=%d, artifactId=%d]", compositeId(), typeId(), artifactId());
  }

  public static final class Builder extends Flyweight.Builder<ApicurioUnretrievableArtifactIdExFW> {
    private static final int INDEX_COMPOSITE_ID = 0;

    public static final long DEFAULT_COMPOSITE_ID = 0;

    private static final int INDEX_TYPE_ID = 1;

    private static final int INDEX_ARTIFACT_ID = 2;

    private static final int FIELD_COUNT = 3;

    private int lastFieldSet = -1;

    public Builder() {
      super(new ApicurioUnretrievableArtifactIdExFW());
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

    public Builder artifactId(int value) {
      assert lastFieldSet == INDEX_ARTIFACT_ID - 1;
      int newLimit = limit() + FIELD_SIZE_ARTIFACT_ID;
      checkLimit(newLimit, maxLimit());
      buffer().putInt(limit(), value);
      lastFieldSet = INDEX_ARTIFACT_ID;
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
    public Builder set(ApicurioUnretrievableArtifactIdExFW value) {
      super.set(value);
      lastFieldSet = FIELD_COUNT - 1;
      return this;
    }

    @Override
    public ApicurioUnretrievableArtifactIdExFW build() {
      assert lastFieldSet == FIELD_COUNT - 1;
      lastFieldSet = -1;
      return super.build();
    }
  }
}
