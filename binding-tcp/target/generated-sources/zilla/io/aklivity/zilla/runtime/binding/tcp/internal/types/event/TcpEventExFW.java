// TODO: license
package io.aklivity.zilla.runtime.binding.tcp.internal.types.event;

import io.aklivity.zilla.runtime.binding.tcp.internal.types.Flyweight;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class TcpEventExFW extends Flyweight {
  public static final TcpEventType KIND_DNS_FAILED = TcpEventType.DNS_FAILED;

  private final TcpEventTypeFW tcpEventTypeRO = new TcpEventTypeFW();

  private TcpDnsFailedExFW dnsFailedRO;

  public TcpEventType kind() {
    return tcpEventTypeRO.get();
  }

  public TcpDnsFailedExFW dnsFailed() {
    if (dnsFailedRO == null) {
      dnsFailedRO = new TcpDnsFailedExFW();
    }
    return dnsFailedRO;
  }

  @Override
  public TcpEventExFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (super.tryWrap(buffer, offset, maxLimit) == null) {
      return null;
    }
    final TcpEventTypeFW tcpEventType = tcpEventTypeRO.tryWrap(buffer, offset, maxLimit);
    if (tcpEventType == null) {
      return null;
    }
    switch (kind()) {
      case DNS_FAILED: {
        if (dnsFailed().tryWrap(buffer, offset + tcpEventType.sizeof(), maxLimit) == null) {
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
  public TcpEventExFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    final TcpEventTypeFW tcpEventType = tcpEventTypeRO.wrap(buffer, offset, maxLimit);
    switch (kind()) {
      case DNS_FAILED: {
        dnsFailed().wrap(buffer, offset + tcpEventType.sizeof(), maxLimit);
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
      case DNS_FAILED: {
        return dnsFailed().limit();
      }
      default: {
        return offset();
      }
    }
  }

  @Override
  public String toString() {
    switch (kind()) {
      case DNS_FAILED: {
        return String.format("TCP_EVENT_EX [dnsFailed=%s]", dnsFailed());
      }
      default: {
        return String.format("TCP_EVENT_EX [unknown]");
      }
    }
  }

  public static final class Builder extends Flyweight.Builder<TcpEventExFW> {
    private final TcpEventTypeFW.Builder tcpEventTypeRW = new TcpEventTypeFW.Builder();

    private TcpDnsFailedExFW.Builder dnsFailedRW;

    public Builder() {
      super(new TcpEventExFW());
    }

    public Builder kind(TcpEventType value) {
      tcpEventTypeRW.wrap(buffer(), offset(), maxLimit());
      tcpEventTypeRW.set(value);
      limit(tcpEventTypeRW.build().limit());
      return this;
    }

    private TcpDnsFailedExFW.Builder dnsFailed() {
      if (dnsFailedRW == null) {
        dnsFailedRW = new TcpDnsFailedExFW.Builder();
      }
      return dnsFailedRW.wrap(buffer(), offset() + tcpEventTypeRW.sizeof(), maxLimit());
    }

    public Builder dnsFailed(Consumer<TcpDnsFailedExFW.Builder> mutator) {
      kind(KIND_DNS_FAILED);
      TcpDnsFailedExFW.Builder dnsFailed = dnsFailed();
      mutator.accept(dnsFailed);
      limit(dnsFailed.build().limit());
      return this;
    }

    public Builder dnsFailed(TcpDnsFailedExFW field) {
      kind(KIND_DNS_FAILED);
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
