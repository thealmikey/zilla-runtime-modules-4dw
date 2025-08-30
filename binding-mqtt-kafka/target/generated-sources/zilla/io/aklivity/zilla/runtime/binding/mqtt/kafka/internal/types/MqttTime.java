// TODO: license
package io.aklivity.zilla.runtime.binding.mqtt.kafka.internal.types;

import org.agrona.collections.Long2ObjectHashMap;

public enum MqttTime {
  UNKNOWN(-1L);

  private static final Long2ObjectHashMap<MqttTime> VALUE_BY_LONG;

  static {
    Long2ObjectHashMap<MqttTime> valueByLong = new Long2ObjectHashMap<>(1, 0.9f);
    valueByLong.put(-1L, UNKNOWN);
    VALUE_BY_LONG = valueByLong;
  }

  private final long value;

  MqttTime(long value) {
    this.value = value;
  }

  public long value() {
    return value;
  }

  public static MqttTime valueOf(long value) {
    return VALUE_BY_LONG.get(value);
  }
}
