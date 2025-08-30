// TODO: license
package io.aklivity.zilla.runtime.binding.mqtt.internal.types.codec;

public enum MqttPacketType {
  RESERVED,

  CONNECT,

  CONNACK,

  PUBLISH,

  PUBACK,

  PUBREC,

  PUBREL,

  PUBCOMP,

  SUBSCRIBE,

  SUBACK,

  UNSUBSCRIBE,

  UNSUBACK,

  PINGREQ,

  PINGRESP,

  DISCONNECT,

  AUTH;

  public static MqttPacketType valueOf(int ordinal) {
    switch (ordinal) {
      case 0: {
        return RESERVED;
      }
      case 1: {
        return CONNECT;
      }
      case 2: {
        return CONNACK;
      }
      case 3: {
        return PUBLISH;
      }
      case 4: {
        return PUBACK;
      }
      case 5: {
        return PUBREC;
      }
      case 6: {
        return PUBREL;
      }
      case 7: {
        return PUBCOMP;
      }
      case 8: {
        return SUBSCRIBE;
      }
      case 9: {
        return SUBACK;
      }
      case 10: {
        return UNSUBSCRIBE;
      }
      case 11: {
        return UNSUBACK;
      }
      case 12: {
        return PINGREQ;
      }
      case 13: {
        return PINGRESP;
      }
      case 14: {
        return DISCONNECT;
      }
      case 15: {
        return AUTH;
      }
    }
    return null;
  }
}
