// TODO: license
package io.aklivity.zilla.runtime.binding.mqtt.internal.types.codec;

import io.aklivity.zilla.runtime.binding.mqtt.internal.types.Flyweight;
import io.aklivity.zilla.runtime.binding.mqtt.internal.types.String16FW;
import io.aklivity.zilla.runtime.binding.mqtt.internal.types.StringFW;
import io.aklivity.zilla.runtime.binding.mqtt.internal.types.Varuint32FW;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.function.Consumer;
import org.agrona.BitUtil;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

public final class MqttPropertyFW extends Flyweight {
  private static final int FIELD_SIZE_KIND = BitUtil.SIZE_OF_BYTE;

  private static final int FIELD_OFFSET_KIND = 0;

  public static final int KIND_PAYLOAD_FORMAT = 1;

  public static final int FIELD_OFFSET_PAYLOAD_FORMAT = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  private static final int FIELD_SIZE_PAYLOAD_FORMAT = BitUtil.SIZE_OF_BYTE;

  public static final int KIND_EXPIRY_INTERVAL = 2;

  public static final int FIELD_OFFSET_EXPIRY_INTERVAL = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  private static final int FIELD_SIZE_EXPIRY_INTERVAL = BitUtil.SIZE_OF_INT;

  public static final int KIND_CONTENT_TYPE = 3;

  public static final int FIELD_OFFSET_CONTENT_TYPE = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  public static final int KIND_RESPONSE_TOPIC = 8;

  public static final int FIELD_OFFSET_RESPONSE_TOPIC = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  public static final int KIND_CORRELATION_DATA = 9;

  public static final int FIELD_OFFSET_CORRELATION_DATA = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  public static final int KIND_SUBSCRIPTION_ID = 11;

  public static final int FIELD_OFFSET_SUBSCRIPTION_ID = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  public static final int KIND_SESSION_EXPIRY = 17;

  public static final int FIELD_OFFSET_SESSION_EXPIRY = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  private static final int FIELD_SIZE_SESSION_EXPIRY = BitUtil.SIZE_OF_INT;

  public static final int KIND_ASSIGNED_CLIENT_ID = 18;

  public static final int FIELD_OFFSET_ASSIGNED_CLIENT_ID = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  public static final int KIND_SERVER_KEEP_ALIVE = 19;

  public static final int FIELD_OFFSET_SERVER_KEEP_ALIVE = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  private static final int FIELD_SIZE_SERVER_KEEP_ALIVE = BitUtil.SIZE_OF_SHORT;

  public static final int KIND_AUTHENTICATION_METHOD = 21;

  public static final int FIELD_OFFSET_AUTHENTICATION_METHOD = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  public static final int KIND_AUTHENTICATION_DATA = 22;

  public static final int FIELD_OFFSET_AUTHENTICATION_DATA = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  public static final int KIND_REQUEST_PROBLEM_INFORMATION = 23;

  public static final int FIELD_OFFSET_REQUEST_PROBLEM_INFORMATION = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  private static final int FIELD_SIZE_REQUEST_PROBLEM_INFORMATION = BitUtil.SIZE_OF_BYTE;

  public static final int KIND_WILL_DELAY_INTERVAL = 24;

  public static final int FIELD_OFFSET_WILL_DELAY_INTERVAL = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  private static final int FIELD_SIZE_WILL_DELAY_INTERVAL = BitUtil.SIZE_OF_INT;

  public static final int KIND_REQUEST_RESPONSE_INFORMATION = 25;

  public static final int FIELD_OFFSET_REQUEST_RESPONSE_INFORMATION = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  private static final int FIELD_SIZE_REQUEST_RESPONSE_INFORMATION = BitUtil.SIZE_OF_BYTE;

  public static final int KIND_RESPONSE_INFORMATION = 26;

  public static final int FIELD_OFFSET_RESPONSE_INFORMATION = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  public static final int KIND_SERVER_REFERENCE = 28;

  public static final int FIELD_OFFSET_SERVER_REFERENCE = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  public static final int KIND_REASON_STRING = 31;

  public static final int FIELD_OFFSET_REASON_STRING = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  public static final int KIND_RECEIVE_MAXIMUM = 33;

  public static final int FIELD_OFFSET_RECEIVE_MAXIMUM = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  private static final int FIELD_SIZE_RECEIVE_MAXIMUM = BitUtil.SIZE_OF_SHORT;

  public static final int KIND_TOPIC_ALIAS_MAXIMUM = 34;

  public static final int FIELD_OFFSET_TOPIC_ALIAS_MAXIMUM = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  private static final int FIELD_SIZE_TOPIC_ALIAS_MAXIMUM = BitUtil.SIZE_OF_SHORT;

  public static final int KIND_TOPIC_ALIAS = 35;

  public static final int FIELD_OFFSET_TOPIC_ALIAS = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  private static final int FIELD_SIZE_TOPIC_ALIAS = BitUtil.SIZE_OF_SHORT;

  public static final int KIND_MAXIMUM_QO_S = 36;

  public static final int FIELD_OFFSET_MAXIMUM_QO_S = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  private static final int FIELD_SIZE_MAXIMUM_QO_S = BitUtil.SIZE_OF_BYTE;

  public static final int KIND_RETAIN_AVAILABLE = 37;

  public static final int FIELD_OFFSET_RETAIN_AVAILABLE = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  private static final int FIELD_SIZE_RETAIN_AVAILABLE = BitUtil.SIZE_OF_BYTE;

  public static final int KIND_USER_PROPERTY = 38;

  public static final int FIELD_OFFSET_USER_PROPERTY = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  public static final int KIND_MAXIMUM_PACKET_SIZE = 39;

  public static final int FIELD_OFFSET_MAXIMUM_PACKET_SIZE = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  private static final int FIELD_SIZE_MAXIMUM_PACKET_SIZE = BitUtil.SIZE_OF_INT;

  public static final int KIND_WILDCARD_SUBSCRIPTION_AVAILABLE = 40;

  public static final int FIELD_OFFSET_WILDCARD_SUBSCRIPTION_AVAILABLE = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  private static final int FIELD_SIZE_WILDCARD_SUBSCRIPTION_AVAILABLE = BitUtil.SIZE_OF_BYTE;

  public static final int KIND_SUBSCRIPTION_IDS_AVAILABLE = 41;

  public static final int FIELD_OFFSET_SUBSCRIPTION_IDS_AVAILABLE = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  private static final int FIELD_SIZE_SUBSCRIPTION_IDS_AVAILABLE = BitUtil.SIZE_OF_BYTE;

  public static final int KIND_SHARED_SUBSCRIPTION_AVAILABLE = 42;

  public static final int FIELD_OFFSET_SHARED_SUBSCRIPTION_AVAILABLE = FIELD_OFFSET_KIND + FIELD_SIZE_KIND;

  private static final int FIELD_SIZE_SHARED_SUBSCRIPTION_AVAILABLE = BitUtil.SIZE_OF_BYTE;

  private String16FW contentTypeRO;

  private String16FW responseTopicRO;

  private BinaryFW correlationDataRO;

  private Varuint32FW subscriptionIdRO;

  private String16FW assignedClientIdRO;

  private String16FW authenticationMethodRO;

  private BinaryFW authenticationDataRO;

  private String16FW responseInformationRO;

  private String16FW serverReferenceRO;

  private String16FW reasonStringRO;

  private MqttUserPropertyFW userPropertyRO;

  public int kind() {
    return buffer().getByte(offset() + FIELD_OFFSET_KIND) & 0xFF;
  }

  public int payloadFormat() {
    return (int)(buffer().getByte(offset() + FIELD_OFFSET_PAYLOAD_FORMAT) & 0xFF);
  }

  public int expiryInterval() {
    return buffer().getInt(offset() + FIELD_OFFSET_EXPIRY_INTERVAL, ByteOrder.BIG_ENDIAN);
  }

  public String16FW contentType() {
    if (contentTypeRO == null) {
      contentTypeRO = new String16FW(ByteOrder.BIG_ENDIAN);
    }
    return contentTypeRO;
  }

  public String16FW responseTopic() {
    if (responseTopicRO == null) {
      responseTopicRO = new String16FW(ByteOrder.BIG_ENDIAN);
    }
    return responseTopicRO;
  }

  public BinaryFW correlationData() {
    if (correlationDataRO == null) {
      correlationDataRO = new BinaryFW();
    }
    return correlationDataRO;
  }

  public Varuint32FW subscriptionId() {
    if (subscriptionIdRO == null) {
      subscriptionIdRO = new Varuint32FW();
    }
    return subscriptionIdRO;
  }

  public long sessionExpiry() {
    return (long)(buffer().getInt(offset() + FIELD_OFFSET_SESSION_EXPIRY, ByteOrder.BIG_ENDIAN) & 0xFFFF_FFFF);
  }

  public String16FW assignedClientId() {
    if (assignedClientIdRO == null) {
      assignedClientIdRO = new String16FW(ByteOrder.BIG_ENDIAN);
    }
    return assignedClientIdRO;
  }

  public int serverKeepAlive() {
    return (int)(buffer().getShort(offset() + FIELD_OFFSET_SERVER_KEEP_ALIVE, ByteOrder.BIG_ENDIAN) & 0xFFFF);
  }

  public String16FW authenticationMethod() {
    if (authenticationMethodRO == null) {
      authenticationMethodRO = new String16FW(ByteOrder.BIG_ENDIAN);
    }
    return authenticationMethodRO;
  }

  public BinaryFW authenticationData() {
    if (authenticationDataRO == null) {
      authenticationDataRO = new BinaryFW();
    }
    return authenticationDataRO;
  }

  public int requestProblemInformation() {
    return (int)(buffer().getByte(offset() + FIELD_OFFSET_REQUEST_PROBLEM_INFORMATION) & 0xFF);
  }

  public int willDelayInterval() {
    return buffer().getInt(offset() + FIELD_OFFSET_WILL_DELAY_INTERVAL, ByteOrder.BIG_ENDIAN);
  }

  public int requestResponseInformation() {
    return (int)(buffer().getByte(offset() + FIELD_OFFSET_REQUEST_RESPONSE_INFORMATION) & 0xFF);
  }

  public String16FW responseInformation() {
    if (responseInformationRO == null) {
      responseInformationRO = new String16FW(ByteOrder.BIG_ENDIAN);
    }
    return responseInformationRO;
  }

  public String16FW serverReference() {
    if (serverReferenceRO == null) {
      serverReferenceRO = new String16FW(ByteOrder.BIG_ENDIAN);
    }
    return serverReferenceRO;
  }

  public String16FW reasonString() {
    if (reasonStringRO == null) {
      reasonStringRO = new String16FW(ByteOrder.BIG_ENDIAN);
    }
    return reasonStringRO;
  }

  public int receiveMaximum() {
    return (int)(buffer().getShort(offset() + FIELD_OFFSET_RECEIVE_MAXIMUM, ByteOrder.BIG_ENDIAN) & 0xFFFF);
  }

  public int topicAliasMaximum() {
    return (int)(buffer().getShort(offset() + FIELD_OFFSET_TOPIC_ALIAS_MAXIMUM, ByteOrder.BIG_ENDIAN) & 0xFFFF);
  }

  public int topicAlias() {
    return (int)(buffer().getShort(offset() + FIELD_OFFSET_TOPIC_ALIAS, ByteOrder.BIG_ENDIAN) & 0xFFFF);
  }

  public int maximumQoS() {
    return (int)(buffer().getByte(offset() + FIELD_OFFSET_MAXIMUM_QO_S) & 0xFF);
  }

  public int retainAvailable() {
    return (int)(buffer().getByte(offset() + FIELD_OFFSET_RETAIN_AVAILABLE) & 0xFF);
  }

  public MqttUserPropertyFW userProperty() {
    if (userPropertyRO == null) {
      userPropertyRO = new MqttUserPropertyFW();
    }
    return userPropertyRO;
  }

  public long maximumPacketSize() {
    return (long)(buffer().getInt(offset() + FIELD_OFFSET_MAXIMUM_PACKET_SIZE, ByteOrder.BIG_ENDIAN) & 0xFFFF_FFFF);
  }

  public int wildcardSubscriptionAvailable() {
    return (int)(buffer().getByte(offset() + FIELD_OFFSET_WILDCARD_SUBSCRIPTION_AVAILABLE) & 0xFF);
  }

  public int subscriptionIdsAvailable() {
    return (int)(buffer().getByte(offset() + FIELD_OFFSET_SUBSCRIPTION_IDS_AVAILABLE) & 0xFF);
  }

  public int sharedSubscriptionAvailable() {
    return (int)(buffer().getByte(offset() + FIELD_OFFSET_SHARED_SUBSCRIPTION_AVAILABLE) & 0xFF);
  }

  @Override
  public MqttPropertyFW tryWrap(DirectBuffer buffer, int offset, int maxLimit) {
    if (super.tryWrap(buffer, offset, maxLimit) == null) {
      return null;
    }
    switch (kind()) {
      case KIND_PAYLOAD_FORMAT: {
        break;
      }
      case KIND_EXPIRY_INTERVAL: {
        break;
      }
      case KIND_CONTENT_TYPE: {
        if (contentType().tryWrap(buffer, offset + FIELD_OFFSET_CONTENT_TYPE, maxLimit) == null) {
          return null;
        }
        break;
      }
      case KIND_RESPONSE_TOPIC: {
        if (responseTopic().tryWrap(buffer, offset + FIELD_OFFSET_RESPONSE_TOPIC, maxLimit) == null) {
          return null;
        }
        break;
      }
      case KIND_CORRELATION_DATA: {
        if (correlationData().tryWrap(buffer, offset + FIELD_OFFSET_CORRELATION_DATA, maxLimit) == null) {
          return null;
        }
        break;
      }
      case KIND_SUBSCRIPTION_ID: {
        if (subscriptionId().tryWrap(buffer, offset + FIELD_OFFSET_SUBSCRIPTION_ID, maxLimit) == null) {
          return null;
        }
        break;
      }
      case KIND_SESSION_EXPIRY: {
        break;
      }
      case KIND_ASSIGNED_CLIENT_ID: {
        if (assignedClientId().tryWrap(buffer, offset + FIELD_OFFSET_ASSIGNED_CLIENT_ID, maxLimit) == null) {
          return null;
        }
        break;
      }
      case KIND_SERVER_KEEP_ALIVE: {
        break;
      }
      case KIND_AUTHENTICATION_METHOD: {
        if (authenticationMethod().tryWrap(buffer, offset + FIELD_OFFSET_AUTHENTICATION_METHOD, maxLimit) == null) {
          return null;
        }
        break;
      }
      case KIND_AUTHENTICATION_DATA: {
        if (authenticationData().tryWrap(buffer, offset + FIELD_OFFSET_AUTHENTICATION_DATA, maxLimit) == null) {
          return null;
        }
        break;
      }
      case KIND_REQUEST_PROBLEM_INFORMATION: {
        break;
      }
      case KIND_WILL_DELAY_INTERVAL: {
        break;
      }
      case KIND_REQUEST_RESPONSE_INFORMATION: {
        break;
      }
      case KIND_RESPONSE_INFORMATION: {
        if (responseInformation().tryWrap(buffer, offset + FIELD_OFFSET_RESPONSE_INFORMATION, maxLimit) == null) {
          return null;
        }
        break;
      }
      case KIND_SERVER_REFERENCE: {
        if (serverReference().tryWrap(buffer, offset + FIELD_OFFSET_SERVER_REFERENCE, maxLimit) == null) {
          return null;
        }
        break;
      }
      case KIND_REASON_STRING: {
        if (reasonString().tryWrap(buffer, offset + FIELD_OFFSET_REASON_STRING, maxLimit) == null) {
          return null;
        }
        break;
      }
      case KIND_RECEIVE_MAXIMUM: {
        break;
      }
      case KIND_TOPIC_ALIAS_MAXIMUM: {
        break;
      }
      case KIND_TOPIC_ALIAS: {
        break;
      }
      case KIND_MAXIMUM_QO_S: {
        break;
      }
      case KIND_RETAIN_AVAILABLE: {
        break;
      }
      case KIND_USER_PROPERTY: {
        if (userProperty().tryWrap(buffer, offset + FIELD_OFFSET_USER_PROPERTY, maxLimit) == null) {
          return null;
        }
        break;
      }
      case KIND_MAXIMUM_PACKET_SIZE: {
        break;
      }
      case KIND_WILDCARD_SUBSCRIPTION_AVAILABLE: {
        break;
      }
      case KIND_SUBSCRIPTION_IDS_AVAILABLE: {
        break;
      }
      case KIND_SHARED_SUBSCRIPTION_AVAILABLE: {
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
  public MqttPropertyFW wrap(DirectBuffer buffer, int offset, int maxLimit) {
    super.wrap(buffer, offset, maxLimit);
    switch (kind()) {
      case KIND_PAYLOAD_FORMAT: {
        break;
      }
      case KIND_EXPIRY_INTERVAL: {
        break;
      }
      case KIND_CONTENT_TYPE: {
        contentType().wrap(buffer, offset + FIELD_OFFSET_CONTENT_TYPE, maxLimit);
        break;
      }
      case KIND_RESPONSE_TOPIC: {
        responseTopic().wrap(buffer, offset + FIELD_OFFSET_RESPONSE_TOPIC, maxLimit);
        break;
      }
      case KIND_CORRELATION_DATA: {
        correlationData().wrap(buffer, offset + FIELD_OFFSET_CORRELATION_DATA, maxLimit);
        break;
      }
      case KIND_SUBSCRIPTION_ID: {
        subscriptionId().wrap(buffer, offset + FIELD_OFFSET_SUBSCRIPTION_ID, maxLimit);
        break;
      }
      case KIND_SESSION_EXPIRY: {
        break;
      }
      case KIND_ASSIGNED_CLIENT_ID: {
        assignedClientId().wrap(buffer, offset + FIELD_OFFSET_ASSIGNED_CLIENT_ID, maxLimit);
        break;
      }
      case KIND_SERVER_KEEP_ALIVE: {
        break;
      }
      case KIND_AUTHENTICATION_METHOD: {
        authenticationMethod().wrap(buffer, offset + FIELD_OFFSET_AUTHENTICATION_METHOD, maxLimit);
        break;
      }
      case KIND_AUTHENTICATION_DATA: {
        authenticationData().wrap(buffer, offset + FIELD_OFFSET_AUTHENTICATION_DATA, maxLimit);
        break;
      }
      case KIND_REQUEST_PROBLEM_INFORMATION: {
        break;
      }
      case KIND_WILL_DELAY_INTERVAL: {
        break;
      }
      case KIND_REQUEST_RESPONSE_INFORMATION: {
        break;
      }
      case KIND_RESPONSE_INFORMATION: {
        responseInformation().wrap(buffer, offset + FIELD_OFFSET_RESPONSE_INFORMATION, maxLimit);
        break;
      }
      case KIND_SERVER_REFERENCE: {
        serverReference().wrap(buffer, offset + FIELD_OFFSET_SERVER_REFERENCE, maxLimit);
        break;
      }
      case KIND_REASON_STRING: {
        reasonString().wrap(buffer, offset + FIELD_OFFSET_REASON_STRING, maxLimit);
        break;
      }
      case KIND_RECEIVE_MAXIMUM: {
        break;
      }
      case KIND_TOPIC_ALIAS_MAXIMUM: {
        break;
      }
      case KIND_TOPIC_ALIAS: {
        break;
      }
      case KIND_MAXIMUM_QO_S: {
        break;
      }
      case KIND_RETAIN_AVAILABLE: {
        break;
      }
      case KIND_USER_PROPERTY: {
        userProperty().wrap(buffer, offset + FIELD_OFFSET_USER_PROPERTY, maxLimit);
        break;
      }
      case KIND_MAXIMUM_PACKET_SIZE: {
        break;
      }
      case KIND_WILDCARD_SUBSCRIPTION_AVAILABLE: {
        break;
      }
      case KIND_SUBSCRIPTION_IDS_AVAILABLE: {
        break;
      }
      case KIND_SHARED_SUBSCRIPTION_AVAILABLE: {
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
      case KIND_PAYLOAD_FORMAT: {
        return offset() + FIELD_OFFSET_PAYLOAD_FORMAT + FIELD_SIZE_PAYLOAD_FORMAT;
      }
      case KIND_EXPIRY_INTERVAL: {
        return offset() + FIELD_OFFSET_EXPIRY_INTERVAL + FIELD_SIZE_EXPIRY_INTERVAL;
      }
      case KIND_CONTENT_TYPE: {
        return contentType().limit();
      }
      case KIND_RESPONSE_TOPIC: {
        return responseTopic().limit();
      }
      case KIND_CORRELATION_DATA: {
        return correlationData().limit();
      }
      case KIND_SUBSCRIPTION_ID: {
        return subscriptionId().limit();
      }
      case KIND_SESSION_EXPIRY: {
        return offset() + FIELD_OFFSET_SESSION_EXPIRY + FIELD_SIZE_SESSION_EXPIRY;
      }
      case KIND_ASSIGNED_CLIENT_ID: {
        return assignedClientId().limit();
      }
      case KIND_SERVER_KEEP_ALIVE: {
        return offset() + FIELD_OFFSET_SERVER_KEEP_ALIVE + FIELD_SIZE_SERVER_KEEP_ALIVE;
      }
      case KIND_AUTHENTICATION_METHOD: {
        return authenticationMethod().limit();
      }
      case KIND_AUTHENTICATION_DATA: {
        return authenticationData().limit();
      }
      case KIND_REQUEST_PROBLEM_INFORMATION: {
        return offset() + FIELD_OFFSET_REQUEST_PROBLEM_INFORMATION + FIELD_SIZE_REQUEST_PROBLEM_INFORMATION;
      }
      case KIND_WILL_DELAY_INTERVAL: {
        return offset() + FIELD_OFFSET_WILL_DELAY_INTERVAL + FIELD_SIZE_WILL_DELAY_INTERVAL;
      }
      case KIND_REQUEST_RESPONSE_INFORMATION: {
        return offset() + FIELD_OFFSET_REQUEST_RESPONSE_INFORMATION + FIELD_SIZE_REQUEST_RESPONSE_INFORMATION;
      }
      case KIND_RESPONSE_INFORMATION: {
        return responseInformation().limit();
      }
      case KIND_SERVER_REFERENCE: {
        return serverReference().limit();
      }
      case KIND_REASON_STRING: {
        return reasonString().limit();
      }
      case KIND_RECEIVE_MAXIMUM: {
        return offset() + FIELD_OFFSET_RECEIVE_MAXIMUM + FIELD_SIZE_RECEIVE_MAXIMUM;
      }
      case KIND_TOPIC_ALIAS_MAXIMUM: {
        return offset() + FIELD_OFFSET_TOPIC_ALIAS_MAXIMUM + FIELD_SIZE_TOPIC_ALIAS_MAXIMUM;
      }
      case KIND_TOPIC_ALIAS: {
        return offset() + FIELD_OFFSET_TOPIC_ALIAS + FIELD_SIZE_TOPIC_ALIAS;
      }
      case KIND_MAXIMUM_QO_S: {
        return offset() + FIELD_OFFSET_MAXIMUM_QO_S + FIELD_SIZE_MAXIMUM_QO_S;
      }
      case KIND_RETAIN_AVAILABLE: {
        return offset() + FIELD_OFFSET_RETAIN_AVAILABLE + FIELD_SIZE_RETAIN_AVAILABLE;
      }
      case KIND_USER_PROPERTY: {
        return userProperty().limit();
      }
      case KIND_MAXIMUM_PACKET_SIZE: {
        return offset() + FIELD_OFFSET_MAXIMUM_PACKET_SIZE + FIELD_SIZE_MAXIMUM_PACKET_SIZE;
      }
      case KIND_WILDCARD_SUBSCRIPTION_AVAILABLE: {
        return offset() + FIELD_OFFSET_WILDCARD_SUBSCRIPTION_AVAILABLE + FIELD_SIZE_WILDCARD_SUBSCRIPTION_AVAILABLE;
      }
      case KIND_SUBSCRIPTION_IDS_AVAILABLE: {
        return offset() + FIELD_OFFSET_SUBSCRIPTION_IDS_AVAILABLE + FIELD_SIZE_SUBSCRIPTION_IDS_AVAILABLE;
      }
      case KIND_SHARED_SUBSCRIPTION_AVAILABLE: {
        return offset() + FIELD_OFFSET_SHARED_SUBSCRIPTION_AVAILABLE + FIELD_SIZE_SHARED_SUBSCRIPTION_AVAILABLE;
      }
      default: {
        return offset();
      }
    }
  }

  @Override
  public String toString() {
    switch (kind()) {
      case KIND_PAYLOAD_FORMAT: {
        return String.format("MQTT_PROPERTY [payloadFormat=%d]", payloadFormat());
      }
      case KIND_EXPIRY_INTERVAL: {
        return String.format("MQTT_PROPERTY [expiryInterval=%d]", expiryInterval());
      }
      case KIND_CONTENT_TYPE: {
        return String.format("MQTT_PROPERTY [contentType=%s]", contentType().asString());
      }
      case KIND_RESPONSE_TOPIC: {
        return String.format("MQTT_PROPERTY [responseTopic=%s]", responseTopic().asString());
      }
      case KIND_CORRELATION_DATA: {
        return String.format("MQTT_PROPERTY [correlationData=%s]", correlationData());
      }
      case KIND_SUBSCRIPTION_ID: {
        return String.format("MQTT_PROPERTY [subscriptionId=%s]", subscriptionId());
      }
      case KIND_SESSION_EXPIRY: {
        return String.format("MQTT_PROPERTY [sessionExpiry=%d]", sessionExpiry());
      }
      case KIND_ASSIGNED_CLIENT_ID: {
        return String.format("MQTT_PROPERTY [assignedClientId=%s]", assignedClientId().asString());
      }
      case KIND_SERVER_KEEP_ALIVE: {
        return String.format("MQTT_PROPERTY [serverKeepAlive=%d]", serverKeepAlive());
      }
      case KIND_AUTHENTICATION_METHOD: {
        return String.format("MQTT_PROPERTY [authenticationMethod=%s]", authenticationMethod().asString());
      }
      case KIND_AUTHENTICATION_DATA: {
        return String.format("MQTT_PROPERTY [authenticationData=%s]", authenticationData());
      }
      case KIND_REQUEST_PROBLEM_INFORMATION: {
        return String.format("MQTT_PROPERTY [requestProblemInformation=%d]", requestProblemInformation());
      }
      case KIND_WILL_DELAY_INTERVAL: {
        return String.format("MQTT_PROPERTY [willDelayInterval=%d]", willDelayInterval());
      }
      case KIND_REQUEST_RESPONSE_INFORMATION: {
        return String.format("MQTT_PROPERTY [requestResponseInformation=%d]", requestResponseInformation());
      }
      case KIND_RESPONSE_INFORMATION: {
        return String.format("MQTT_PROPERTY [responseInformation=%s]", responseInformation().asString());
      }
      case KIND_SERVER_REFERENCE: {
        return String.format("MQTT_PROPERTY [serverReference=%s]", serverReference().asString());
      }
      case KIND_REASON_STRING: {
        return String.format("MQTT_PROPERTY [reasonString=%s]", reasonString().asString());
      }
      case KIND_RECEIVE_MAXIMUM: {
        return String.format("MQTT_PROPERTY [receiveMaximum=%d]", receiveMaximum());
      }
      case KIND_TOPIC_ALIAS_MAXIMUM: {
        return String.format("MQTT_PROPERTY [topicAliasMaximum=%d]", topicAliasMaximum());
      }
      case KIND_TOPIC_ALIAS: {
        return String.format("MQTT_PROPERTY [topicAlias=%d]", topicAlias());
      }
      case KIND_MAXIMUM_QO_S: {
        return String.format("MQTT_PROPERTY [maximumQoS=%d]", maximumQoS());
      }
      case KIND_RETAIN_AVAILABLE: {
        return String.format("MQTT_PROPERTY [retainAvailable=%d]", retainAvailable());
      }
      case KIND_USER_PROPERTY: {
        return String.format("MQTT_PROPERTY [userProperty=%s]", userProperty());
      }
      case KIND_MAXIMUM_PACKET_SIZE: {
        return String.format("MQTT_PROPERTY [maximumPacketSize=%d]", maximumPacketSize());
      }
      case KIND_WILDCARD_SUBSCRIPTION_AVAILABLE: {
        return String.format("MQTT_PROPERTY [wildcardSubscriptionAvailable=%d]", wildcardSubscriptionAvailable());
      }
      case KIND_SUBSCRIPTION_IDS_AVAILABLE: {
        return String.format("MQTT_PROPERTY [subscriptionIdsAvailable=%d]", subscriptionIdsAvailable());
      }
      case KIND_SHARED_SUBSCRIPTION_AVAILABLE: {
        return String.format("MQTT_PROPERTY [sharedSubscriptionAvailable=%d]", sharedSubscriptionAvailable());
      }
      default: {
        return String.format("MQTT_PROPERTY [unknown]");
      }
    }
  }

  public static final class Builder extends Flyweight.Builder<MqttPropertyFW> {
    private String16FW.Builder contentTypeRW;

    private String16FW.Builder responseTopicRW;

    private BinaryFW.Builder correlationDataRW;

    private Varuint32FW.Builder subscriptionIdRW;

    private String16FW.Builder assignedClientIdRW;

    private String16FW.Builder authenticationMethodRW;

    private BinaryFW.Builder authenticationDataRW;

    private String16FW.Builder responseInformationRW;

    private String16FW.Builder serverReferenceRW;

    private String16FW.Builder reasonStringRW;

    private MqttUserPropertyFW.Builder userPropertyRW;

    public Builder() {
      super(new MqttPropertyFW());
    }

    public Builder kind(int value) {
      buffer().putByte(offset() + FIELD_OFFSET_KIND, (byte)(value & 0xFF));
      return this;
    }

    public Builder payloadFormat(byte value) {
      kind(KIND_PAYLOAD_FORMAT);
      buffer().putByte(offset() + FIELD_OFFSET_PAYLOAD_FORMAT, value);
      limit(offset() + FIELD_OFFSET_PAYLOAD_FORMAT + FIELD_SIZE_PAYLOAD_FORMAT);
      return this;
    }

    public Builder expiryInterval(int value) {
      kind(KIND_EXPIRY_INTERVAL);
      buffer().putInt(offset() + FIELD_OFFSET_EXPIRY_INTERVAL, value, ByteOrder.BIG_ENDIAN);
      limit(offset() + FIELD_OFFSET_EXPIRY_INTERVAL + FIELD_SIZE_EXPIRY_INTERVAL);
      return this;
    }

    private String16FW.Builder contentType() {
      int newLimit = maxLimit();
      checkLimit(newLimit, maxLimit());
      if (contentTypeRW == null) {
        contentTypeRW = new String16FW.Builder(ByteOrder.BIG_ENDIAN);
      }
      return contentTypeRW.wrap(buffer(), offset() + FIELD_OFFSET_CONTENT_TYPE, newLimit);
    }

    public Builder contentType(String value) {
      kind(KIND_CONTENT_TYPE);
      String16FW.Builder contentType = contentType();
      contentType.set(value, StandardCharsets.UTF_8);
      limit(contentType.build().limit());
      return this;
    }

    public Builder contentType(StringFW value) {
      kind(KIND_CONTENT_TYPE);
      String16FW.Builder contentType = contentType();
      contentType.set(value);
      limit(contentType.build().limit());
      return this;
    }

    private String16FW.Builder responseTopic() {
      int newLimit = maxLimit();
      checkLimit(newLimit, maxLimit());
      if (responseTopicRW == null) {
        responseTopicRW = new String16FW.Builder(ByteOrder.BIG_ENDIAN);
      }
      return responseTopicRW.wrap(buffer(), offset() + FIELD_OFFSET_RESPONSE_TOPIC, newLimit);
    }

    public Builder responseTopic(String value) {
      kind(KIND_RESPONSE_TOPIC);
      String16FW.Builder responseTopic = responseTopic();
      responseTopic.set(value, StandardCharsets.UTF_8);
      limit(responseTopic.build().limit());
      return this;
    }

    public Builder responseTopic(StringFW value) {
      kind(KIND_RESPONSE_TOPIC);
      String16FW.Builder responseTopic = responseTopic();
      responseTopic.set(value);
      limit(responseTopic.build().limit());
      return this;
    }

    private BinaryFW.Builder correlationData() {
      int newLimit = maxLimit();
      checkLimit(newLimit, maxLimit());
      if (correlationDataRW == null) {
        correlationDataRW = new BinaryFW.Builder();
      }
      return correlationDataRW.wrap(buffer(), offset() + FIELD_OFFSET_CORRELATION_DATA, newLimit);
    }

    public Builder correlationData(Consumer<BinaryFW.Builder> mutator) {
      kind(KIND_CORRELATION_DATA);
      BinaryFW.Builder correlationData = correlationData();
      mutator.accept(correlationData);
      limit(correlationData.build().limit());
      return this;
    }

    public Builder correlationData(BinaryFW field) {
      kind(KIND_CORRELATION_DATA);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    private Varuint32FW.Builder subscriptionId() {
      int newLimit = maxLimit();
      checkLimit(newLimit, maxLimit());
      if (subscriptionIdRW == null) {
        subscriptionIdRW = new Varuint32FW.Builder();
      }
      return subscriptionIdRW.wrap(buffer(), offset() + FIELD_OFFSET_SUBSCRIPTION_ID, newLimit);
    }

    public Builder subscriptionId(Consumer<Varuint32FW.Builder> mutator) {
      kind(KIND_SUBSCRIPTION_ID);
      Varuint32FW.Builder subscriptionId = subscriptionId();
      mutator.accept(subscriptionId);
      limit(subscriptionId.build().limit());
      return this;
    }

    public Builder subscriptionId(Varuint32FW field) {
      kind(KIND_SUBSCRIPTION_ID);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    public Builder sessionExpiry(int value) {
      kind(KIND_SESSION_EXPIRY);
      buffer().putInt(offset() + FIELD_OFFSET_SESSION_EXPIRY, value, ByteOrder.BIG_ENDIAN);
      limit(offset() + FIELD_OFFSET_SESSION_EXPIRY + FIELD_SIZE_SESSION_EXPIRY);
      return this;
    }

    private String16FW.Builder assignedClientId() {
      int newLimit = maxLimit();
      checkLimit(newLimit, maxLimit());
      if (assignedClientIdRW == null) {
        assignedClientIdRW = new String16FW.Builder(ByteOrder.BIG_ENDIAN);
      }
      return assignedClientIdRW.wrap(buffer(), offset() + FIELD_OFFSET_ASSIGNED_CLIENT_ID, newLimit);
    }

    public Builder assignedClientId(String value) {
      kind(KIND_ASSIGNED_CLIENT_ID);
      String16FW.Builder assignedClientId = assignedClientId();
      assignedClientId.set(value, StandardCharsets.UTF_8);
      limit(assignedClientId.build().limit());
      return this;
    }

    public Builder assignedClientId(StringFW value) {
      kind(KIND_ASSIGNED_CLIENT_ID);
      String16FW.Builder assignedClientId = assignedClientId();
      assignedClientId.set(value);
      limit(assignedClientId.build().limit());
      return this;
    }

    public Builder serverKeepAlive(short value) {
      kind(KIND_SERVER_KEEP_ALIVE);
      buffer().putShort(offset() + FIELD_OFFSET_SERVER_KEEP_ALIVE, value, ByteOrder.BIG_ENDIAN);
      limit(offset() + FIELD_OFFSET_SERVER_KEEP_ALIVE + FIELD_SIZE_SERVER_KEEP_ALIVE);
      return this;
    }

    private String16FW.Builder authenticationMethod() {
      int newLimit = maxLimit();
      checkLimit(newLimit, maxLimit());
      if (authenticationMethodRW == null) {
        authenticationMethodRW = new String16FW.Builder(ByteOrder.BIG_ENDIAN);
      }
      return authenticationMethodRW.wrap(buffer(), offset() + FIELD_OFFSET_AUTHENTICATION_METHOD, newLimit);
    }

    public Builder authenticationMethod(String value) {
      kind(KIND_AUTHENTICATION_METHOD);
      String16FW.Builder authenticationMethod = authenticationMethod();
      authenticationMethod.set(value, StandardCharsets.UTF_8);
      limit(authenticationMethod.build().limit());
      return this;
    }

    public Builder authenticationMethod(StringFW value) {
      kind(KIND_AUTHENTICATION_METHOD);
      String16FW.Builder authenticationMethod = authenticationMethod();
      authenticationMethod.set(value);
      limit(authenticationMethod.build().limit());
      return this;
    }

    private BinaryFW.Builder authenticationData() {
      int newLimit = maxLimit();
      checkLimit(newLimit, maxLimit());
      if (authenticationDataRW == null) {
        authenticationDataRW = new BinaryFW.Builder();
      }
      return authenticationDataRW.wrap(buffer(), offset() + FIELD_OFFSET_AUTHENTICATION_DATA, newLimit);
    }

    public Builder authenticationData(Consumer<BinaryFW.Builder> mutator) {
      kind(KIND_AUTHENTICATION_DATA);
      BinaryFW.Builder authenticationData = authenticationData();
      mutator.accept(authenticationData);
      limit(authenticationData.build().limit());
      return this;
    }

    public Builder authenticationData(BinaryFW field) {
      kind(KIND_AUTHENTICATION_DATA);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    public Builder requestProblemInformation(byte value) {
      kind(KIND_REQUEST_PROBLEM_INFORMATION);
      buffer().putByte(offset() + FIELD_OFFSET_REQUEST_PROBLEM_INFORMATION, value);
      limit(offset() + FIELD_OFFSET_REQUEST_PROBLEM_INFORMATION + FIELD_SIZE_REQUEST_PROBLEM_INFORMATION);
      return this;
    }

    public Builder willDelayInterval(int value) {
      kind(KIND_WILL_DELAY_INTERVAL);
      buffer().putInt(offset() + FIELD_OFFSET_WILL_DELAY_INTERVAL, value, ByteOrder.BIG_ENDIAN);
      limit(offset() + FIELD_OFFSET_WILL_DELAY_INTERVAL + FIELD_SIZE_WILL_DELAY_INTERVAL);
      return this;
    }

    public Builder requestResponseInformation(byte value) {
      kind(KIND_REQUEST_RESPONSE_INFORMATION);
      buffer().putByte(offset() + FIELD_OFFSET_REQUEST_RESPONSE_INFORMATION, value);
      limit(offset() + FIELD_OFFSET_REQUEST_RESPONSE_INFORMATION + FIELD_SIZE_REQUEST_RESPONSE_INFORMATION);
      return this;
    }

    private String16FW.Builder responseInformation() {
      int newLimit = maxLimit();
      checkLimit(newLimit, maxLimit());
      if (responseInformationRW == null) {
        responseInformationRW = new String16FW.Builder(ByteOrder.BIG_ENDIAN);
      }
      return responseInformationRW.wrap(buffer(), offset() + FIELD_OFFSET_RESPONSE_INFORMATION, newLimit);
    }

    public Builder responseInformation(String value) {
      kind(KIND_RESPONSE_INFORMATION);
      String16FW.Builder responseInformation = responseInformation();
      responseInformation.set(value, StandardCharsets.UTF_8);
      limit(responseInformation.build().limit());
      return this;
    }

    public Builder responseInformation(StringFW value) {
      kind(KIND_RESPONSE_INFORMATION);
      String16FW.Builder responseInformation = responseInformation();
      responseInformation.set(value);
      limit(responseInformation.build().limit());
      return this;
    }

    private String16FW.Builder serverReference() {
      int newLimit = maxLimit();
      checkLimit(newLimit, maxLimit());
      if (serverReferenceRW == null) {
        serverReferenceRW = new String16FW.Builder(ByteOrder.BIG_ENDIAN);
      }
      return serverReferenceRW.wrap(buffer(), offset() + FIELD_OFFSET_SERVER_REFERENCE, newLimit);
    }

    public Builder serverReference(String value) {
      kind(KIND_SERVER_REFERENCE);
      String16FW.Builder serverReference = serverReference();
      serverReference.set(value, StandardCharsets.UTF_8);
      limit(serverReference.build().limit());
      return this;
    }

    public Builder serverReference(StringFW value) {
      kind(KIND_SERVER_REFERENCE);
      String16FW.Builder serverReference = serverReference();
      serverReference.set(value);
      limit(serverReference.build().limit());
      return this;
    }

    private String16FW.Builder reasonString() {
      int newLimit = maxLimit();
      checkLimit(newLimit, maxLimit());
      if (reasonStringRW == null) {
        reasonStringRW = new String16FW.Builder(ByteOrder.BIG_ENDIAN);
      }
      return reasonStringRW.wrap(buffer(), offset() + FIELD_OFFSET_REASON_STRING, newLimit);
    }

    public Builder reasonString(String value) {
      kind(KIND_REASON_STRING);
      String16FW.Builder reasonString = reasonString();
      reasonString.set(value, StandardCharsets.UTF_8);
      limit(reasonString.build().limit());
      return this;
    }

    public Builder reasonString(StringFW value) {
      kind(KIND_REASON_STRING);
      String16FW.Builder reasonString = reasonString();
      reasonString.set(value);
      limit(reasonString.build().limit());
      return this;
    }

    public Builder receiveMaximum(short value) {
      kind(KIND_RECEIVE_MAXIMUM);
      buffer().putShort(offset() + FIELD_OFFSET_RECEIVE_MAXIMUM, value, ByteOrder.BIG_ENDIAN);
      limit(offset() + FIELD_OFFSET_RECEIVE_MAXIMUM + FIELD_SIZE_RECEIVE_MAXIMUM);
      return this;
    }

    public Builder topicAliasMaximum(short value) {
      kind(KIND_TOPIC_ALIAS_MAXIMUM);
      buffer().putShort(offset() + FIELD_OFFSET_TOPIC_ALIAS_MAXIMUM, value, ByteOrder.BIG_ENDIAN);
      limit(offset() + FIELD_OFFSET_TOPIC_ALIAS_MAXIMUM + FIELD_SIZE_TOPIC_ALIAS_MAXIMUM);
      return this;
    }

    public Builder topicAlias(short value) {
      kind(KIND_TOPIC_ALIAS);
      buffer().putShort(offset() + FIELD_OFFSET_TOPIC_ALIAS, value, ByteOrder.BIG_ENDIAN);
      limit(offset() + FIELD_OFFSET_TOPIC_ALIAS + FIELD_SIZE_TOPIC_ALIAS);
      return this;
    }

    public Builder maximumQoS(byte value) {
      kind(KIND_MAXIMUM_QO_S);
      buffer().putByte(offset() + FIELD_OFFSET_MAXIMUM_QO_S, value);
      limit(offset() + FIELD_OFFSET_MAXIMUM_QO_S + FIELD_SIZE_MAXIMUM_QO_S);
      return this;
    }

    public Builder retainAvailable(byte value) {
      kind(KIND_RETAIN_AVAILABLE);
      buffer().putByte(offset() + FIELD_OFFSET_RETAIN_AVAILABLE, value);
      limit(offset() + FIELD_OFFSET_RETAIN_AVAILABLE + FIELD_SIZE_RETAIN_AVAILABLE);
      return this;
    }

    private MqttUserPropertyFW.Builder userProperty() {
      int newLimit = maxLimit();
      checkLimit(newLimit, maxLimit());
      if (userPropertyRW == null) {
        userPropertyRW = new MqttUserPropertyFW.Builder();
      }
      return userPropertyRW.wrap(buffer(), offset() + FIELD_OFFSET_USER_PROPERTY, newLimit);
    }

    public Builder userProperty(Consumer<MqttUserPropertyFW.Builder> mutator) {
      kind(KIND_USER_PROPERTY);
      MqttUserPropertyFW.Builder userProperty = userProperty();
      mutator.accept(userProperty);
      limit(userProperty.build().limit());
      return this;
    }

    public Builder userProperty(MqttUserPropertyFW field) {
      kind(KIND_USER_PROPERTY);
      int newLimit = limit() + field.sizeof();
      checkLimit(newLimit, maxLimit());
      buffer().putBytes(limit(), field.buffer(), field.offset(), field.sizeof());
      limit(newLimit);
      return this;
    }

    public Builder maximumPacketSize(int value) {
      kind(KIND_MAXIMUM_PACKET_SIZE);
      buffer().putInt(offset() + FIELD_OFFSET_MAXIMUM_PACKET_SIZE, value, ByteOrder.BIG_ENDIAN);
      limit(offset() + FIELD_OFFSET_MAXIMUM_PACKET_SIZE + FIELD_SIZE_MAXIMUM_PACKET_SIZE);
      return this;
    }

    public Builder wildcardSubscriptionAvailable(byte value) {
      kind(KIND_WILDCARD_SUBSCRIPTION_AVAILABLE);
      buffer().putByte(offset() + FIELD_OFFSET_WILDCARD_SUBSCRIPTION_AVAILABLE, value);
      limit(offset() + FIELD_OFFSET_WILDCARD_SUBSCRIPTION_AVAILABLE + FIELD_SIZE_WILDCARD_SUBSCRIPTION_AVAILABLE);
      return this;
    }

    public Builder subscriptionIdsAvailable(byte value) {
      kind(KIND_SUBSCRIPTION_IDS_AVAILABLE);
      buffer().putByte(offset() + FIELD_OFFSET_SUBSCRIPTION_IDS_AVAILABLE, value);
      limit(offset() + FIELD_OFFSET_SUBSCRIPTION_IDS_AVAILABLE + FIELD_SIZE_SUBSCRIPTION_IDS_AVAILABLE);
      return this;
    }

    public Builder sharedSubscriptionAvailable(byte value) {
      kind(KIND_SHARED_SUBSCRIPTION_AVAILABLE);
      buffer().putByte(offset() + FIELD_OFFSET_SHARED_SUBSCRIPTION_AVAILABLE, value);
      limit(offset() + FIELD_OFFSET_SHARED_SUBSCRIPTION_AVAILABLE + FIELD_SIZE_SHARED_SUBSCRIPTION_AVAILABLE);
      return this;
    }

    public Builder wrap(MutableDirectBuffer buffer, int offset, int maxLimit) {
      super.wrap(buffer, offset, maxLimit);
      return this;
    }
  }
}
