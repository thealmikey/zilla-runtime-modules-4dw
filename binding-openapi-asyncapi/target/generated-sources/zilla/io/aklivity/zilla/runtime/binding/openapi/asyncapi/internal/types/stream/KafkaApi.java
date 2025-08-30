// TODO: license
package io.aklivity.zilla.runtime.binding.openapi.asyncapi.internal.types.stream;

public enum KafkaApi {
  REQUEST(250),

  RESPONSE(251),

  CONSUMER(252),

  GROUP(253),

  BOOTSTRAP(254),

  MERGED(255),

  DESCRIBE_CLUSTER(60),

  ALTER_CONFIGS(33),

  INIT_PRODUCER_ID(22),

  DELETE_TOPICS(20),

  CREATE_TOPICS(19),

  META(3),

  OFFSET_COMMIT(8),

  OFFSET_FETCH(9),

  DESCRIBE(32),

  FETCH(1),

  PRODUCE(0);

  private final int value;

  KafkaApi(int value) {
    this.value = value;
  }

  public int value() {
    return value;
  }

  public static KafkaApi valueOf(int value) {
    switch (value) {
      case 250: {
        return REQUEST;
      }
      case 251: {
        return RESPONSE;
      }
      case 252: {
        return CONSUMER;
      }
      case 253: {
        return GROUP;
      }
      case 254: {
        return BOOTSTRAP;
      }
      case 255: {
        return MERGED;
      }
      case 60: {
        return DESCRIBE_CLUSTER;
      }
      case 33: {
        return ALTER_CONFIGS;
      }
      case 22: {
        return INIT_PRODUCER_ID;
      }
      case 20: {
        return DELETE_TOPICS;
      }
      case 19: {
        return CREATE_TOPICS;
      }
      case 3: {
        return META;
      }
      case 8: {
        return OFFSET_COMMIT;
      }
      case 9: {
        return OFFSET_FETCH;
      }
      case 32: {
        return DESCRIBE;
      }
      case 1: {
        return FETCH;
      }
      case 0: {
        return PRODUCE;
      }
    }
    return null;
  }
}
