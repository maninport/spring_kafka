package com.course.kafka.manin.broker.schema;

import com.course.kafka.manin.broker.message.KafkaConnectSchema;
import com.course.kafka.manin.broker.message.KafkaConnectSchema.Type;

public class KafkaConnectPersonAddressTargetKey {
    private static KafkaConnectSchema instance;

    static {
        instance = new KafkaConnectSchema(Type.int32.toString(), false, null, null);
    }

    private KafkaConnectPersonAddressTargetKey() {
    }

    public static KafkaConnectSchema instance() {
        return instance;
    }
}
