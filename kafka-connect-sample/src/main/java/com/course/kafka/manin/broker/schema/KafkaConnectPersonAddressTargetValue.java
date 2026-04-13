package com.course.kafka.manin.broker.schema;

import java.util.ArrayList;
import java.util.List;

import com.course.kafka.manin.broker.message.KafkaConnectSchema;
import com.course.kafka.manin.broker.message.KafkaConnectSchema.Type;

public class KafkaConnectPersonAddressTargetValue {
    private static KafkaConnectSchema instance;

    static {
        List<KafkaConnectSchema> fields = new ArrayList<>();
        fields.add(new KafkaConnectSchema(Type.int32.toString(), false, "person_id", null));
        fields.add(new KafkaConnectSchema(Type.string.toString(), true, "full_name", null));
        fields.add(new KafkaConnectSchema(Type.string.toString(), true, "email", null));
        fields.add(new KafkaConnectSchema(Type.int32.toString(), false, "address_id", null));
        fields.add(new KafkaConnectSchema(Type.string.toString(), true, "address", null));
        fields.add(new KafkaConnectSchema(Type.string.toString(), true, "city", null));
        fields.add(new KafkaConnectSchema(Type.string.toString(), true, "postal_code", null));

        instance.setType(Type.struct.toString());
        instance.setOptional(false);
        instance.setFields(fields);
    }

    private KafkaConnectPersonAddressTargetValue() {
    }

    public static KafkaConnectSchema instance() {
        return instance;
    }
}
