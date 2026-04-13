package com.course.kafka.manin.broker.serde;

import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serializer;

public class CustomJsonSerde<T> implements Serde<T> {

    private final CustomerJsonSerializer<T> serializer;
    private final CustomJsonDeserializer<T> deserializer;

    // create constructor using all fields
    public CustomJsonSerde(CustomerJsonSerializer<T> serializer, CustomJsonDeserializer<T> deserializer) {
        this.serializer = serializer;
        this.deserializer = deserializer;
    }

    @Override
    public Serializer<T> serializer() {
        // TODO Auto-generated method stub
        return serializer;
    }

    @Override
    public Deserializer<T> deserializer() {
        // TODO Auto-generated method stub
        return deserializer;
    }

}
