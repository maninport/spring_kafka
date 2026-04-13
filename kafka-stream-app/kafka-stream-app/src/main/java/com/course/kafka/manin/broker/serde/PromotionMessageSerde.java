package com.course.kafka.manin.broker.serde;

import com.course.kafka.manin.broker.message.PromotionMessage;

public class PromotionMessageSerde extends CustomJsonSerde<PromotionMessage> {

    public PromotionMessageSerde() {
        super(new CustomerJsonSerializer<>(), new CustomJsonDeserializer<>(PromotionMessage.class));
    }

    // Additional methods specific to PromotionMessage can be added here if needed

}
