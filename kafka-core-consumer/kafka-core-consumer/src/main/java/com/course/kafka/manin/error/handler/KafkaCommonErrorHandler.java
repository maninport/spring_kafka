package com.course.kafka.manin.error.handler;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.stereotype.Component;

@Component
public class KafkaCommonErrorHandler implements CommonErrorHandler {

    private static final Logger logger = org.slf4j.LoggerFactory.getLogger(KafkaCommonErrorHandler.class);

    @Override
    public boolean handleOne(Exception thrownException, org.apache.kafka.clients.consumer.ConsumerRecord<?, ?> record,
            Consumer<?, ?> consumer,
            MessageListenerContainer container) {
        // Handle the error for a specific consumer and record
        logger.error("handleOne() for: {}", record.value().toString());
        return true;
    }

    public void handleGlobal(Exception exception, Consumer<?, ?> consumer,
            ConsumerRecord<?, ?> record,
            MessageListenerContainer container) {
        // Handle the error globally for all consumers
        // This could be logging, sending to a dead-letter topic, etc.
        logger.error("handleGlobal() for: {}", record.value().toString());
    }

    // Other methods can be overridden as needed

}
