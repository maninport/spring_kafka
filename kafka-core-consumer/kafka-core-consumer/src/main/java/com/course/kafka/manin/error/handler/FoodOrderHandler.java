package com.course.kafka.manin.error.handler;

import org.apache.kafka.clients.consumer.Consumer;
import org.slf4j.Logger;
import org.springframework.kafka.listener.ConsumerAwareListenerErrorHandler;
import org.springframework.kafka.listener.ListenerExecutionFailedException;
import org.springframework.messaging.Message;
import org.springframework.stereotype.Service;

@Service(value = "myFoodOrderErrorHandler")
public class FoodOrderHandler implements ConsumerAwareListenerErrorHandler {

    private static final Logger logger = org.slf4j.LoggerFactory.getLogger(FoodOrderHandler.class);

    @Override
    public Object handleError(Message<?> message, ListenerExecutionFailedException exception, Consumer<?, ?> consumer) {
        logger.error("Food Order Error sending to ElasticSearch (example): {}", message.getPayload().toString(),
                exception.getMessage());
        return null;
    }

}
