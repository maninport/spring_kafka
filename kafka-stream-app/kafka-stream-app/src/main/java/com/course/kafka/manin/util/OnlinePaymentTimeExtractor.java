package com.course.kafka.manin.util;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.streams.processor.TimestampExtractor;

import com.course.kafka.manin.broker.message.OnlinePaymentMessage;

public class OnlinePaymentTimeExtractor implements TimestampExtractor {

    @Override
    public long extract(ConsumerRecord<Object, Object> record, long partitionTime) {
        var onlinePayment = (OnlinePaymentMessage) record.value();
        return onlinePayment != null ? onlinePayment.getPaymentDateTime().toInstant().toEpochMilli()
                : record.timestamp();
    }

}
