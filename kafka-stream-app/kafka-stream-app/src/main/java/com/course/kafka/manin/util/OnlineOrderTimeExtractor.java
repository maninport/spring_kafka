package com.course.kafka.manin.util;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.streams.processor.TimestampExtractor;

import com.course.kafka.manin.broker.message.OnlineOrderMessage;

public class OnlineOrderTimeExtractor implements TimestampExtractor {

    @Override
    public long extract(ConsumerRecord<Object, Object> record, long partitionTime) {
        var onlineOrder = (OnlineOrderMessage) record.value();
        return onlineOrder != null ? onlineOrder.getOrderDateTime().toInstant().toEpochMilli()
                : record.timestamp();
    }

}
