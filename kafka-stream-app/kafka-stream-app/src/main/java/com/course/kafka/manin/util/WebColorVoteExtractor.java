package com.course.kafka.manin.util;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.streams.processor.TimestampExtractor;

import com.course.kafka.manin.broker.message.OnlinePaymentMessage;
import com.course.kafka.manin.broker.message.WebColorVoteMessage;

public class WebColorVoteExtractor implements TimestampExtractor {

    @Override
    public long extract(ConsumerRecord<Object, Object> record, long partitionTime) {
        var webColorVote = (WebColorVoteMessage) record.value();
        return webColorVote != null ? webColorVote.getVoteDateTime().toInstant().toEpochMilli()
                : record.timestamp();
    }

}
