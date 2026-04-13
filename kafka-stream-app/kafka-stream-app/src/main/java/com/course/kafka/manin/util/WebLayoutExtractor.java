package com.course.kafka.manin.util;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.streams.processor.TimestampExtractor;

import com.course.kafka.manin.broker.message.OnlinePaymentMessage;
import com.course.kafka.manin.broker.message.WebColorVoteMessage;
import com.course.kafka.manin.broker.message.WebLayoutVoteMessage;

public class WebLayoutExtractor implements TimestampExtractor {

    @Override
    public long extract(ConsumerRecord<Object, Object> record, long partitionTime) {
        var webLayoutVote = (WebLayoutVoteMessage) record.value();
        return webLayoutVote != null ? webLayoutVote.getVoteDateTime().toInstant().toEpochMilli()
                : record.timestamp();
    }

}
