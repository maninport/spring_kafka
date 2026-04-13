package com.course.kafka.manin.broker.stream.flashsale;

import java.time.OffsetDateTime;

import org.apache.kafka.streams.processor.ProcessorContext;
import org.apache.kafka.streams.processor.api.FixedKeyProcessor;
import org.apache.kafka.streams.processor.api.FixedKeyProcessorContext;
import org.apache.kafka.streams.processor.api.FixedKeyRecord;

import com.course.kafka.manin.broker.message.FlashSaleVoteMessage;

public class FlashSaleKeyThreeFixedKeyProcessor
        implements FixedKeyProcessor<String, FlashSaleVoteMessage, FlashSaleVoteMessage> {

    private long voteStartTime;
    private long voteEndTime;
    private FixedKeyProcessorContext<String, FlashSaleVoteMessage> context;

    public FlashSaleKeyThreeFixedKeyProcessor(OffsetDateTime voteStartTime, OffsetDateTime voteEndTime) {
        this.voteStartTime = voteStartTime.toInstant().toEpochMilli();
        this.voteEndTime = voteEndTime.toInstant().toEpochMilli();
    }

    @Override
    public void init(FixedKeyProcessorContext<String, FlashSaleVoteMessage> context) {
        this.context = context;
    }

    @Override
    public void process(FixedKeyRecord<String, FlashSaleVoteMessage> record) {
        var timestamp = context.currentStreamTimeMs();
        if (timestamp >= voteStartTime && timestamp <= voteEndTime) {
            context.forward(record.withValue(record.value()));
        }
    }

}
