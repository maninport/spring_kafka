package com.course.kafka.manin.broker.stream.flashsale;

import java.time.OffsetDateTime;

import org.apache.kafka.streams.kstream.ValueTransformer;
import org.apache.kafka.streams.processor.ProcessorContext;

import com.course.kafka.manin.broker.message.FlashSaleVoteMessage;

public class FlashSaleVoteTwoTransformer implements ValueTransformer<FlashSaleVoteMessage, FlashSaleVoteMessage> {

    private long voteStartTime;
    private long voteEndTime;
    private ProcessorContext context;

    public FlashSaleVoteTwoTransformer(OffsetDateTime voteStartTime, OffsetDateTime voteEndTime) {
        this.voteStartTime = voteStartTime.toInstant().toEpochMilli();
        this.voteEndTime = voteEndTime.toInstant().toEpochMilli();
    }

    @Override
    public void init(ProcessorContext context) {
        this.context = context;
    }

    @Override
    public FlashSaleVoteMessage transform(FlashSaleVoteMessage value) {
        var timestamp = context.timestamp();
        return timestamp >= voteStartTime && timestamp <= voteEndTime ? value : null;
    }

    @Override
    public void close() {
    }

}
