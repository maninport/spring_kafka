package com.course.kafka.manin.broker.stream.feedback.rating;

import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.state.Stores;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.support.serializer.JsonSerde;
import org.springframework.stereotype.Component;

import com.course.kafka.manin.broker.message.FeedbackMessage;
import com.course.kafka.manin.broker.message.FeedbackOneRatingMessage;
import com.course.kafka.manin.broker.message.FeedbackTwoRatingMessage;

@Component
public class FeedbackRatingTwoStream {

    @Autowired
    void kstreamFeedbackRatingTwo(StreamsBuilder builder) {
        var stringSerdes = org.apache.kafka.common.serialization.Serdes.String();
        var feedbackSerdes = new JsonSerde<>(FeedbackMessage.class);
        var feedbackRatingTwoSerdes = new JsonSerde<>(FeedbackTwoRatingMessage.class);
        var feedbackRatingStoreSerdes = new JsonSerde<>(FeedbackRatingTwoStoreValue.class);
        var stateStoreName = "feedbackRatingTwoStateStore";

        var storeSupplier = Stores.inMemoryKeyValueStore(stateStoreName);
        var storeBuilder = Stores.keyValueStoreBuilder(storeSupplier, stringSerdes, feedbackRatingStoreSerdes);
        builder.addStateStore(storeBuilder);

        builder.stream("t-commodity-feedback", Consumed.with(stringSerdes, feedbackSerdes))
                .processValues(() -> new FeedbackRatingTwoFixedKeyProcessor(stateStoreName), stateStoreName)
                .to("t-commodity-feedback-rating-two",
                        Produced.with(stringSerdes, feedbackRatingTwoSerdes));
    }

}
