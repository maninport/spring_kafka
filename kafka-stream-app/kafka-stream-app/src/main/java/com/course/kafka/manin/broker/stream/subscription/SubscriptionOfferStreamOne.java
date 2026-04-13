package com.course.kafka.manin.broker.stream.subscription;

import java.util.concurrent.Flow.Subscription;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Joined;
import org.apache.kafka.streams.kstream.Produced;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.support.serializer.JsonSerde;
import org.springframework.stereotype.Component;

import com.course.kafka.manin.broker.message.SubscriptionOfferMessage;
import com.course.kafka.manin.broker.message.SubscriptionPurchaseMessage;
import com.course.kafka.manin.broker.message.SubscriptionUserMessage;

// @Component
public class SubscriptionOfferStreamOne {

        SubscriptionOfferMessage joiner(SubscriptionPurchaseMessage purchase, SubscriptionUserMessage user) {
                SubscriptionOfferMessage offer = new SubscriptionOfferMessage();
                offer.setUsername(purchase.getUsername());
                offer.setDuration(user.getDuration());
                offer.setSubscriptionNumber(purchase.getSubscriptionNumber());
                return offer;
        }

        @Autowired
        void kstreamSubscriptionStreamOne(StreamsBuilder builder) {
                var stringSerdes = Serdes.String();
                var purchaseSerdes = new JsonSerde<>(SubscriptionPurchaseMessage.class);
                var userSerdes = new JsonSerde<>(SubscriptionUserMessage.class);
                var offerSerdes = new JsonSerde<>(SubscriptionOfferMessage.class);

                var purchaseStream = builder.stream("t-commodity-subscription-purchase",
                                Consumed.with(stringSerdes, purchaseSerdes));

                var userStream = builder.table("t-commodity-subscription-user",
                                Consumed.with(stringSerdes, userSerdes));
                purchaseStream.join(userStream, this::joiner, Joined.with(stringSerdes, purchaseSerdes, userSerdes))
                                .to("t-commodity-subscription-offer-one",
                                                Produced.with(stringSerdes, offerSerdes));
        }

}
