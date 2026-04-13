package com.course.kafka.manin.broker.stream.premium;

import java.util.List;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Joined;
import org.apache.kafka.streams.kstream.Produced;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.support.serializer.JsonSerde;
import org.springframework.stereotype.Component;

import com.course.kafka.manin.broker.message.PremiumOfferMessage;
import com.course.kafka.manin.broker.message.PremiumPurchaseMessage;
import com.course.kafka.manin.broker.message.PremiumUserMessage;

// @Component
public class PremiumOfferTwoStream {

        private PremiumOfferMessage joiner(PremiumPurchaseMessage purchase, PremiumUserMessage user) {
                var offer = new PremiumOfferMessage();
                offer.setUsername(purchase.getUsername());
                offer.setPurchaseNumber(purchase.getPurchaseNumber());
                if (user != null) {
                        offer.setLevel(user.getLevel());
                }
                return offer;
        }

        @Autowired
        void kstreamOfferOne(StreamsBuilder builder) {
                var stringSerdes = Serdes.String();
                var purchaseSerde = new JsonSerde<>(PremiumPurchaseMessage.class);
                var userSerde = new JsonSerde<>(PremiumUserMessage.class);
                var offerSerde = new JsonSerde<>(PremiumOfferMessage.class);

                var purchaseStream = builder.stream("t-commodity-premium-purchase",
                                Consumed.with(stringSerdes, purchaseSerde))
                                .selectKey((k, v) -> v.getUsername());

                var filteredUser = List.of("gold", "diamond");
                var userTable = builder.table("t-commodity-premium-user",
                                Consumed.with(stringSerdes, userSerde))
                                .filter((k, v) -> filteredUser.contains(v.getLevel().toLowerCase()));

                purchaseStream.leftJoin(userTable, this::joiner, Joined.with(stringSerdes, purchaseSerde, userSerde))
                                .peek((k, v) -> System.out.println("key =" + k + " value =" + v))
                                .filter((k, v) -> v.getLevel() != null)
                                .to("t-commodity-premium-offer-two",
                                                Produced.with(stringSerdes, offerSerde));

        }

}
