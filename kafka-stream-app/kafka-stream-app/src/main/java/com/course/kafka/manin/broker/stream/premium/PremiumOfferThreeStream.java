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
public class PremiumOfferThreeStream {

        private PremiumOfferMessage joiner(PremiumPurchaseMessage purchase, PremiumUserMessage user) {
                var offer = new PremiumOfferMessage();
                offer.setUsername(purchase.getUsername());
                offer.setPurchaseNumber(purchase.getPurchaseNumber());
                offer.setLevel(user.getLevel());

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
                builder.stream("t-commodity-premium-user",
                                Consumed.with(stringSerdes, userSerde))
                                .filter((k, v) -> filteredUser.contains(v.getLevel().toLowerCase()))
                                .to("t-commodity-premium-user-filtered",
                                                Produced.with(stringSerdes, userSerde));
                var userTable = builder.globalTable("t-commodity-premium-user-filtered",
                                Consumed.with(stringSerdes, userSerde));

                var offerStream = purchaseStream.join(userTable, (k, v) -> k, this::joiner);

                offerStream.to("t-commodity-premium-offer-three",
                                Produced.with(stringSerdes, offerSerde));

        }

}
