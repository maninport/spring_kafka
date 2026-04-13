package com.course.kafka.manin.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaConfig {

    @Bean
    NewTopic tcommodityOrder() {
        return TopicBuilder.name("t-commodity-order")
                .partitions(2)
                .build();
    }

    @Bean
    NewTopic tcommodityPromotion() {
        return TopicBuilder.name("t-commodity-order-reply")
                .partitions(2)
                .build();
    }

}
