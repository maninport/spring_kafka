package com.course.kafka.manin.broker.config;

import java.util.HashMap;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsConfig;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;
import org.springframework.kafka.annotation.KafkaStreamsDefaultConfiguration;
import org.springframework.kafka.config.KafkaStreamsConfiguration;

@Configuration
@EnableKafkaStreams
public class KafKaStreamConfig {

    // @Bean(name=KafkaStreamsDefaultConfiguration.DEFAULT_STREAMS_BUILDER_BEAN_NAME)
    // public KafkaStreamsConfiguration defaultKafkaStreamsBuilder() {
    // var props = new HashMap<String,Object>();
    // props.put(StreamsConfig.APPLICATION_ID_CONFIG, "kafka-stream-app");
    // props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
    // props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG,
    // Serdes.String().getClass().getName());
    // props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG,
    // Serdes.String().getClass().getName());
    // return new KafkaStreamsConfiguration(props);
    // }

}
