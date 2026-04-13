package com.course.kafka.manin.config;

import java.util.Map;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.amqp.RabbitProperties.Ssl;
import org.springframework.boot.autoconfigure.kafka.ConcurrentKafkaListenerContainerFactoryConfigurer;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.boot.ssl.SslBundle;
import org.springframework.boot.ssl.SslBundles;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.adapter.RecordFilterStrategy;
import org.springframework.util.backoff.FixedBackOff;

import com.course.kafka.manin.entity.CarLocation;
import com.course.kafka.manin.entity.PaymentRequest;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.benmanes.caffeine.cache.Cache;

@Configuration
public class KafkaConfig {

    @Autowired
    private KafkaProperties kafkaProperties;

    // @Bean
    ConsumerFactory<Object, Object> consumerFactory(SslBundles sslBundle) {

        var properties = kafkaProperties.buildConsumerProperties(sslBundle);
        properties.put(ProducerConfig.METRICS_SAMPLE_WINDOW_MS_CONFIG, "40000");
        // Configure and return the ConsumerFactory
        return new org.springframework.kafka.core.DefaultKafkaConsumerFactory<>(properties);
    }

    @Bean(name = "carLocationFarContainerFactory")
    ConcurrentKafkaListenerContainerFactory<Object, Object> carLocationFarContainerFactory(
            ConcurrentKafkaListenerContainerFactoryConfigurer configurer,
            SslBundles sslBundle,
            ObjectMapper objectMapper) {
        var factory = new ConcurrentKafkaListenerContainerFactory<Object, Object>();
        configurer.configure(factory, consumerFactory(sslBundle));
        factory.setRecordFilterStrategy(new RecordFilterStrategy<Object, Object>() {
            @Override
            public boolean filter(ConsumerRecord<Object, Object> record) {
                // Implement your filtering logic here
                try {
                    var carLocation = objectMapper.readValue(record.value().toString(), CarLocation.class);
                    return carLocation.getDistance() <= 100;
                } catch (Exception e) {
                    // Handle the exception
                    return false; // Return true to filter out the record
                }
            }
        });
        return factory;
    }

    @Bean(name = "paymentRequestContainerFactory")
    ConcurrentKafkaListenerContainerFactory<Object, Object> paymentRequestContainerFactory(
            ConcurrentKafkaListenerContainerFactoryConfigurer configurer,
            SslBundles sslBundle,
            ObjectMapper objectMapper,
            @Qualifier("cachePaymentRequest") Cache<String, Boolean> cachePaymentRequest) {
        var factory = new ConcurrentKafkaListenerContainerFactory<Object, Object>();
        configurer.configure(factory, consumerFactory(sslBundle));
        factory.setRecordFilterStrategy(new RecordFilterStrategy<Object, Object>() {
            @Override
            public boolean filter(ConsumerRecord<Object, Object> record) {
                // Implement your filtering logic here
                try {
                    var paymentRequest = objectMapper.readValue(record.value().toString(), PaymentRequest.class);
                    return cachePaymentRequest.getIfPresent(paymentRequest.calculateSha256()) != null;
                } catch (Exception e) {
                    // Handle the exception
                    return false; // Return true to filter out the record
                }
            }
        });
        return factory;
    }

    @Bean(name = "ImageRetryContainerFactory")
    ConcurrentKafkaListenerContainerFactory<Object, Object> imageRetryContainerFactory(
            ConcurrentKafkaListenerContainerFactoryConfigurer configurer,
            SslBundles sslBundle) {
        var factory = new ConcurrentKafkaListenerContainerFactory<Object, Object>();
        configurer.configure(factory, consumerFactory(sslBundle));
        factory.setCommonErrorHandler(new DefaultErrorHandler(new FixedBackOff(10_000, 3)));
        // Additional configurations can be set here
        return factory;
    }

    @Bean(name = "InvoiceDltContainerFactory")
    ConcurrentKafkaListenerContainerFactory<Object, Object> invoiceDltContainerFactory(
            ConcurrentKafkaListenerContainerFactoryConfigurer configurer,
            SslBundles sslBundle,
            KafkaTemplate<Object, Object> kafkaTemplate) {
        var factory = new ConcurrentKafkaListenerContainerFactory<Object, Object>();
        configurer.configure(factory, consumerFactory(sslBundle));
        var recoverer = new DeadLetterPublishingRecoverer(kafkaTemplate, (record, ex) -> {
            // Log the error or perform any additional actions
            System.err.println("Error processing record: " + record + ", Exception: " + ex.getMessage());
            return new org.apache.kafka.common.TopicPartition("t-invoice-dead", record.partition());
        });
        factory.setCommonErrorHandler(new DefaultErrorHandler(recoverer, new FixedBackOff(10_000, 3)));
        // Additional configurations can be set here
        return factory;
    }

}
