package com.course.platform.config;

import com.course.platform.model.UserRegisteredEvent;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.*;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.kafka.support.serializer.JsonSerializer;
import org.springframework.util.backoff.FixedBackOff;

import java.util.HashMap;
import java.util.Map;

@Configuration
@EnableKafka
public class KafkaConsumerConfig {
    @Value("${app.topic.orders-dlt}")
    private String dltTopic;

    /*@Bean
    public ConsumerFactory<String, UserRegisteredEvent> consumerFactory() {
        JsonDeserializer<UserRegisteredEvent> deserializer = new JsonDeserializer<>(UserRegisteredEvent.class);
        deserializer.setRemoveTypeHeaders(false);
        deserializer.addTrustedPackages("*");
        deserializer.setUseTypeMapperForKey(true);

        Map<String, Object> config = new HashMap<>();
        config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        config.put(ConsumerConfig.GROUP_ID_CONFIG, "course-service-group"); // important
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest"); // can be set as earliest means starts consumption from the beginning of the partition

        return new DefaultKafkaConsumerFactory<>(config, new StringDeserializer(), deserializer);
    }*/

    @Bean
    public ConsumerFactory<String, Object> consumerFactory() {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "order-service-group");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);
        props.put(JsonDeserializer.TRUSTED_PACKAGES, "*");
        return new DefaultKafkaConsumerFactory<>(props);
    }

    /*@Bean
    public ConcurrentKafkaListenerContainerFactory<String, UserRegisteredEvent> kafkaListenerContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, UserRegisteredEvent> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory());
        return factory;
    }*/

    // ************************* DEAD LETTER QUEUE CONFIGURATION ************

    /**
     *
     *  --> DeadLetterPublishingRecoverer: when recoverer invoked it publishes original ConsumerRecord to the configured DLT topic.
     *
     *  --> DefaultErrorHandler with FixedBackOff(5000L, 2L) means: after the first failure the handler will wait 5 seconds and retry,
     * up to 2 retry attempts. If all attempts fail, the recoverer is called and the message is published to DLQ.
     *
     * --> addNotRetryableExceptions instructs the handler not to retry for specific exception types (example: deserialization errors).
     *
     * --> kafkaListenerContainerFactory sets this error handler in the listener container, so @KafkaListener methods use it.
     */

    // Create DeadLetterPublishingRecoverer that will publish to DLT topic
    @Bean
    public DeadLetterPublishingRecoverer dlqRecoverer(KafkaTemplate<String, Object> template) {
        // resolver: map failed topic to DLT topic
        return new DeadLetterPublishingRecoverer(template, (r, e) -> {
            // You can customize target topic based on record or exception
            return new org.apache.kafka.common.TopicPartition(dltTopic, 0);
        });
    }

    @Bean
    public DefaultErrorHandler errorHandler(DeadLetterPublishingRecoverer recoverer) {
        /*
           DefaultErrorHandler(recoverer, BackOff)
           - How it works:
             - When a listener throws an exception, DefaultErrorHandler will attempt retries
               according to BackOff (FixedBackOff / ExponentialBackOff).
             - After retries are exhausted, the recoverer runs to publish to DLT.
        */
        // FixedBackOff(long interval, long maxAttempts) - note maxAttempts is "maxRetryAttempts"
        FixedBackOff fixedBackOff = new FixedBackOff(5000L, 2L); // retry 2 times with 5s delay (total attempts = 1 initial + 2 retries)
        DefaultErrorHandler handler = new DefaultErrorHandler(recoverer, fixedBackOff);

        // Optionally ignore certain exceptions (e.g., DeserializationException) so they are handled differently
        handler.addNotRetryableExceptions(DeserializationException.class);

        // You can add a listener to log each failure attempt
        handler.setRetryListeners((record, ex, deliveryAttempt) -> {
            // deliveryAttempt starts at 1 for first retry attempt
            System.out.println("Retry attempt " + deliveryAttempt + " for record: " + record.value());
        });

        return handler;
    }
    // Configure the listener container factory to use our error handler
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Object> kafkaListenerContainerFactory(
            ConsumerFactory<String, Object> consumerFactory,
            DefaultErrorHandler errorHandler) {
        ConcurrentKafkaListenerContainerFactory<String, Object> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        factory.setCommonErrorHandler(errorHandler);
        // you can set concurrency
        factory.setConcurrency(1);
        return factory;
    }

    @Bean
    public ProducerFactory<String, Object> producerFactory() {
        Map<String, Object> configProps = new HashMap<>();
        configProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        configProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        configProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
        return new DefaultKafkaProducerFactory<>(configProps);
    }

    @Bean
    public KafkaTemplate<String, Object> kafkaTemplate() {
        return new KafkaTemplate<>(producerFactory());
    }

}
