package com.example.chat;

import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;

import com.example.chat.avro.ChatMessage;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

public class KafkaClient {
    private final Properties props;
    private final String topic;
    private final Consumer<ChatMessage> onMessageCallback;
    private final AtomicBoolean running = new AtomicBoolean(false);
    private Thread consumerThread;

    private KafkaProducer<String, ChatMessage> producer;
    private KafkaConsumer<String, ChatMessage> consumer;

    public KafkaClient(Properties baseProps, String topic, Consumer<ChatMessage> onMessageCallback) {
        this.props = baseProps;
        this.topic = topic;
        this.onMessageCallback = onMessageCallback;
    }

    public void start() {
        // producer props
        Properties p = new Properties();
        p.putAll(props);
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer");
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class.getName());
        p.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, "3000");
        producer = new KafkaProducer<>(p);

        // consumer props
        Properties c = new Properties();
        c.putAll(props);
        c.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringDeserializer");
        c.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, KafkaAvroDeserializer.class.getName());
        c.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        c.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        c.put("specific.avro.reader", "true");
        consumer = new KafkaConsumer<>(c);
        consumer.listTopics(Duration.ofSeconds(3)); // test connection
        consumer.subscribe(Collections.singletonList(topic));

        running.set(true);
        consumerThread = new Thread(this::pollLoop, "kafka-consumer-thread");
        consumerThread.setDaemon(true);
        consumerThread.start();
    }

    private void pollLoop() {
        while (running.get()) {
            ConsumerRecords<String, ChatMessage> records = consumer.poll(Duration.ofMillis(200));
            records.forEach(r -> {
                ChatMessage rec = r.value();
                if (rec != null) {
                    onMessageCallback.accept(rec);
                }
            });
        }
    }

    public void send(String sender, String text) {
        if (producer != null) {
            producer.send(new ProducerRecord<>(topic, ChatMessage.newBuilder()
                    .setSender(sender)
                    .setText(text)
                    .build()));
            producer.flush();
        }
    }

    public void shutdown() {
        running.set(false);
        try {
            if (consumer != null) consumer.wakeup();
        } catch (Exception ignored) {}
        try {
            if (consumerThread != null) consumerThread.join(1000);
        } catch (InterruptedException ignored) {}
        if (consumer != null) consumer.close();
        if (producer != null) producer.close();
    }
}
