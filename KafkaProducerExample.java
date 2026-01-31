import org.apache.kafka.clients.producer.*;
import java.util.Properties;

/**
 * Kafka Producer Example in Java
 * This demonstrates how to send messages to a Kafka topic
 */
public class KafkaProducerExample {

    private static final String TOPIC_NAME = "demo-topic";
    private static final String BOOTSTRAP_SERVERS = "localhost:9092";

    public static void main(String[] args) {
        // Configure producer properties
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
            "org.apache.kafka.common.serialization.StringSerializer");
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
            "org.apache.kafka.common.serialization.StringSerializer");

        // Additional configurations for reliability
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        props.put(ProducerConfig.LINGER_MS_CONFIG, 1);

        // Create producer
        Producer<String, String> producer = new KafkaProducer<>(props);

        try {
            // Send 10 messages
            for (int i = 0; i < 10; i++) {
                String key = "key-" + i;
                String value = "Message number " + i;

                ProducerRecord<String, String> record =
                    new ProducerRecord<>(TOPIC_NAME, key, value);

                // Asynchronous send with callback
                producer.send(record, new Callback() {
                    @Override
                    public void onCompletion(RecordMetadata metadata, Exception exception) {
                        if (exception == null) {
                            System.out.printf("Sent message with key '%s' to partition %d with offset %d%n",
                                key, metadata.partition(), metadata.offset());
                        } else {
                            System.err.println("Error sending message: " + exception.getMessage());
                        }
                    }
                });
            }

            // Synchronous example
            ProducerRecord<String, String> syncRecord =
                new ProducerRecord<>(TOPIC_NAME, "sync-key", "Synchronous message");
            RecordMetadata metadata = producer.send(syncRecord).get();
            System.out.printf("Synchronous send completed: partition=%d, offset=%d%n",
                metadata.partition(), metadata.offset());

        } catch (Exception e) {
            e.printStackTrace();
        } finally {
            // Flush and close producer
            producer.flush();
            producer.close();
            System.out.println("Producer closed successfully");
        }
    }
}
