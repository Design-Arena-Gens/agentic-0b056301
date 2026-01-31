import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.serialization.StringDeserializer;
import java.time.Duration;
import java.util.Arrays;
import java.util.Properties;

/**
 * Kafka Consumer Example in Java
 * This demonstrates how to consume messages from a Kafka topic
 */
public class KafkaConsumerExample {

    private static final String TOPIC_NAME = "demo-topic";
    private static final String BOOTSTRAP_SERVERS = "localhost:9092";
    private static final String GROUP_ID = "demo-consumer-group";

    public static void main(String[] args) {
        // Configure consumer properties
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, GROUP_ID);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        // Additional configurations
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "100");

        // Create consumer
        Consumer<String, String> consumer = new KafkaConsumer<>(props);

        try {
            // Subscribe to topic
            consumer.subscribe(Arrays.asList(TOPIC_NAME));
            System.out.println("Subscribed to topic: " + TOPIC_NAME);

            // Poll for messages
            int messageCount = 0;
            int maxMessages = 50; // Exit after consuming 50 messages for demo

            while (messageCount < maxMessages) {
                ConsumerRecords<String, String> records =
                    consumer.poll(Duration.ofMillis(1000));

                for (ConsumerRecord<String, String> record : records) {
                    System.out.printf(
                        "Consumed message:%n" +
                        "  Topic: %s%n" +
                        "  Partition: %d%n" +
                        "  Offset: %d%n" +
                        "  Key: %s%n" +
                        "  Value: %s%n" +
                        "  Timestamp: %d%n%n",
                        record.topic(),
                        record.partition(),
                        record.offset(),
                        record.key(),
                        record.value(),
                        record.timestamp()
                    );
                    messageCount++;
                }

                // Manually commit offsets
                if (!records.isEmpty()) {
                    consumer.commitSync();
                    System.out.println("Offsets committed");
                }
            }

            System.out.println("Consumed " + messageCount + " messages");

        } catch (Exception e) {
            e.printStackTrace();
        } finally {
            // Close consumer
            consumer.close();
            System.out.println("Consumer closed successfully");
        }
    }
}
