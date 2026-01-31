import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;

import java.util.Arrays;
import java.util.Properties;

/**
 * Kafka Streams Example in Java
 * This demonstrates stream processing with word count
 */
public class KafkaStreamsExample {

    private static final String INPUT_TOPIC = "input-topic";
    private static final String OUTPUT_TOPIC = "output-topic";
    private static final String BOOTSTRAP_SERVERS = "localhost:9092";
    private static final String APPLICATION_ID = "wordcount-app";

    public static void main(String[] args) {
        // Configure streams properties
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, APPLICATION_ID);
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());

        // Build the topology
        StreamsBuilder builder = new StreamsBuilder();

        // Read from input topic
        KStream<String, String> textLines = builder.stream(INPUT_TOPIC);

        // Process: split lines into words and count
        KTable<String, Long> wordCounts = textLines
            // Split each line into words
            .flatMapValues(value -> Arrays.asList(value.toLowerCase().split("\\W+")))
            // Group by word
            .groupBy((key, word) -> word)
            // Count occurrences
            .count(Materialized.as("counts-store"));

        // Write to output topic
        wordCounts.toStream()
            .mapValues(count -> Long.toString(count))
            .to(OUTPUT_TOPIC, Produced.with(Serdes.String(), Serdes.String()));

        // Example of filtering and transforming
        KStream<String, String> filteredStream = textLines
            .filter((key, value) -> value.length() > 10)
            .mapValues(value -> value.toUpperCase());

        // Print to stdout for debugging
        filteredStream.foreach((key, value) ->
            System.out.println("Filtered: key=" + key + ", value=" + value)
        );

        // Build and start streams
        KafkaStreams streams = new KafkaStreams(builder.build(), props);

        // Add shutdown hook
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("Shutting down streams application...");
            streams.close();
        }));

        try {
            streams.start();
            System.out.println("Kafka Streams application started");

            // Keep running
            Thread.sleep(60000); // Run for 1 minute for demo

        } catch (Exception e) {
            e.printStackTrace();
        } finally {
            streams.close();
            System.out.println("Streams application closed");
        }
    }
}
