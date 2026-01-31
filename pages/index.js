import { useState } from 'react';
import Head from 'next/head';

export default function Home() {
  const [messages, setMessages] = useState([]);
  const [inputMessage, setInputMessage] = useState('');
  const [topic, setTopic] = useState('demo-topic');

  const produceMessage = () => {
    if (!inputMessage.trim()) return;

    const message = {
      id: Date.now(),
      topic: topic,
      key: `key-${Date.now()}`,
      value: inputMessage,
      timestamp: new Date().toISOString(),
      partition: Math.floor(Math.random() * 3),
      offset: messages.length
    };

    setMessages([...messages, message]);
    setInputMessage('');
  };

  const clearMessages = () => {
    setMessages([]);
  };

  return (
    <>
      <Head>
        <title>Kafka Java Demo</title>
        <meta name="viewport" content="width=device-width, initial-scale=1" />
      </Head>

      <div style={styles.container}>
        <h1 style={styles.title}>Apache Kafka + Java Demo</h1>
        <p style={styles.subtitle}>Interactive Kafka Producer/Consumer Simulation</p>

        <div style={styles.javaCodeSection}>
          <h2 style={styles.sectionTitle}>Java Producer Code</h2>
          <pre style={styles.codeBlock}>
{`import org.apache.kafka.clients.producer.*;
import java.util.Properties;

public class KafkaProducerExample {
    public static void main(String[] args) {
        Properties props = new Properties();
        props.put("bootstrap.servers", "localhost:9092");
        props.put("key.serializer",
            "org.apache.kafka.common.serialization.StringSerializer");
        props.put("value.serializer",
            "org.apache.kafka.common.serialization.StringSerializer");

        Producer<String, String> producer =
            new KafkaProducer<>(props);

        ProducerRecord<String, String> record =
            new ProducerRecord<>("${topic}", "key", "value");

        producer.send(record, (metadata, exception) -> {
            if (exception == null) {
                System.out.println("Sent to partition " +
                    metadata.partition() +
                    " with offset " + metadata.offset());
            }
        });

        producer.close();
    }
}`}</pre>
        </div>

        <div style={styles.javaCodeSection}>
          <h2 style={styles.sectionTitle}>Java Consumer Code</h2>
          <pre style={styles.codeBlock}>
{`import org.apache.kafka.clients.consumer.*;
import java.util.*;

public class KafkaConsumerExample {
    public static void main(String[] args) {
        Properties props = new Properties();
        props.put("bootstrap.servers", "localhost:9092");
        props.put("group.id", "demo-consumer-group");
        props.put("key.deserializer",
            "org.apache.kafka.common.serialization.StringDeserializer");
        props.put("value.deserializer",
            "org.apache.kafka.common.serialization.StringDeserializer");

        Consumer<String, String> consumer =
            new KafkaConsumer<>(props);

        consumer.subscribe(Arrays.asList("${topic}"));

        while (true) {
            ConsumerRecords<String, String> records =
                consumer.poll(Duration.ofMillis(100));

            for (ConsumerRecord<String, String> record : records) {
                System.out.printf("Topic: %s, Partition: %d, " +
                    "Offset: %d, Key: %s, Value: %s%n",
                    record.topic(), record.partition(),
                    record.offset(), record.key(), record.value());
            }
        }
    }
}`}</pre>
        </div>

        <div style={styles.interactiveSection}>
          <h2 style={styles.sectionTitle}>Interactive Kafka Simulator</h2>

          <div style={styles.producerPanel}>
            <h3 style={styles.panelTitle}>Producer</h3>
            <input
              type="text"
              placeholder="Topic name"
              value={topic}
              onChange={(e) => setTopic(e.target.value)}
              style={styles.input}
            />
            <input
              type="text"
              placeholder="Enter message value"
              value={inputMessage}
              onChange={(e) => setInputMessage(e.target.value)}
              onKeyPress={(e) => e.key === 'Enter' && produceMessage()}
              style={styles.input}
            />
            <button onClick={produceMessage} style={styles.button}>
              Produce Message
            </button>
            <button onClick={clearMessages} style={styles.clearButton}>
              Clear All
            </button>
          </div>

          <div style={styles.consumerPanel}>
            <h3 style={styles.panelTitle}>Consumer Messages ({messages.length})</h3>
            <div style={styles.messageList}>
              {messages.length === 0 ? (
                <p style={styles.emptyState}>No messages yet. Produce a message above.</p>
              ) : (
                messages.map(msg => (
                  <div key={msg.id} style={styles.message}>
                    <div style={styles.messageHeader}>
                      <span style={styles.messageTopic}>Topic: {msg.topic}</span>
                      <span style={styles.messagePartition}>Partition: {msg.partition}</span>
                      <span style={styles.messageOffset}>Offset: {msg.offset}</span>
                    </div>
                    <div style={styles.messageBody}>
                      <strong>Key:</strong> {msg.key}
                    </div>
                    <div style={styles.messageBody}>
                      <strong>Value:</strong> {msg.value}
                    </div>
                    <div style={styles.messageTime}>
                      {msg.timestamp}
                    </div>
                  </div>
                ))
              )}
            </div>
          </div>
        </div>

        <div style={styles.mavenSection}>
          <h2 style={styles.sectionTitle}>Maven Dependencies (pom.xml)</h2>
          <pre style={styles.codeBlock}>
{`<dependencies>
    <dependency>
        <groupId>org.apache.kafka</groupId>
        <artifactId>kafka-clients</artifactId>
        <version>3.6.0</version>
    </dependency>
    <dependency>
        <groupId>org.slf4j</groupId>
        <artifactId>slf4j-simple</artifactId>
        <version>2.0.9</version>
    </dependency>
</dependencies>`}</pre>
        </div>
      </div>
    </>
  );
}

const styles = {
  container: {
    maxWidth: '1200px',
    margin: '0 auto',
    padding: '20px',
    fontFamily: '-apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif',
    backgroundColor: '#f5f5f5',
    minHeight: '100vh'
  },
  title: {
    fontSize: '2.5rem',
    color: '#333',
    marginBottom: '10px',
    textAlign: 'center'
  },
  subtitle: {
    fontSize: '1.2rem',
    color: '#666',
    marginBottom: '30px',
    textAlign: 'center'
  },
  javaCodeSection: {
    backgroundColor: '#fff',
    padding: '20px',
    borderRadius: '8px',
    marginBottom: '20px',
    boxShadow: '0 2px 4px rgba(0,0,0,0.1)'
  },
  sectionTitle: {
    fontSize: '1.5rem',
    color: '#333',
    marginBottom: '15px',
    borderBottom: '2px solid #007acc',
    paddingBottom: '10px'
  },
  codeBlock: {
    backgroundColor: '#1e1e1e',
    color: '#d4d4d4',
    padding: '20px',
    borderRadius: '5px',
    overflow: 'auto',
    fontSize: '0.9rem',
    lineHeight: '1.5'
  },
  interactiveSection: {
    backgroundColor: '#fff',
    padding: '20px',
    borderRadius: '8px',
    marginBottom: '20px',
    boxShadow: '0 2px 4px rgba(0,0,0,0.1)'
  },
  producerPanel: {
    marginBottom: '30px'
  },
  panelTitle: {
    fontSize: '1.2rem',
    color: '#333',
    marginBottom: '15px'
  },
  input: {
    width: '100%',
    padding: '12px',
    fontSize: '1rem',
    border: '1px solid #ddd',
    borderRadius: '4px',
    marginBottom: '10px',
    boxSizing: 'border-box'
  },
  button: {
    backgroundColor: '#007acc',
    color: 'white',
    padding: '12px 24px',
    fontSize: '1rem',
    border: 'none',
    borderRadius: '4px',
    cursor: 'pointer',
    marginRight: '10px'
  },
  clearButton: {
    backgroundColor: '#dc3545',
    color: 'white',
    padding: '12px 24px',
    fontSize: '1rem',
    border: 'none',
    borderRadius: '4px',
    cursor: 'pointer'
  },
  consumerPanel: {
    marginTop: '20px'
  },
  messageList: {
    maxHeight: '400px',
    overflow: 'auto',
    border: '1px solid #ddd',
    borderRadius: '4px',
    padding: '10px',
    backgroundColor: '#fafafa'
  },
  emptyState: {
    textAlign: 'center',
    color: '#999',
    padding: '40px'
  },
  message: {
    backgroundColor: '#fff',
    padding: '15px',
    marginBottom: '10px',
    borderRadius: '4px',
    border: '1px solid #e0e0e0'
  },
  messageHeader: {
    display: 'flex',
    gap: '15px',
    marginBottom: '10px',
    fontSize: '0.85rem'
  },
  messageTopic: {
    color: '#007acc',
    fontWeight: 'bold'
  },
  messagePartition: {
    color: '#28a745'
  },
  messageOffset: {
    color: '#6c757d'
  },
  messageBody: {
    marginBottom: '5px',
    fontSize: '0.95rem'
  },
  messageTime: {
    fontSize: '0.75rem',
    color: '#999',
    marginTop: '10px'
  },
  mavenSection: {
    backgroundColor: '#fff',
    padding: '20px',
    borderRadius: '8px',
    boxShadow: '0 2px 4px rgba(0,0,0,0.1)'
  }
};
