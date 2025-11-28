package practice.transaction_consumer_producer;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Properties;
import java.util.UUID;

// 실습 요구사항
// - rest api로 페이로드 전달 받아서 토픽으로 전송
// - 트랜잭션 처리된 레코드로 전송

public class RestApiTransactionProducer {
    private final static Logger logger = LoggerFactory.getLogger(RestApiTransactionProducer.class);
    private final static String TOPIC_NAME = "web";
    private final static String BOOTSTRAP_SERVERS = "my-kafka:9092";

    public static void main(String[] args) throws Exception {
        Properties configs = new Properties();
        configs.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        configs.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        configs.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        configs.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, UUID.randomUUID().toString());

        KafkaProducer<String, String> producer = new KafkaProducer<>(configs);
        producer.initTransactions();

        // REST API EXAMPLE
        // $ curl -X POST http://localhost:8999/produce -d "hello kafka"
        HttpServer server = HttpServer.create(new InetSocketAddress(8999), 0);
        server.createContext("/produce", new ProduceHandler(producer));
        server.setExecutor(null);
        server.start();

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            server.stop(0);
            producer.close();
        }));
    }

    static class ProduceHandler implements HttpHandler {
        private final KafkaProducer<String, String> producer;
        ProduceHandler(KafkaProducer<String, String> producer) {
            this.producer = producer;
        }

        @Override
        public void handle(HttpExchange exchange) throws IOException {
            if (!"POST".equalsIgnoreCase(exchange.getRequestMethod())) {
                exchange.sendResponseHeaders(405, -1);
                exchange.close();
                return;
            }
            String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            processMessage(body);
            byte[] response = "OK\n".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, response.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(response);
            }
        }

        private void processMessage(String body) {
            producer.beginTransaction();
            ProducerRecord<String, String> record = new ProducerRecord<>(TOPIC_NAME, body);
            producer.send(record);
            producer.commitTransaction();
            producer.flush();
        }
    }
}