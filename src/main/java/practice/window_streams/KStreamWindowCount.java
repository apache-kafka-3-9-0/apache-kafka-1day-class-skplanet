package practice.window_streams;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;

// 실습 요구사항
//  - tumbling window(window size=10s)
//  - aggregate record count by record key
//  - commit interval = 7s
//  - 윈도우 프로세싱 결과 프린트

public class KStreamWindowCount {

    private final static Logger logger = LoggerFactory.getLogger(KStreamWindowCount.class);
    private static String APPLICATION_NAME = "";
    private static String BOOTSTRAP_SERVERS = "";
    private static String TEST_LOG = "";

    public static void main(String[] args) {

        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, APPLICATION_NAME);
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());

        StreamsBuilder builder = new StreamsBuilder();

        KafkaStreams streams = new KafkaStreams(builder.build(), props);
        streams.start();

    }
}