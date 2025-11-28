package practice.window_streams;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.apache.kafka.streams.kstream.Windowed;
import org.apache.kafka.streams.kstream.Printed;
import org.apache.kafka.streams.state.Stores;

import java.time.Duration;
import java.util.Properties;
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

    public static void main(String[] args) {

        // 1. Config
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "tumbling-window-agg-app");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "my-kafka:9092");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 7_000);

        // 2. Topology
        StreamsBuilder builder = new StreamsBuilder();

        KStream<String, String> input = builder.stream("weather");

        TimeWindows tumbling7s = TimeWindows.ofSizeWithNoGrace(Duration.ofSeconds(7));

        KTable<Windowed<String>, Long> counts = input
                        .groupByKey()
                        .windowedBy(tumbling7s)
                        .count();

        counts.toStream().print(Printed.<Windowed<String>, Long>toSysOut().withLabel("AGG"));

        // 3. Start
        KafkaStreams streams = new KafkaStreams(builder.build(), props);
        streams.start();

        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));

    }
}