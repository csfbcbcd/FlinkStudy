package com.csf.wc;


import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;


public class source {
    public static void main(String[] args) throws Exception {
        // 1. 创建执行环境
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

//        DataSource<String> stringDataSource = env.readTextFile("src/main/resources/hello.txt");
//        FileSource<String> fileSource = FileSource.forRecordStreamFormat(new TextLineInputFormat(), new Path("/Users/chenshufen/Documents/studyNotes/FlinkStudy/FlinkStudy/src/main/resources/hello.txt")).build();
//
//        env.fromSource(fileSource, WatermarkStrategy.noWatermarks(),"file")
//                .print();
//        DataStreamSource<String> socketSource = env.socketTextStream("localhost", 7777);
//        socketSource.print();
        KafkaSource<String> kafkaSource = KafkaSource.<String>builder()
                .setBootstrapServers("data-1.dl.gientech.com:9092")
                .setGroupId("test-group")
                .setTopics("test")
                .setStartingOffsets(OffsetsInitializer.latest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();
        env.fromSource(kafkaSource, WatermarkStrategy.noWatermarks(),"kafkaSource");
        env.execute();



    }
}
