package com.csf.windows;

import com.csf.bean.WaterSensor;
import com.csf.functions.watersensorMapFuncation;
import org.apache.commons.lang3.time.DateFormatUtils;
import org.apache.flink.streaming.api.datastream.KeyedStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.datastream.WindowedStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

public class windowProcessDemo {
    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(2);
        SingleOutputStreamOperator<WaterSensor> sensorDS  = env.socketTextStream("localhost", 9090)
                .map(new watersensorMapFuncation());
        //数据流分组
        KeyedStream<WaterSensor, String> sensorKB = sensorDS.keyBy(sensor -> sensor.getId());

        //窗口分配器
        WindowedStream<WaterSensor, String, TimeWindow> sensorWS = sensorKB.window(TumblingProcessingTimeWindows.of(Time.seconds(20)));

        SingleOutputStreamOperator<String> process = sensorWS
                .process(new ProcessWindowFunction<WaterSensor, String, String, TimeWindow>() {
                    @Override
                    public void process(String s, ProcessWindowFunction<WaterSensor, String, String, TimeWindow>.Context context, Iterable<WaterSensor> elements, Collector<String> out) throws Exception {
                        long windowStart = context.window().getStart();
                        long windowEnd = context.window().getEnd();
                        String formatStart = DateFormatUtils.format(windowStart, "yyyy-MM-dd HH:mm:ss.SSS");
                        String formatEnd = DateFormatUtils.format(windowEnd, "yyyy-MM-dd HH:mm:ss.SSS");
                        out.collect(formatStart + " " + formatEnd);
                    }
                });
        process.print();

        env.execute();
    }
}
