package com.csf.windowAndwaterMark;

import com.csf.bean.WaterSensor;
import com.csf.functions.watersensorMapFuncation;
import org.apache.commons.lang3.time.DateFormatUtils;
import org.apache.flink.api.common.eventtime.SerializableTimestampAssigner;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

public class WatermarkOutOfOrdernessDemo {
    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(2);
        SingleOutputStreamOperator<WaterSensor> sensorDS  = env.socketTextStream("localhost", 9090)
                .map(new watersensorMapFuncation());

        //水位线
        WatermarkStrategy<WaterSensor> waterSensorWatermarkStrategy = WatermarkStrategy.<WaterSensor>forMonotonousTimestamps().withTimestampAssigner(
                new SerializableTimestampAssigner<WaterSensor>() {
                    @Override
                    public long extractTimestamp(WaterSensor waterSensor, long l) {
                        System.out.println("数据=" + waterSensor + ",recordTs=" + l);
                        return waterSensor.getTs() * 1000L;
                    }
                }
        );

        SingleOutputStreamOperator<WaterSensor> sensorDsWatermarkStrategy = sensorDS.assignTimestampsAndWatermarks(waterSensorWatermarkStrategy);
        //数据流分组
        sensorDsWatermarkStrategy.keyBy(sensor -> sensor.getId())
                .window(TumblingEventTimeWindows.of(Time.seconds(10)))
                .process(new ProcessWindowFunction<WaterSensor, String, String, TimeWindow>() {
                    @Override
                    public void process(String s, ProcessWindowFunction<WaterSensor, String, String, TimeWindow>.Context context, Iterable<WaterSensor> elements, Collector<String> out) throws Exception {
                        long windowStart = context.window().getStart();
                        long windowEnd = context.window().getEnd();
                        String formatStart = DateFormatUtils.format(windowStart, "yyyy-MM-dd HH:mm:ss.SSS");
                        String formatEnd = DateFormatUtils.format(windowEnd, "yyyy-MM-dd HH:mm:ss.SSS");
                        long count = elements.spliterator().estimateSize();
//                        out.collect(formatStart + " " + formatEnd);
                        out.collect("key为"+s +"的窗口起止时间为【"+formatStart+","+formatEnd+"]"+"窗口内包含"+count+"条数据，数据详情为："+elements.toString());
                    }
                }).print();

        env.execute();
    }
}
