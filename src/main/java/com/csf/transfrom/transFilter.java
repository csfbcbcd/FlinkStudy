package com.csf.transfrom;

import com.csf.bean.WaterSensor;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class transFilter {
    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        DataStreamSource<WaterSensor> stream = env.fromElements(
                new WaterSensor("sensor_1", 1L, 1),
                new WaterSensor("sensor_2", 2L, 2),
                new WaterSensor("sensor_3", 3L, 3)
        );
//        stream.filter(new FilterFunction<WaterSensor>() {
//            @Override
//            public boolean filter(WaterSensor waterSensor) throws Exception {
//                return waterSensor.id.equals("sensor_1");
//            }
//        }).print();


        env.execute();

    }
}
