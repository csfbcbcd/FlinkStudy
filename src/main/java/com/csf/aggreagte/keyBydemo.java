package com.csf.aggreagte;

import com.csf.bean.WaterSensor;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.KeyedStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * keyby:将相同的key分到一组，是分区内分组，一个分区内可以有多个组
 * 只有经过keyby之后的KeyedStream类型的数据才能进行聚合，sum,min,max等
 *
 */
public class keyBydemo {
    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        DataStreamSource<WaterSensor> stream = env.fromElements(
                new WaterSensor("s1", 1L, 1),
                new WaterSensor("s1", 11L, 11),
                new WaterSensor("s2", 2L, 2),
                new WaterSensor("s2", 22L, 22),
                new WaterSensor("s3", 3L, 3)
        );
//        KeyedStream<WaterSensor, String> keyedStream = stream.keyBy(new KeySelector<WaterSensor, String>() {
//            @Override
//            public String getKey(WaterSensor waterSensor) throws Exception {
//                return waterSensor.id;
//            }
//        });
        KeyedStream<WaterSensor, String> keyedStream = stream.keyBy(sensor -> sensor.getId());
//       传入位置来计算和，运行出错，传位置索引适用于tuple类型，pojo类型不行
//        SingleOutputStreamOperator<WaterSensor> result = keyedStream.sum(2);
//        result.print();
//        SingleOutputStreamOperator<WaterSensor> result  = keyedStream.sum("vc");
//        result.print();

        /**
         *
         *  max和maxby的区别
         *      max：只会取比较字段的最大值，非比较字段保留第一次的值
         *      maxby：取比较字段的最大值，同时非比较字段取最大值这条数据的值
         */

//        SingleOutputStreamOperator<WaterSensor> result  = keyedStream.max("vc");
//        result.print();
//        SingleOutputStreamOperator<WaterSensor> result = keyedStream.maxBy("vc");
//        result.print();


//        keyedStream.print();
        env.execute();
    }
}
