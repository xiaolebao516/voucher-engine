package com.engine.voucher.mapper;

import lombok.Data;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.util.List;

@Mapper
public interface StockBucketMapper {
    @Update("UPDATE tb_voucher_stock_bucket SET stock = stock - 1 WHERE voucher_id = #{voucherId} AND bucket_id = #{bucketId} AND stock > 0")
    int deduct(@Param("voucherId") Long voucherId, @Param("bucketId") Integer bucketId);

    @Update("UPDATE tb_voucher_stock_bucket SET stock = stock - #{delta} WHERE voucher_id = #{voucherId} AND bucket_id = #{bucketId} AND stock >= #{delta}")
    int deductByDelta(@Param("voucherId") Long voucherId, @Param("bucketId") Integer bucketId, @Param("delta") int delta);

    @Update("UPDATE tb_voucher_stock_bucket SET stock = stock + 1 WHERE voucher_id = #{voucherId} AND bucket_id = #{bucketId}")
    int refund(@Param("voucherId") Long voucherId, @Param("bucketId") Integer bucketId);

    @Update("UPDATE tb_voucher_stock_bucket SET stock = stock + #{delta} WHERE voucher_id = #{voucherId} AND bucket_id = #{bucketId}")
    int refundByDelta(@Param("voucherId") Long voucherId, @Param("bucketId") Integer bucketId, @Param("delta") int delta);

    @Select("SELECT CASE WHEN COUNT(*) = #{count} THEN COALESCE(SUM(stock), 0) ELSE NULL END FROM tb_voucher_stock_bucket WHERE voucher_id = #{voucherId}")
    Integer total(@Param("voucherId") Long voucherId, @Param("count") int count);

    /** 按 bucket_id 升序加排他锁读取仍有库存的桶，避免批量换桶时的跨桶死锁与逐桶回滚风暴。 */
    @Select("SELECT bucket_id AS bucketId, stock FROM tb_voucher_stock_bucket WHERE voucher_id = #{voucherId} AND stock > 0 ORDER BY bucket_id ASC FOR UPDATE")
    List<BucketStock> selectPositiveBucketsForUpdate(@Param("voucherId") Long voucherId);

    @Data
    class BucketStock {
        private Integer bucketId;
        private Integer stock;
    }
}
