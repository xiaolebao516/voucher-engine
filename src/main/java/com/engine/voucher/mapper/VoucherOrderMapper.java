package com.engine.voucher.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.engine.voucher.entity.VoucherOrder;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.util.List;

@Mapper
public interface VoucherOrderMapper extends BaseMapper<VoucherOrder> {
    // 状态机：0(待核销) -> 2(已核销)
    @Update("UPDATE tb_voucher_order SET status = 2, use_time = NOW() WHERE id = #{orderId} AND status = 0")
    int verifyOrder(@Param("orderId") Long orderId);

    // 状态机：0(待核销) -> 3(已过期退还)
    @Update("UPDATE tb_voucher_order SET status = 3, refund_time = NOW() WHERE id = #{orderId} AND status = 0")
    int timeoutOrder(@Param("orderId") Long orderId);

    /**
     * P0 批量幂等落单：利用主键 id（防消息重投）和 uk_user_voucher（防一人多单）做唯一性兜底。
     * 返回实际新插入的行数。
     */
    @Insert("""
            <script>
            INSERT IGNORE INTO tb_voucher_order (id, user_id, voucher_id, stock_bucket_id, status, create_time)
            VALUES
            <foreach collection="orders" item="o" separator=",">
                (#{o.id}, #{o.userId}, #{o.voucherId}, #{o.stockBucketId}, #{o.status}, #{o.createTime})
            </foreach>
            </script>
            """)
    int insertIgnoreBatch(@Param("orders") List<VoucherOrder> orders);

    /** 仅在批次出现冲突时用于区分「消息重投(已有 orderId)」与「用户重复下单(uk_user_voucher)」。 */
    @Select("""
            <script>
            SELECT id FROM tb_voucher_order WHERE id IN
            <foreach collection="ids" item="id" open="(" separator="," close=")">
                #{id}
            </foreach>
            </script>
            """)
    List<Long> selectExistingIds(@Param("ids") List<Long> ids);

    /** P0 覆盖索引扫描已到期的待核销订单。 */
    @Select("""
            SELECT o.id, o.user_id, o.voucher_id, o.stock_bucket_id
            FROM tb_voucher_order o
            INNER JOIN tb_voucher v ON v.id = o.voucher_id
            WHERE o.status = 0
              AND o.create_time <= DATE_SUB(NOW(), INTERVAL v.expire_seconds SECOND)
            ORDER BY o.create_time ASC
            LIMIT #{limit}
            """)
    List<VoucherOrder> selectExpiredOrders(@Param("limit") int limit);

    /** 批量 CAS 将待核销订单置为已过期退还。 */
    @Update("""
            <script>
            UPDATE tb_voucher_order
            SET status = 3, refund_time = NOW()
            WHERE status = 0 AND id IN
            <foreach collection="ids" item="id" open="(" separator="," close=")">
                #{id}
            </foreach>
            </script>
            """)
    int batchTimeoutOrders(@Param("ids") List<Long> ids);

    /** 最终对账用：查询该券所有有效占库存订单（待核销/锁定/已核销，不含已退还 status=3 及已补偿作废墓碑 status=4）的用户集合。 */
    @Select("SELECT user_id FROM tb_voucher_order WHERE voucher_id = #{voucherId} AND status IN (0, 1, 2)")
    List<Long> selectActiveUserIdsByVoucher(@Param("voucherId") Long voucherId);

    /** 恢复任务区分「真实业务单(0/1/2/3)」与「中断的补偿作废墓碑(4)」用。 */
    @Select("""
            <script>
            SELECT id, status FROM tb_voucher_order WHERE id IN
            <foreach collection="ids" item="id" open="(" separator="," close=")">
                #{id}
            </foreach>
            </script>
            """)
    List<VoucherOrder> selectIdAndStatusByIds(@Param("ids") List<Long> ids);

    /**
     * 补偿线性化围栏（status=4 已补偿作废墓碑，不扣 DB 库存）：
     * 在执行 Redis 退库前先在 MySQL 原子抢占 PRIMARY(id) 与 uk_user_voucher(user_id, voucher_id)：
     * - 返回 1：占位成功，任何迟到/滞留的同 orderId MQ 消息后续在 OrderCreateConsumer 中均会被主键拦截并幂等跳过，彻底杜绝补偿后又落库超卖；
     * - 返回 0：并发消费者已先提交同 orderId 或同用户有效单（或上轮补偿中断已写下墓碑），必须由调用方复核状态，严禁盲目回滚！
     */
    @Insert("INSERT IGNORE INTO tb_voucher_order (id, user_id, voucher_id, stock_bucket_id, status, create_time, refund_time) " +
            "VALUES (#{orderId}, #{userId}, #{voucherId}, NULL, 4, NOW(), NOW())")
    int insertCancelledTombstone(@Param("orderId") Long orderId,
                                 @Param("userId") Long userId,
                                 @Param("voucherId") Long voucherId);

    /** 兜底补偿前按业务唯一键二次确认，防止同用户换单号已成单却被误补偿。 */
    @Select("SELECT COUNT(*) FROM tb_voucher_order WHERE user_id = #{userId} AND voucher_id = #{voucherId}")
    int countByUserAndVoucher(@Param("userId") Long userId, @Param("voucherId") Long voucherId);
}
