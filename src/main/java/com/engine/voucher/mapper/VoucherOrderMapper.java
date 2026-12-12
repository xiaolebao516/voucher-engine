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
     * 返回实际新插入的行数。正常无冲突快路径保持不写 claim_token（默认 NULL）。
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

    /**
     * 冲突/换桶批处理路径的批量幂等落单：为本次事务尝试写入不可覆盖的唯一 claim_token，
     * 仅实际由本语句新插入的行会持久化该凭据；已存在冲突行会被 IGNORE 忽略而不会被覆盖。
     */
    @Insert("""
            <script>
            INSERT IGNORE INTO tb_voucher_order (id, user_id, voucher_id, stock_bucket_id, status, create_time, claim_token)
            VALUES
            <foreach collection="orders" item="o" separator=",">
                (#{o.id}, #{o.userId}, #{o.voucherId}, #{o.stockBucketId}, #{o.status}, #{o.createTime}, #{claimToken})
            </foreach>
            </script>
            """)
    int insertIgnoreBatchWithClaimToken(@Param("orders") List<VoucherOrder> orders,
                                        @Param("claimToken") Long claimToken);

    /**
     * 按主键集合与本事务唯一 claim_token 精准回查确由本次尝试新写入的订单行（含实际持久化 stock_bucket_id），
     * 用于在 RR 与 RC 隔离级别下均无歧义地归属库存扣减，无需对 claim_token 建二级索引。
     */
    @Select("""
            <script>
            SELECT id, user_id, voucher_id, stock_bucket_id
            FROM tb_voucher_order
            WHERE claim_token = #{claimToken} AND id IN
            <foreach collection="ids" item="id" open="(" separator="," close=")">
                #{id}
            </foreach>
            </script>
            """)
    List<VoucherOrder> selectClaimedOrders(@Param("ids") List<Long> ids,
                                           @Param("claimToken") Long claimToken);

    /**
     * 以当前读（FOR SHARE）按主键回查未被本事务认领的已有订单行，
     * 保证在 REPEATABLE READ 与 READ COMMITTED 下均可可靠区分
     * 「同 orderId 合法重投」与「uk_user_voucher 业务重复下单」。
     */
    @Select("""
            <script>
            SELECT id, user_id, voucher_id, stock_bucket_id
            FROM tb_voucher_order
            WHERE id IN
            <foreach collection="ids" item="id" open="(" separator="," close=")">
                #{id}
            </foreach>
            FOR SHARE
            </script>
            """)
    List<VoucherOrder> selectExistingOrdersForShare(@Param("ids") List<Long> ids);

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
}
