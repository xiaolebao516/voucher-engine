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
     * 补偿线性化围栏（两段单事务：先以 status=5 让 active_user_id=userId 同时原子抢占 PRIMARY(id) 与
     * uk_user_voucher(active_user_id, voucher_id)，同一事务内立即转为 status=4 释放 uk_user_voucher）：
     * - 返回 1：证明库中既无同 orderId 也无该用户该券的非墓碑订单，可立即转为 status=4（保留 PRIMARY(id) 永久拦截迟到僵尸消息，
     *   同时允许服务恢复后同用户重新合法抢券）；
     * - 返回 0：已存在同 orderId（含历史中断的 status=4 墓碑）或同用户有效非墓碑订单，严禁盲目回滚！
     */
    @Insert("INSERT IGNORE INTO tb_voucher_order (id, user_id, voucher_id, stock_bucket_id, status, create_time, refund_time) " +
            "VALUES (#{orderId}, #{userId}, #{voucherId}, NULL, 5, NOW(), NOW())")
    int insertClaimingTombstone(@Param("orderId") Long orderId,
                                @Param("userId") Long userId,
                                @Param("voucherId") Long voucherId);

    /** 在同一事务内将抢占成功的临时 status=5 原子收口为 status=4（active_user_id=NULL，外部事务不可见 5）。 */
    @Update("UPDATE tb_voucher_order SET status = 4 WHERE id = #{orderId} AND status = 5")
    int finalizeCancelledTombstone(@Param("orderId") Long orderId);

    /** 兜底补偿前按有效非墓碑唯一键二次确认（status <> 4），防止旧 status=4 墓碑误充当有效成单。 */
    @Select("SELECT COUNT(*) FROM tb_voucher_order WHERE active_user_id = #{userId} AND voucher_id = #{voucherId}")
    int countActiveByUserAndVoucher(@Param("userId") Long userId, @Param("voucherId") Long voucherId);
}
