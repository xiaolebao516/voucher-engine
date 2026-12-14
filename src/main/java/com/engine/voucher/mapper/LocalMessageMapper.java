package com.engine.voucher.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.engine.voucher.entity.LocalMessage;
import org.apache.ibatis.annotations.Delete;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.time.LocalDateTime;
import java.util.List;

@Mapper
public interface LocalMessageMapper extends BaseMapper<LocalMessage> {
    @Select("""
            SELECT * FROM tb_local_message
            WHERE STATUS = 0 AND biz_type <> 'REDIS_REFUND' AND next_retry_time <= #{now}
            ORDER BY next_retry_time ASC LIMIT #{limit}
    """)
    List<LocalMessage> selectPendingMessages(@Param("now") LocalDateTime now,
                                             @Param("limit") int limit);

    /** Redis 补偿与 MQ 投递分别扫描，避免 Redis 执行超时占住 MQ relay。 */
    @Select("""
            SELECT * FROM tb_local_message
            WHERE status = 0 AND biz_type = 'REDIS_REFUND' AND next_retry_time <= #{now}
            ORDER BY next_retry_time ASC, id ASC LIMIT #{limit}
    """)
    List<LocalMessage> selectPendingRedisRefunds(@Param("now") LocalDateTime now,
                                                @Param("limit") int limit);

    /** P0 批量写入本地补偿任务（如超时扫表批量生成 REDIS_REFUND）。 */
    @Insert("""
            <script>
            INSERT IGNORE INTO tb_local_message
                (id, biz_type, biz_id, exchange, routing_key, payload, trace_id, status, retry_count, next_retry_time)
            VALUES
            <foreach collection="messages" item="m" separator=",">
                (#{m.id}, #{m.bizType}, #{m.bizId}, #{m.exchange}, #{m.routingKey}, #{m.payload},
                 #{m.traceId}, #{m.status}, #{m.retryCount}, #{m.nextRetryTime})
            </foreach>
            </script>
            """)
    int batchInsert(@Param("messages") List<LocalMessage> messages);

    /** 失败继续保留 status=0，退避上限由调用方控制，不能被终态清理任务误删。 */
    @Update("""
            UPDATE tb_local_message
            SET next_retry_time = #{nextRetryTime}, retry_count = LEAST(retry_count + 1, 30)
            WHERE id = #{id} AND status = 0 AND biz_type = 'REDIS_REFUND'
              AND retry_count = #{expectedRetryCount}
    """)
    int retryRedisRefund(@Param("id") Long id,
                         @Param("expectedRetryCount") int expectedRetryCount,
                         @Param("nextRetryTime") LocalDateTime nextRetryTime);

    // markSent和markFailed都要做状态机+乐观锁，是为了防止MQ经典的超时不确定性（不确定broker是否收到）问题，防止扫表线程和事务结束后的即时投递线程
    // 并发竞态时，投递超时异常准备markFailed，但其实扫表已经发了，这时不设status会将status为1的改为2
    @Update("""
            UPDATE tb_local_message
            SET status = 1
            WHERE id = #{id} AND status = 0
    """)
    int markSent(@Param("id") Long id);

    /** P0 批量标记已送达/已补偿，将 500 次单行 UPDATE 合并为 1 次 SQL。 */
    @Update("""
            <script>
            UPDATE tb_local_message
            SET status = 1
            WHERE status = 0 AND id IN
            <foreach collection="ids" item="id" open="(" separator="," close=")">
                #{id}
            </foreach>
            </script>
            """)
    int batchMarkSent(@Param("ids") List<Long> ids);

    @Update("""
            UPDATE tb_local_message
            SET status = CASE WHEN retry_count + 1 >= #{maxRetryCount} THEN 2 ELSE 0 END,
                next_retry_time = CASE WHEN retry_count + 1 >= #{maxRetryCount} THEN next_retry_time ELSE #{nextRetryTime} END,
                retry_count = retry_count + 1
            WHERE id = #{id} AND status = 0
    """)
    int markFailed(@Param("maxRetryCount") int maxRetryCount,
                   @Param("nextRetryTime") LocalDateTime nextRetryTime,
                   @Param("id") Long id);

    @Delete("""
            DELETE FROM tb_local_message
            WHERE status IN (1, 2)
              AND update_time < #{deadline}
            LIMIT #{limit}
    """)
    int deleteFinishedBefore(@Param("deadline") LocalDateTime deadline,
                             @Param("limit") int limit);

    @Select("""
            SELECT * FROM tb_local_message
            WHERE status = 2 AND update_time > #{since}
            ORDER BY update_time ASC
            LIMIT #{limit}
    """)
    List<LocalMessage> selectAbandonedSince(@Param("since") LocalDateTime since,
                                            @Param("limit") int limit);

    /** 最终对账静默期护栏：确认无在途 REDIS_REFUND 补偿任务尚未同步到 Redis。 */
    @Select("SELECT COUNT(*) FROM tb_local_message WHERE biz_type = 'REDIS_REFUND' AND status = 0")
    int countPendingRedisRefunds();
}
