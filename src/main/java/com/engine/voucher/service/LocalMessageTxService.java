package com.engine.voucher.service;

import com.engine.voucher.mapper.LocalMessageMapper;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;

/**
 * 本地消息状态的事务边界。
 *
 * afterCommit 回调发生在原事务提交之后、Spring 清理事务资源之前。
 * 此时直接通过 Mapper 更新，可能仍复用原事务绑定的 SqlSession，
 * 而原事务不会再进行一次提交。因此需要通过独立 Bean 的代理调用 REQUIRES_NEW。
 */
@Service
@RequiredArgsConstructor
public class LocalMessageTxService {

    private final LocalMessageMapper localMessageMapper;

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public int markFailedInNewTransaction(int maxRetryCount, LocalDateTime nextRetryTime, Long id) {
        return localMessageMapper.markFailed(maxRetryCount, nextRetryTime, id);
    }
}
