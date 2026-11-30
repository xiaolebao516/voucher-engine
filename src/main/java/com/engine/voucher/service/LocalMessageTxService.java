package com.engine.voucher.service;

import com.engine.voucher.mapper.LocalMessageMapper;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;

/**
 * 本地消息状态的事务边界。
 *
 * 投递在业务事务资源释放后执行；通过独立 Bean 显式提交失败状态更新。
 * 默认 REQUIRED 在无外层事务时开启新事务，不再同时占用两条连接。
 */
@Service
@RequiredArgsConstructor
public class LocalMessageTxService {

    private final LocalMessageMapper localMessageMapper;

    @Transactional
    public int markFailed(int maxRetryCount, LocalDateTime nextRetryTime, Long id) {
        return localMessageMapper.markFailed(maxRetryCount, nextRetryTime, id);
    }
}
