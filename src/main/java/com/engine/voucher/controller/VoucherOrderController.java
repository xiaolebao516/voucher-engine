package com.engine.voucher.controller;

import com.engine.voucher.service.AsyncSeckillEdgeService;
import com.engine.voucher.service.VoucherOrderService;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.web.bind.annotation.*;

import java.util.concurrent.CompletableFuture;

@RestController
@RequestMapping("/api/voucher")
@RequiredArgsConstructor
public class VoucherOrderController {

    private final VoucherOrderService voucherOrderService;
    private final AsyncSeckillEdgeService asyncSeckillEdgeService;

    /**
     * P2 非阻塞接入开关（默认 true）：
     * 设为 false 可在同一个 jar 内退回同步 Servlet 路径，便于本地同口径 A/B 对照。
     */
    @Value("${seckill.edge.async-enabled:true}")
    private boolean asyncEdgeEnabled;

    // 基准接口：纯 MySQL 乐观锁抢券（第五关压测对比用）
    @PostMapping("/{id}/seckill-db")
    public String seckillByDb(@PathVariable("id") Long voucherId, @RequestParam Long userId) {
        return voucherOrderService.seckillByDb(voucherId, userId);
    }

    // 正式高并发接口：Redis + Lua 原子抢券（P2 启用非阻塞 Servlet Async + Lettuce Async）
    @PostMapping("/{id}/seckill")
    public CompletableFuture<String> seckill(@PathVariable("id") Long voucherId, @RequestParam Long userId) {
        if (asyncEdgeEnabled) {
            return asyncSeckillEdgeService.seckillAsync(voucherId, userId);
        }
        return CompletableFuture.completedFuture(voucherOrderService.seckillByRedis(voucherId, userId));
    }
}
