package com.engine.voucher.controller;

import com.engine.voucher.service.UnifiedSeckillService;
import com.engine.voucher.service.VoucherOrderService;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/voucher")
public class VoucherOrderController {

    private final VoucherOrderService voucherOrderService;
    private final UnifiedSeckillService unifiedSeckillService;
    private final boolean unifiedLuaEnabled;

    public VoucherOrderController(
            VoucherOrderService voucherOrderService,
            UnifiedSeckillService unifiedSeckillService,
            @Value("${seckill.p1.unified-lua-enabled:true}") boolean unifiedLuaEnabled) {
        this.voucherOrderService = voucherOrderService;
        this.unifiedSeckillService = unifiedSeckillService;
        this.unifiedLuaEnabled = unifiedLuaEnabled;
    }

    // 基准接口：纯 MySQL 乐观锁抢券（第五关压测对比用）
    @PostMapping("/{id}/seckill-db")
    public String seckillByDb(@PathVariable("id") Long voucherId, @RequestParam Long userId) {
        return voucherOrderService.seckillByDb(voucherId, userId);
    }

    // 正式高并发接口：P1 默认走 1-RTT 合并 Lua 路径；设 seckill.p1.unified-lua-enabled=false 可切回原 2-RTT 路径做同 jar A/B
    @PostMapping("/{id}/seckill")
    public String seckill(@PathVariable("id") Long voucherId, @RequestParam Long userId) {
        if (unifiedLuaEnabled) {
            return unifiedSeckillService.seckillByRedis(voucherId, userId);
        }
        return voucherOrderService.seckillByRedis(voucherId, userId);
    }
}
