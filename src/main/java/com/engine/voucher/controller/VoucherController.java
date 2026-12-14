package com.engine.voucher.controller;

import com.engine.voucher.entity.Voucher;
import com.engine.voucher.service.VoucherService;
import com.engine.voucher.task.SeckillReconciliationTask;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/voucher")
@RequiredArgsConstructor
public class VoucherController {

    private final VoucherService voucherService;
    private final SeckillReconciliationTask reconciliationTask;

    @PostMapping("/{id}/warmup")
    public String warmup(@PathVariable Long id) {
        voucherService.warmupVoucher(id);
        return "预热成功";
    }

    @GetMapping("/{id}")
    public Voucher queryById(@PathVariable Long id) {
        return voucherService.queryVoucherById(id);
    }

    @PostMapping("/{id}/offline")
    public String offline(@PathVariable Long id) {
        voucherService.offlineVoucher(id);
        return "已下架id为" + id + "的券";
    }

    @PostMapping("/{id}/reconcile")
    public SeckillReconciliationTask.ReconciliationReport reconcile(
            @PathVariable Long id,
            @RequestParam(defaultValue = "false") boolean bypassQuiescence) {
        return reconciliationTask.reconcileVoucher(id, bypassQuiescence);
    }
}