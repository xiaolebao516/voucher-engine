package com.engine.voucher.service;

import com.engine.voucher.mapper.StockBucketMapper;
import com.engine.voucher.mapper.VoucherMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.HashMap;
import java.util.Map;
import java.util.TreeMap;

import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class StockBucketServiceBatchTest {

    private static final long VOUCHER_ID = 1001L;

    private VoucherMapper voucherMapper;
    private StockBucketMapper stockBucketMapper;
    private StockBucketService stockBucketService;

    @BeforeEach
    void setUp() {
        voucherMapper = mock(VoucherMapper.class);
        stockBucketMapper = mock(StockBucketMapper.class);
        TransactionTemplate transactionTemplate = mock(TransactionTemplate.class);
        stockBucketService = new StockBucketService(voucherMapper, stockBucketMapper, transactionTemplate);
    }

    @Test
    @DisplayName("deductByDeltas 支持 TreeMap 且按 bucketId 升序扣减")
    void deductByDeltasSupportsTreeMapInAscendingOrder() {
        when(stockBucketMapper.deductByDelta(eq(VOUCHER_ID), anyInt(), anyInt())).thenReturn(1);
        TreeMap<Integer, Integer> deltas = new TreeMap<>();
        deltas.put(3, 2);
        deltas.put(1, 4);
        deltas.put(2, 1);

        stockBucketService.deductByDeltas(VOUCHER_ID, deltas);

        InOrder order = inOrder(stockBucketMapper);
        order.verify(stockBucketMapper).deductByDelta(VOUCHER_ID, 1, 4);
        order.verify(stockBucketMapper).deductByDelta(VOUCHER_ID, 2, 1);
        order.verify(stockBucketMapper).deductByDelta(VOUCHER_ID, 3, 2);
        verifyNoInteractions(voucherMapper);
    }

    @Test
    @DisplayName("deductByDeltas 支持 Map.of 且按 bucketId 升序扣减")
    void deductByDeltasSupportsMapOfInAscendingOrder() {
        when(stockBucketMapper.deductByDelta(eq(VOUCHER_ID), anyInt(), anyInt())).thenReturn(1);
        Map<Integer, Integer> deltas = Map.of(5, 1, 0, 3, 2, 2);

        stockBucketService.deductByDeltas(VOUCHER_ID, deltas);

        InOrder order = inOrder(stockBucketMapper);
        order.verify(stockBucketMapper).deductByDelta(VOUCHER_ID, 0, 3);
        order.verify(stockBucketMapper).deductByDelta(VOUCHER_ID, 2, 2);
        order.verify(stockBucketMapper).deductByDelta(VOUCHER_ID, 5, 1);
        verifyNoInteractions(voucherMapper);
    }

    @Test
    @DisplayName("deductByDeltas 保留 legacy 单库存行 null 键语义")
    void deductByDeltasSupportsLegacyNullKey() {
        when(voucherMapper.deductStockByDelta(VOUCHER_ID, 6)).thenReturn(1);
        Map<Integer, Integer> deltas = new HashMap<>();
        deltas.put(null, 6);

        stockBucketService.deductByDeltas(VOUCHER_ID, deltas);

        verify(voucherMapper).deductStockByDelta(VOUCHER_ID, 6);
        verifyNoInteractions(stockBucketMapper);
    }

    @Test
    @DisplayName("refundByDeltas 支持 TreeMap 与 Map.of 且按 bucketId 升序退库")
    void refundByDeltasSupportsTreeMapAndMapOfInAscendingOrder() {
        when(stockBucketMapper.refundByDelta(eq(VOUCHER_ID), anyInt(), anyInt())).thenReturn(1);

        TreeMap<Integer, Integer> treeDeltas = new TreeMap<>();
        treeDeltas.put(4, 1);
        treeDeltas.put(1, 2);
        stockBucketService.refundByDeltas(VOUCHER_ID, treeDeltas);

        Map<Integer, Integer> mapOfDeltas = Map.of(6, 3, 2, 1);
        stockBucketService.refundByDeltas(VOUCHER_ID, mapOfDeltas);

        InOrder order = inOrder(stockBucketMapper);
        order.verify(stockBucketMapper).refundByDelta(VOUCHER_ID, 1, 2);
        order.verify(stockBucketMapper).refundByDelta(VOUCHER_ID, 4, 1);
        order.verify(stockBucketMapper).refundByDelta(VOUCHER_ID, 2, 1);
        order.verify(stockBucketMapper).refundByDelta(VOUCHER_ID, 6, 3);
        verifyNoInteractions(voucherMapper);
    }

    @Test
    @DisplayName("refundByDeltas 保留 legacy 单库存行 null 键语义")
    void refundByDeltasSupportsLegacyNullKey() {
        when(voucherMapper.refundStockByDelta(VOUCHER_ID, 4)).thenReturn(1);
        Map<Integer, Integer> deltas = new HashMap<>();
        deltas.put(null, 4);

        stockBucketService.refundByDeltas(VOUCHER_ID, deltas);

        verify(voucherMapper).refundStockByDelta(VOUCHER_ID, 4);
        verifyNoInteractions(stockBucketMapper);
    }
}
