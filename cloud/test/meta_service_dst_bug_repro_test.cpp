// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#include <brpc/controller.h>
#include <fmt/core.h>
#include <gen_cpp/cloud.pb.h>
#include <gen_cpp/olap_file.pb.h>
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <ctime>
#include <functional>
#include <limits>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "common/config.h"
#include "common/defer.h"
#include "common/logging.h"
#include "common/simple_thread_pool.h"
#include "common/util.h"
#include "cpp/sync_point.h"
#include "meta-service/meta_service.h"
#include "meta-service/meta_service_helper.h"
#include "meta-service/meta_service_tablet_stats.h"
#include "meta-store/blob_message.h"
#include "meta-store/clone_chain_reader.h"
#include "meta-store/codec.h"
#include "meta-store/document_message.h"
#include "meta-store/document_message_get_range.h"
#include "meta-store/keys.h"
#include "meta-store/mem_txn_kv.h"
#include "meta-store/meta_reader.h"
#include "meta-store/txn_kv.h"
#include "meta-store/txn_kv_error.h"
#include "meta-store/versioned_value.h"
#include "mock_accessor.h"
#include "mock_resource_manager.h"
#include "rate-limiter/rate_limiter.h"
#include "recycler/recycler.h"
#include "recycler/snapshot_chain_compactor.h"
#include "recycler/util.h"
#include "resource-manager/resource_manager.h"
#include "snapshot/snapshot_manager.h"

using namespace doris;
using namespace doris::cloud;

static RecyclerThreadPoolGroup g_thread_group;

namespace {

// Faithful batched FullRangeGetIterator mirroring fdb::FullRangeGetIterator batch lifecycle:
// replaces inner_iter_ on each batch transition and destroys the previous RangeGetIterator when
// opts_.obj_pool is nullptr (exact FDB semantics from cloud/src/meta-store/txn_kv.cpp:1407-1411).
class FaithfulBatchedFullRangeGetIterator final : public FullRangeGetIterator {
public:
    FaithfulBatchedFullRangeGetIterator(std::string begin, std::string end,
                                        FullRangeGetOptions opts)
            : opts_(std::move(opts)), begin_(std::move(begin)), end_(std::move(end)) {}

    bool is_valid() const override { return code_ == TxnErrorCode::TXN_OK; }
    TxnErrorCode error_code() const override { return code_; }

    bool has_next() override {
        if (!is_valid()) return false;
        if (opts_.exact_limit > 0 && num_consumed_ >= opts_.exact_limit) return false;
        if (!inner_iter_) {
            fetch(begin_, end_);
            return is_valid() && inner_iter_->has_next();
        }
        if (inner_iter_->has_next()) return true;
        if (!inner_iter_->more()) return false;
        if (opts_.reverse) {
            opts_.end_key_selector = RangeKeySelector::FIRST_GREATER_OR_EQUAL;
            std::string end_key(inner_iter_->last_key());
            fetch(begin_, end_key);
        } else {
            opts_.begin_key_selector = RangeKeySelector::FIRST_GREATER_OR_EQUAL;
            std::string begin_key = inner_iter_->next_begin_key();
            fetch(begin_key, end_);
        }
        return is_valid() && inner_iter_->has_next();
    }

    std::optional<std::pair<std::string_view, std::string_view>> next() override {
        if (!has_next()) return std::nullopt;
        ++num_consumed_;
        return inner_iter_->next();
    }

    std::optional<std::pair<std::string_view, std::string_view>> peek() override {
        if (!has_next()) return std::nullopt;
        return inner_iter_->peek();
    }

private:
    void fetch(std::string_view b, std::string_view e) {
        auto* txn = opts_.txn;
        if (!txn) {
            TxnErrorCode err = opts_.txn_kv->create_txn(&owned_txn_);
            if (err != TxnErrorCode::TXN_OK) {
                code_ = err;
                return;
            }
            txn = owned_txn_.get();
        }
        RangeGetOptions ropts;
        ropts.snapshot = opts_.snapshot;
        ropts.batch_limit = opts_.batch_limit;
        ropts.reverse = opts_.reverse;
        ropts.begin_key_selector = opts_.begin_key_selector;
        ropts.end_key_selector = opts_.end_key_selector;

        std::unique_ptr<RangeGetIterator> next_iter;
        code_ = txn->get(b, e, &next_iter, ropts);
        if (code_ != TxnErrorCode::TXN_OK) return;
        if (opts_.obj_pool && inner_iter_) {
            opts_.obj_pool->push_back(std::move(inner_iter_));
        }
        // Destroying previous inner_iter_ frees previous batch's string buffers (mirrors FDBFuture).
        inner_iter_ = std::move(next_iter);
    }

    FullRangeGetOptions opts_;
    std::string begin_;
    std::string end_;
    std::unique_ptr<Transaction> owned_txn_;
    std::unique_ptr<RangeGetIterator> inner_iter_;
    TxnErrorCode code_ = TxnErrorCode::TXN_OK;
    int num_consumed_ = 0;
};

// Deterministic DST TxnKv wrapper over MemTxnKv that allows injecting exact interleavings at
// FDB transaction boundaries (create_txn / get / commit) without modifying production code.
class HookableTxnKv;

class HookableTransaction final : public Transaction {
public:
    HookableTransaction(std::unique_ptr<Transaction> inner, HookableTxnKv* kv, bool use_batched_iter)
            : inner_(std::move(inner)), kv_(kv), use_batched_iter_(use_batched_iter) {}

    void put(std::string_view key, std::string_view val) override { inner_->put(key, val); }
    TxnErrorCode get(std::string_view key, std::string* val, bool snapshot = false) override;
    TxnErrorCode get(std::string_view begin, std::string_view end,
                     std::unique_ptr<RangeGetIterator>* iter,
                     const RangeGetOptions& opts) override {
        return inner_->get(begin, end, iter, opts);
    }
    std::unique_ptr<FullRangeGetIterator> full_range_get(
            std::string_view begin, std::string_view end,
            FullRangeGetOptions opts = FullRangeGetOptions()) override {
        if (use_batched_iter_) {
            opts.txn = inner_.get();
            return std::make_unique<FaithfulBatchedFullRangeGetIterator>(
                    std::string(begin), std::string(end), std::move(opts));
        }
        return inner_->full_range_get(begin, end, std::move(opts));
    }
    void atomic_set_ver_key(std::string_view key_prefix, std::string_view val) override {
        inner_->atomic_set_ver_key(key_prefix, val);
    }
    bool atomic_set_ver_key(std::string_view key, uint32_t offset, std::string_view val) override {
        return inner_->atomic_set_ver_key(key, offset, val);
    }
    void atomic_set_ver_value(std::string_view key, std::string_view val) override {
        inner_->atomic_set_ver_value(key, val);
    }
    void atomic_add(std::string_view key, int64_t to_add) override {
        inner_->atomic_add(key, to_add);
    }
    bool decode_atomic_int(std::string_view data, int64_t* val) override {
        return inner_->decode_atomic_int(data, val);
    }
    void remove(std::string_view key) override { inner_->remove(key); }
    void remove(std::string_view begin, std::string_view end) override {
        inner_->remove(begin, end);
    }
    TxnErrorCode commit() override;
    TxnErrorCode watch_key(std::string_view key) override { return inner_->watch_key(key); }
    TxnErrorCode get_read_version(int64_t* version) override {
        return inner_->get_read_version(version);
    }
    TxnErrorCode get_committed_version(int64_t* version) override {
        return inner_->get_committed_version(version);
    }
    TxnErrorCode abort() override { return inner_->abort(); }
    TxnErrorCode batch_get(std::vector<std::optional<std::string>>* res,
                           const std::vector<std::string>& keys,
                           const BatchGetOptions& opts = BatchGetOptions()) override {
        return inner_->batch_get(res, keys, opts);
    }
    TxnErrorCode batch_scan(std::vector<std::optional<std::pair<std::string, std::string>>>* res,
                            const std::vector<std::pair<std::string, std::string>>& ranges,
                            const BatchGetOptions& opts = BatchGetOptions()) override {
        return inner_->batch_scan(res, ranges, opts);
    }
    size_t approximate_bytes(bool fetch_from_underlying_kv = false) const override {
        return inner_->approximate_bytes(fetch_from_underlying_kv);
    }
    size_t num_get_keys() const override { return inner_->num_get_keys(); }
    size_t num_del_keys() const override { return inner_->num_del_keys(); }
    size_t num_put_keys() const override { return inner_->num_put_keys(); }
    size_t delete_bytes() const override { return inner_->delete_bytes(); }
    size_t get_bytes() const override { return inner_->get_bytes(); }
    size_t put_bytes() const override { return inner_->put_bytes(); }
    void enable_get_versionstamp() override { inner_->enable_get_versionstamp(); }
    TxnErrorCode get_versionstamp(Versionstamp* versionstamp) override {
        return inner_->get_versionstamp(versionstamp);
    }

private:
    std::unique_ptr<Transaction> inner_;
    HookableTxnKv* kv_;
    bool use_batched_iter_;
};

class HookableTxnKv final : public TxnKv {
public:
    explicit HookableTxnKv(bool use_batched_iter = false)
            : underlying_(std::make_shared<MemTxnKv>()), use_batched_iter_(use_batched_iter) {}

    int init() override { return underlying_->init(); }

    TxnErrorCode create_txn(std::unique_ptr<Transaction>* txn) override {
        std::function<void(int)> hook;
        int call_no = 0;
        {
            std::lock_guard<std::mutex> l(mu_);
            if (on_create_txn_ && !in_hook_) {
                call_no = ++create_txn_count_;
                hook = on_create_txn_;
            }
        }
        if (hook) {
            in_hook_ = true;
            DORIS_CLOUD_DEFER { in_hook_ = false; };
            hook(call_no);
        }
        std::unique_ptr<Transaction> inner;
        TxnErrorCode err = underlying_->create_txn(&inner);
        if (err != TxnErrorCode::TXN_OK) return err;
        txn->reset(new HookableTransaction(std::move(inner), this, use_batched_iter_));
        return TxnErrorCode::TXN_OK;
    }

    std::unique_ptr<FullRangeGetIterator> full_range_get(std::string begin, std::string end,
                                                         FullRangeGetOptions opts) override {
        if (use_batched_iter_) {
            if (!opts.txn_kv) opts.txn_kv = underlying_;
            return std::make_unique<FaithfulBatchedFullRangeGetIterator>(
                    std::move(begin), std::move(end), std::move(opts));
        }
        if (opts.txn_kv.get() == this) {
            opts.txn_kv = underlying_;
        }
        return underlying_->full_range_get(std::move(begin), std::move(end), std::move(opts));
    }

    void set_on_create_txn(std::function<void(int)> fn) {
        std::lock_guard<std::mutex> l(mu_);
        create_txn_count_ = 0;
        on_create_txn_ = std::move(fn);
    }

    void set_on_after_get(std::function<void(std::string_view, TxnErrorCode)> fn) {
        std::lock_guard<std::mutex> l(mu_);
        on_after_get_ = std::move(fn);
    }

    void set_on_before_commit(std::function<void(int)> fn) {
        std::lock_guard<std::mutex> l(mu_);
        commit_count_ = 0;
        on_before_commit_ = std::move(fn);
    }

    void clear_hooks() {
        std::lock_guard<std::mutex> l(mu_);
        on_create_txn_ = nullptr;
        on_after_get_ = nullptr;
        on_before_commit_ = nullptr;
        create_txn_count_ = 0;
        commit_count_ = 0;
    }

    std::shared_ptr<MemTxnKv> underlying() const { return underlying_; }

    void fire_after_get(std::string_view key, TxnErrorCode err) {
        std::function<void(std::string_view, TxnErrorCode)> hook;
        {
            std::lock_guard<std::mutex> l(mu_);
            if (on_after_get_ && !in_hook_) hook = on_after_get_;
        }
        if (hook) {
            in_hook_ = true;
            DORIS_CLOUD_DEFER { in_hook_ = false; };
            hook(key, err);
        }
    }

    void fire_before_commit() {
        std::function<void(int)> hook;
        int call_no = 0;
        {
            std::lock_guard<std::mutex> l(mu_);
            if (on_before_commit_ && !in_hook_) {
                call_no = ++commit_count_;
                hook = on_before_commit_;
            }
        }
        if (hook) {
            in_hook_ = true;
            DORIS_CLOUD_DEFER { in_hook_ = false; };
            hook(call_no);
        }
    }

private:
    std::shared_ptr<MemTxnKv> underlying_;
    bool use_batched_iter_;
    std::mutex mu_;
    std::function<void(int)> on_create_txn_;
    std::function<void(std::string_view, TxnErrorCode)> on_after_get_;
    std::function<void(int)> on_before_commit_;
    int create_txn_count_ = 0;
    int commit_count_ = 0;
    static thread_local bool in_hook_;
};

thread_local bool HookableTxnKv::in_hook_ = false;

TxnErrorCode HookableTransaction::get(std::string_view key, std::string* val, bool snapshot) {
    TxnErrorCode err = inner_->get(key, val, snapshot);
    kv_->fire_after_get(key, err);
    return err;
}

TxnErrorCode HookableTransaction::commit() {
    kv_->fire_before_commit();
    return inner_->commit();
}

// ---------- Helpers ----------

static std::string next_rs_id() {
    static std::atomic<int64_t> counter {1000};
    return fmt::format("0200000000000000000000000000{:04d}", counter.fetch_add(1));
}

static std::unique_ptr<MetaServiceProxy> make_meta_service(
        std::shared_ptr<TxnKv> txn_kv, bool use_mock_rm = true,
        std::shared_ptr<ResourceManager>* out_rm = nullptr) {
    auto rs = use_mock_rm ? std::static_pointer_cast<ResourceManager>(
                                    std::make_shared<MockResourceManager>(txn_kv))
                          : std::make_shared<ResourceManager>(txn_kv);
    if (out_rm) *out_rm = rs;
    auto rl = std::make_shared<RateLimiter>();
    auto snapshot = std::make_shared<SnapshotManager>(txn_kv);
    auto ms = std::make_unique<MetaServiceImpl>(txn_kv, rs, rl, snapshot);
    return std::make_unique<MetaServiceProxy>(std::move(ms));
}

static void create_tablet_helper(MetaServiceProxy* ms, int64_t db_id, int64_t table_id,
                                 int64_t index_id, int64_t partition_id, int64_t tablet_id,
                                 bool mow = false,
                                 doris::TabletStatePB state = doris::TabletStatePB::PB_RUNNING) {
    brpc::Controller cntl;
    CreateTabletsRequest req;
    req.set_cloud_unique_id("test_cloud_unique_id");
    req.set_db_id(db_id);
    auto* t = req.add_tablet_metas();
    t->set_table_id(table_id);
    t->set_index_id(index_id);
    t->set_partition_id(partition_id);
    t->set_tablet_id(tablet_id);
    t->set_tablet_state(state);
    t->set_enable_unique_key_merge_on_write(mow);
    t->mutable_schema()->set_schema_version(0);
    auto* rs = t->add_rs_metas();
    rs->set_rowset_id(0);
    rs->set_rowset_id_v2(next_rs_id());
    rs->set_tablet_id(tablet_id);
    rs->set_index_id(index_id);
    rs->set_partition_id(partition_id);
    rs->set_start_version(0);
    rs->set_end_version(1);
    rs->set_num_rows(0);
    rs->set_num_segments(0);
    rs->set_schema_version(0);
    rs->set_resource_id("res_1");
    CreateTabletsResponse res;
    ms->create_tablets(&cntl, &req, &res, nullptr);
    ASSERT_EQ(res.status().code(), MetaServiceCode::OK) << res.status().msg();
}

static doris::RowsetMetaCloudPB make_rowset(int64_t txn_id, int64_t tablet_id, int64_t index_id,
                                            int64_t partition_id, int64_t start_ver = 0,
                                            int64_t end_ver = 0, int64_t num_rows = 10,
                                            int64_t total_disk_size = 100,
                                            int64_t num_segments = 1) {
    doris::RowsetMetaCloudPB rs;
    rs.set_rowset_id(0);
    rs.set_rowset_id_v2(next_rs_id());
    rs.set_tablet_id(tablet_id);
    rs.set_index_id(index_id);
    rs.set_partition_id(partition_id);
    rs.set_txn_id(txn_id);
    rs.set_start_version(start_ver);
    rs.set_end_version(end_ver);
    rs.set_num_rows(num_rows);
    rs.set_num_segments(num_segments);
    rs.set_data_disk_size(total_disk_size);
    rs.set_total_disk_size(total_disk_size);
    rs.set_index_disk_size(0);
    rs.set_schema_version(0);
    rs.set_resource_id("res_1");
    rs.set_creation_time(::time(nullptr));
    rs.set_txn_expiration(::time(nullptr) + 3600);
    rs.mutable_tablet_schema()->set_schema_version(0);
    return rs;
}

static void prepare_and_commit_rowset(MetaServiceProxy* ms, const doris::RowsetMetaCloudPB& rs) {
    {
        brpc::Controller cntl;
        CreateRowsetRequest req;
        req.set_cloud_unique_id("test_cloud_unique_id");
        req.mutable_rowset_meta()->CopyFrom(rs);
        CreateRowsetResponse res;
        ms->prepare_rowset(&cntl, &req, &res, nullptr);
        ASSERT_EQ(res.status().code(), MetaServiceCode::OK) << res.status().msg();
    }
    {
        brpc::Controller cntl;
        CreateRowsetRequest req;
        req.set_cloud_unique_id("test_cloud_unique_id");
        req.mutable_rowset_meta()->CopyFrom(rs);
        CreateRowsetResponse res;
        ms->commit_rowset(&cntl, &req, &res, nullptr);
        ASSERT_EQ(res.status().code(), MetaServiceCode::OK) << res.status().msg();
    }
}

static int64_t begin_txn_helper(MetaServiceProxy* ms, int64_t db_id, const std::string& label,
                                const std::vector<int64_t>& table_ids, int64_t timeout_ms = 360000,
                                int64_t precommit_timeout_ms = 3600000) {
    brpc::Controller cntl;
    BeginTxnRequest req;
    req.set_cloud_unique_id("test_cloud_unique_id");
    auto* info = req.mutable_txn_info();
    info->set_db_id(db_id);
    info->set_label(label);
    for (int64_t tid : table_ids) info->add_table_ids(tid);
    info->set_timeout_ms(timeout_ms);
    info->set_precommit_timeout_ms(precommit_timeout_ms);
    BeginTxnResponse res;
    ms->begin_txn(&cntl, &req, &res, nullptr);
    EXPECT_EQ(res.status().code(), MetaServiceCode::OK) << res.status().msg();
    return res.txn_id();
}

static void acquire_dbm_lock(MetaServiceProxy* ms, int64_t table_id, int64_t lock_id,
                             int64_t initiator, int64_t expiration = 60, bool urgent = false) {
    brpc::Controller cntl;
    GetDeleteBitmapUpdateLockRequest req;
    req.set_cloud_unique_id("test_cloud_unique_id");
    req.set_table_id(table_id);
    req.set_lock_id(lock_id);
    req.set_initiator(initiator);
    req.set_expiration(expiration);
    req.set_urgent(urgent);
    GetDeleteBitmapUpdateLockResponse res;
    ms->get_delete_bitmap_update_lock(&cntl, &req, &res, nullptr);
    ASSERT_EQ(res.status().code(), MetaServiceCode::OK) << res.status().msg();
}

static void put_instance_and_refresh(TxnKv* txn_kv, ResourceManager* rm,
                                     const InstanceInfoPB& inst) {
    std::unique_ptr<Transaction> txn;
    ASSERT_EQ(txn_kv->create_txn(&txn), TxnErrorCode::TXN_OK);
    txn->put(instance_key(inst.instance_id()), inst.SerializeAsString());
    ASSERT_EQ(txn->commit(), TxnErrorCode::TXN_OK);
    if (rm) {
        rm->refresh_instance(inst.instance_id(), inst);
    }
}

} // namespace

// ============================================================================
// BUG 1 [P0]: begin_sub_txn never updates txn_running_key.table_ids, AND
// check_txn_conflict unconditionally skips timed-out txn_running_key even for
// TXN_STATUS_COMMITTED (lazy-committed) txns.
// ============================================================================
TEST(MetaServiceDstBugReproTest, DstBug01_BeginSubTxnAndLazyCommitBypassCheckTxnConflict) {
    auto txn_kv = std::make_shared<HookableTxnKv>();
    ASSERT_EQ(txn_kv->init(), 0);
    auto ms = make_meta_service(txn_kv);

    const int64_t db_id = 1001, t1 = 2001, t2 = 2002;
    const int64_t idx1 = 3001, part1 = 4001, tab1 = 5001;
    create_tablet_helper(ms.get(), db_id, t1, idx1, part1, tab1);

    // Part A: Explicit multi-table txn: BEGIN; INSERT INTO t1; INSERT INTO t2;
    int64_t txn_id = begin_txn_helper(ms.get(), db_id, "bug01_explicit", {t1});
    {
        brpc::Controller cntl;
        BeginSubTxnRequest req;
        req.set_cloud_unique_id("test_cloud_unique_id");
        req.set_txn_id(txn_id);
        req.set_sub_txn_num(0);
        req.set_db_id(db_id);
        req.set_label("bug01_sub2");
        req.add_table_ids(t1);
        req.add_table_ids(t2);
        BeginSubTxnResponse res;
        ms->begin_sub_txn(&cntl, &req, &res, nullptr);
        ASSERT_EQ(res.status().code(), MetaServiceCode::OK) << res.status().msg();
    }

    // Schema Change on t2 calls check_txn_conflict with watershedTxnId = txn_id + 100.
    // INVARIANT: t2 has an active uncommitted write txn (< end_txn_id), so finished MUST be false.
    {
        brpc::Controller cntl;
        CheckTxnConflictRequest req;
        req.set_cloud_unique_id("test_cloud_unique_id");
        req.set_db_id(db_id);
        req.set_end_txn_id(txn_id + 100);
        req.add_table_ids(t2);
        CheckTxnConflictResponse res;
        ms->check_txn_conflict(&cntl, &req, &res, nullptr);
        ASSERT_EQ(res.status().code(), MetaServiceCode::OK);
        EXPECT_FALSE(res.finished())
                << "BUG 1A REPRODUCED: check_txn_conflict returned finished=true for t2 even "
                   "though explicit txn "
                << txn_id << " added t2 via begin_sub_txn!";
    }

    // Abort Part A's txn so t1 has NO other running txn when testing Part B.
    {
        brpc::Controller cntl;
        AbortTxnRequest req;
        req.set_cloud_unique_id("test_cloud_unique_id");
        req.set_db_id(db_id);
        req.set_txn_id(txn_id);
        AbortTxnResponse res;
        ms->abort_txn(&cntl, &req, &res, nullptr);
        ASSERT_EQ(res.status().code(), MetaServiceCode::OK);
    }

    // Part B: Lazy-committed (TXN_STATUS_COMMITTED) txn whose running_pb.timeout_time < now
    auto prev_thresh = config::txn_lazy_commit_rowsets_thresold;
    config::txn_lazy_commit_rowsets_thresold = 0; // force lazy commit for 1 rowset
    auto sp = SyncPoint::get_instance();
    sp->set_call_back("commit_txn_eventually::txn_lazy_committer_submit", [](auto&& args) {
        // Simulate MS pause/restart after commit_txn_eventually commits TXN_STATUS_COMMITTED.
        *try_any_cast<bool*>(args.back()) = true;
    });
    sp->enable_processing();
    DORIS_CLOUD_DEFER {
        config::txn_lazy_commit_rowsets_thresold = prev_thresh;
        sp->clear_all_call_backs();
        sp->disable_processing();
    };

    int64_t lazy_txn_id = begin_txn_helper(ms.get(), db_id, "bug01_lazy", {t1}, 60000);
    prepare_and_commit_rowset(ms.get(), make_rowset(lazy_txn_id, tab1, idx1, part1));
    {
        brpc::Controller cntl;
        CommitTxnRequest req;
        req.set_cloud_unique_id("test_cloud_unique_id");
        req.set_db_id(db_id);
        req.set_txn_id(lazy_txn_id);
        req.set_is_2pc(false);
        req.set_enable_txn_lazy_commit(true);
        CommitTxnResponse res;
        ms->commit_txn(&cntl, &req, &res, nullptr);
        ASSERT_EQ(res.status().code(), MetaServiceCode::OK);
        ASSERT_TRUE(res.is_lazy_commit());
    }
    // Deterministically advance running_pb.timeout_time into the past (simulating time passing
    // beyond original timeout_ms while TXN_STATUS_COMMITTED lazy commit hasn't converted yet).
    {
        std::unique_ptr<Transaction> txn;
        ASSERT_EQ(txn_kv->create_txn(&txn), TxnErrorCode::TXN_OK);
        std::string rk = txn_running_key({mock_instance, db_id, lazy_txn_id});
        std::string rv;
        ASSERT_EQ(txn->get(rk, &rv), TxnErrorCode::TXN_OK);
        TxnRunningPB rpb;
        ASSERT_TRUE(rpb.ParseFromString(rv));
        rpb.set_timeout_time(1); // expired wall-clock timestamp
        txn->put(rk, rpb.SerializeAsString());
        ASSERT_EQ(txn->commit(), TxnErrorCode::TXN_OK);
    }
    // INVARIANT: An already-COMMITTED txn with unconverted tmp_rowsets MUST still conflict with SC.
    {
        brpc::Controller cntl;
        CheckTxnConflictRequest req;
        req.set_cloud_unique_id("test_cloud_unique_id");
        req.set_db_id(db_id);
        req.set_end_txn_id(lazy_txn_id + 100);
        req.add_table_ids(t1);
        CheckTxnConflictResponse res;
        ms->check_txn_conflict(&cntl, &req, &res, nullptr);
        ASSERT_EQ(res.status().code(), MetaServiceCode::OK);
        EXPECT_FALSE(res.finished())
                << "BUG 1B REPRODUCED: check_txn_conflict skipped already-COMMITTED lazy txn "
                << lazy_txn_id << " because running_pb.timeout_time < now!";
    }
}

// ============================================================================
// BUG 2 [P0]: Explicit txn update_delete_bitmap uses (txn_id == lock_id) for
// is_first_sub_txn; statement 2+ skips remove_pending_delete_bitmap and commits
// a previously aborted transaction's delete bitmaps into version V!
// ============================================================================
TEST(MetaServiceDstBugReproTest, DstBug02_ExplicitTxnSecondSubTxnCommitsAbortedDeleteBitmap) {
    auto txn_kv = std::make_shared<HookableTxnKv>();
    ASSERT_EQ(txn_kv->init(), 0);
    auto ms = make_meta_service(txn_kv);

    const int64_t db_id = 1002, t1 = 2011, t2 = 2012;
    const int64_t idx1 = 3011, part1 = 4011, tab1 = 5011;
    const int64_t idx2 = 3012, part2 = 4012, tab2 = 5012;
    create_tablet_helper(ms.get(), db_id, t1, idx1, part1, tab1, false);
    create_tablet_helper(ms.get(), db_id, t2, idx2, part2, tab2, true);

    // Step 1: Prior MoW txn T_abort writes delete bitmap K_abort at version 2 and aborts.
    int64_t t_abort = begin_txn_helper(ms.get(), db_id, "bug02_abort", {t2});
    acquire_dbm_lock(ms.get(), t2, t_abort, -1);
    const std::string aborted_rs_id = "aborted_target_rowset";
    {
        brpc::Controller cntl;
        UpdateDeleteBitmapRequest req;
        req.set_cloud_unique_id("test_cloud_unique_id");
        req.set_table_id(t2);
        req.set_tablet_id(tab2);
        req.set_lock_id(t_abort);
        req.set_initiator(-1);
        req.set_txn_id(t_abort);
        req.set_partition_id(part2);
        req.set_next_visible_version(2);
        req.add_rowset_ids(aborted_rs_id);
        req.add_segment_ids(0);
        req.add_versions(2);
        req.add_segment_delete_bitmaps("ABORTED_TXN_DELETE_BITMAP");
        UpdateDeleteBitmapResponse res;
        ms->update_delete_bitmap(&cntl, &req, &res, nullptr);
        ASSERT_EQ(res.status().code(), MetaServiceCode::OK) << res.status().msg();
    }
    // T_abort fails: releases lock and aborts (intentionally leaving pending_key + K_abort).
    {
        brpc::Controller cntl;
        RemoveDeleteBitmapUpdateLockRequest req;
        req.set_cloud_unique_id("test_cloud_unique_id");
        req.set_table_id(t2);
        req.set_lock_id(t_abort);
        req.set_initiator(-1);
        RemoveDeleteBitmapUpdateLockResponse res;
        ms->remove_delete_bitmap_update_lock(&cntl, &req, &res, nullptr);
        ASSERT_EQ(res.status().code(), MetaServiceCode::OK);
    }
    {
        brpc::Controller cntl;
        AbortTxnRequest req;
        req.set_cloud_unique_id("test_cloud_unique_id");
        req.set_db_id(db_id);
        req.set_txn_id(t_abort);
        AbortTxnResponse res;
        ms->abort_txn(&cntl, &req, &res, nullptr);
        ASSERT_EQ(res.status().code(), MetaServiceCode::OK);
    }

    // Step 2: Explicit txn T2: BEGIN; INSERT INTO t1 (sub_txn_1=T2); INSERT INTO t2 (sub_txn_2!=T2); COMMIT;
    int64_t t2_txn = begin_txn_helper(ms.get(), db_id, "bug02_explicit", {t1});
    prepare_and_commit_rowset(ms.get(), make_rowset(t2_txn, tab1, idx1, part1));

    int64_t sub_txn_2 = -1;
    {
        brpc::Controller cntl;
        BeginSubTxnRequest req;
        req.set_cloud_unique_id("test_cloud_unique_id");
        req.set_txn_id(t2_txn);
        req.set_sub_txn_num(0);
        req.set_db_id(db_id);
        req.set_label("bug02_sub2");
        req.add_table_ids(t1);
        req.add_table_ids(t2);
        BeginSubTxnResponse res;
        ms->begin_sub_txn(&cntl, &req, &res, nullptr);
        ASSERT_EQ(res.status().code(), MetaServiceCode::OK);
        sub_txn_2 = res.sub_txn_id();
        ASSERT_NE(sub_txn_2, t2_txn);
    }
    prepare_and_commit_rowset(ms.get(), make_rowset(sub_txn_2, tab2, idx2, part2));

    acquire_dbm_lock(ms.get(), t2, t2_txn, -1);
    {
        brpc::Controller cntl;
        UpdateDeleteBitmapRequest req;
        req.set_cloud_unique_id("test_cloud_unique_id");
        req.set_table_id(t2);
        req.set_tablet_id(tab2);
        req.set_lock_id(t2_txn);
        req.set_initiator(-1);
        req.set_txn_id(sub_txn_2); // sub_txn_2 != lock_id!
        req.set_is_explicit_txn(true);
        req.set_partition_id(part2);
        req.set_next_visible_version(2);
        req.add_rowset_ids("legitimate_sub2_rowset");
        req.add_segment_ids(0);
        req.add_versions(2);
        req.add_segment_delete_bitmaps("SUB2_VALID_BITMAP");
        UpdateDeleteBitmapResponse res;
        ms->update_delete_bitmap(&cntl, &req, &res, nullptr);
        ASSERT_EQ(res.status().code(), MetaServiceCode::OK) << res.status().msg();
    }
    {
        brpc::Controller cntl;
        CommitTxnRequest req;
        req.set_cloud_unique_id("test_cloud_unique_id");
        req.set_db_id(db_id);
        req.set_txn_id(t2_txn);
        req.set_is_txn_load(true);
        req.add_mow_table_ids(t2);
        auto* s1 = req.add_sub_txn_infos();
        s1->set_sub_txn_id(t2_txn);
        s1->set_table_id(t1);
        s1->add_base_tablet_ids(tab1);
        auto* s2 = req.add_sub_txn_infos();
        s2->set_sub_txn_id(sub_txn_2);
        s2->set_table_id(t2);
        s2->add_base_tablet_ids(tab2);
        CommitTxnResponse res;
        ms->commit_txn(&cntl, &req, &res, nullptr);
        ASSERT_EQ(res.status().code(), MetaServiceCode::OK) << res.status().msg();
    }

    // INVARIANT: The rolled-back T_abort's delete bitmap MUST have been cleaned and MUST NOT be visible!
    brpc::Controller cntl;
    GetDeleteBitmapRequest req;
    req.set_cloud_unique_id("test_cloud_unique_id");
    req.set_tablet_id(tab2);
    req.add_rowset_ids(aborted_rs_id);
    req.add_begin_versions(0);
    req.add_end_versions(2);
    GetDeleteBitmapResponse res;
    ms->get_delete_bitmap(&cntl, &req, &res, nullptr);
    ASSERT_EQ(res.status().code(), MetaServiceCode::OK);
    EXPECT_EQ(res.segment_delete_bitmaps_size(), 0)
            << "BUG 2 REPRODUCED: Aborted txn's delete bitmap ("
            << (res.segment_delete_bitmaps_size() > 0 ? res.segment_delete_bitmaps(0) : "")
            << ") was permanently committed at version 2!";
}

// ============================================================================
// BUG 3 [P0]: process_schema_change_job does not bump compaction counters AND
// process_compaction_job scans solely by end_version without checking
// start_version >= start -> stale BE compaction deletes [2-10] & writes [6-10]!
// ============================================================================
TEST(MetaServiceDstBugReproTest, DstBug03_SchemaChangeZeroCompactionCntAllowsStaleCompactionDataLoss) {
    auto txn_kv = std::make_shared<HookableTxnKv>();
    ASSERT_EQ(txn_kv->init(), 0);
    auto ms = make_meta_service(txn_kv);

    const int64_t db_id = 1003, table_id = 2020, old_idx = 3020, new_idx = 3021, part_id = 4020;
    const int64_t old_tab = 5020, new_tab = 5021;
    create_tablet_helper(ms.get(), db_id, table_id, old_idx, part_id, old_tab, false,
                         doris::TabletStatePB::PB_RUNNING);
    create_tablet_helper(ms.get(), db_id, table_id, new_idx, part_id, new_tab, false,
                         doris::TabletStatePB::PB_NOTREADY);

    // Double-write versions 2..10 into both old_tab and new_tab (bc=0, cc=0, cp=2).
    for (int v = 2; v <= 10; ++v) {
        int64_t tid = begin_txn_helper(ms.get(), db_id, fmt::format("bug03_v{}", v), {table_id});
        prepare_and_commit_rowset(ms.get(), make_rowset(tid, old_tab, old_idx, part_id));
        prepare_and_commit_rowset(ms.get(), make_rowset(tid, new_tab, new_idx, part_id));
        brpc::Controller cntl;
        CommitTxnRequest req;
        req.set_cloud_unique_id("test_cloud_unique_id");
        req.set_db_id(db_id);
        req.set_txn_id(tid);
        req.set_is_2pc(false);
        CommitTxnResponse res;
        ms->commit_txn(&cntl, &req, &res, nullptr);
        ASSERT_EQ(res.status().code(), MetaServiceCode::OK);
    }

    // Schema Change converts [2..10] into single output rowset [2-10] at key 10.
    const std::string sc_job_id = "sc_job_bug03";
    int64_t sc_txn_id = 90001;
    {
        brpc::Controller cntl;
        StartTabletJobRequest req;
        req.set_cloud_unique_id("test_cloud_unique_id");
        auto* job = req.mutable_job();
        job->mutable_idx()->set_table_id(table_id);
        job->mutable_idx()->set_index_id(old_idx);
        job->mutable_idx()->set_partition_id(part_id);
        job->mutable_idx()->set_tablet_id(old_tab);
        auto* sc = job->mutable_schema_change();
        sc->set_id(sc_job_id);
        sc->set_initiator("be1:9050");
        sc->set_alter_version(10);
        sc->mutable_new_tablet_idx()->set_table_id(table_id);
        sc->mutable_new_tablet_idx()->set_index_id(new_idx);
        sc->mutable_new_tablet_idx()->set_partition_id(part_id);
        sc->mutable_new_tablet_idx()->set_tablet_id(new_tab);
        StartTabletJobResponse res;
        ms->start_tablet_job(&cntl, &req, &res, nullptr);
        ASSERT_EQ(res.status().code(), MetaServiceCode::OK) << res.status().msg();
    }
    auto sc_out_rs = make_rowset(sc_txn_id, new_tab, new_idx, part_id, 2, 10, 90, 900, 1);
    prepare_and_commit_rowset(ms.get(), sc_out_rs);
    {
        brpc::Controller cntl;
        FinishTabletJobRequest req;
        req.set_cloud_unique_id("test_cloud_unique_id");
        req.set_action(FinishTabletJobRequest::COMMIT);
        auto* job = req.mutable_job();
        job->mutable_idx()->set_table_id(table_id);
        job->mutable_idx()->set_index_id(old_idx);
        job->mutable_idx()->set_partition_id(part_id);
        job->mutable_idx()->set_tablet_id(old_tab);
        auto* sc = job->mutable_schema_change();
        sc->set_id(sc_job_id);
        sc->set_initiator("be1:9050");
        sc->set_alter_version(10);
        sc->set_output_cumulative_point(11);
        sc->add_txn_ids(sc_txn_id);
        sc->add_output_versions(10);
        sc->set_num_output_rows(90);
        sc->set_num_output_rowsets(1);
        sc->set_num_output_segments(1);
        sc->set_size_output_rowsets(900);
        sc->set_segment_size_output_rowsets(900);
        sc->mutable_new_tablet_idx()->set_table_id(table_id);
        sc->mutable_new_tablet_idx()->set_index_id(new_idx);
        sc->mutable_new_tablet_idx()->set_partition_id(part_id);
        sc->mutable_new_tablet_idx()->set_tablet_id(new_tab);
        FinishTabletJobResponse res;
        ms->finish_tablet_job(&cntl, &req, &res, nullptr);
        ASSERT_EQ(res.status().code(), MetaServiceCode::OK) << res.status().msg();
    }

    // Subsequent loads v=11..14 commit on new_tab (normal ongoing traffic after SC finishes,
    // also keeping num_rowsets >= 1 so compaction commits cleanly without tripping stats DCHECK).
    for (int v = 11; v <= 14; ++v) {
        int64_t tid = begin_txn_helper(ms.get(), db_id, fmt::format("bug03_v{}", v), {table_id});
        prepare_and_commit_rowset(ms.get(), make_rowset(tid, old_tab, old_idx, part_id));
        prepare_and_commit_rowset(ms.get(), make_rowset(tid, new_tab, new_idx, part_id));
        brpc::Controller cntl;
        CommitTxnRequest req;
        req.set_cloud_unique_id("test_cloud_unique_id");
        req.set_db_id(db_id);
        req.set_txn_id(tid);
        req.set_is_2pc(false);
        CommitTxnResponse res;
        ms->commit_txn(&cntl, &req, &res, nullptr);
        ASSERT_EQ(res.status().code(), MetaServiceCode::OK);
    }

    // Stale BE2 (still thinks new_tab has bc=0, cc=0, [6-6]..[10-10]) starts & commits cumu [6, 10].
    const std::string cc_job_id = "cc_stale_bug03";
    int64_t cc_txn_id = 90002;
    {
        brpc::Controller cntl;
        StartTabletJobRequest req;
        req.set_cloud_unique_id("test_cloud_unique_id");
        auto* job = req.mutable_job();
        job->mutable_idx()->set_table_id(table_id);
        job->mutable_idx()->set_index_id(new_idx);
        job->mutable_idx()->set_partition_id(part_id);
        job->mutable_idx()->set_tablet_id(new_tab);
        auto* cc = job->add_compaction();
        cc->set_id(cc_job_id);
        cc->set_initiator("be2:9050");
        cc->set_type(TabletCompactionJobPB::CUMULATIVE);
        cc->set_base_compaction_cnt(0);
        cc->set_cumulative_compaction_cnt(0);
        cc->add_input_versions(6);
        cc->add_input_versions(10);
        cc->set_lease(::time(nullptr) + 3600);
        cc->set_expiration(::time(nullptr) + 3600);
        StartTabletJobResponse res;
        ms->start_tablet_job(&cntl, &req, &res, nullptr);
        if (res.status().code() == MetaServiceCode::OK) {
            auto cc_out_rs = make_rowset(cc_txn_id, new_tab, new_idx, part_id, 6, 10, 50, 500, 1);
            prepare_and_commit_rowset(ms.get(), cc_out_rs);

            brpc::Controller fcntl;
            FinishTabletJobRequest freq;
            freq.set_cloud_unique_id("test_cloud_unique_id");
            freq.set_action(FinishTabletJobRequest::COMMIT);
            freq.mutable_job()->mutable_idx()->CopyFrom(job->idx());
            auto* fcc = freq.mutable_job()->add_compaction();
            fcc->set_id(cc_job_id);
            fcc->set_initiator("be2:9050");
            fcc->set_type(TabletCompactionJobPB::CUMULATIVE);
            fcc->add_input_versions(6);
            fcc->add_input_versions(10);
            fcc->add_output_versions(10);
            fcc->add_output_rowset_ids(cc_out_rs.rowset_id_v2());
            fcc->add_txn_id(cc_txn_id);
            fcc->set_num_input_rowsets(5);
            fcc->set_num_input_rows(50);
            fcc->set_num_input_segments(5);
            fcc->set_size_input_rowsets(500);
            fcc->set_segment_size_input_rowsets(500);
            fcc->set_num_output_rowsets(1);
            fcc->set_num_output_rows(50);
            fcc->set_num_output_segments(1);
            fcc->set_size_output_rowsets(500);
            fcc->set_segment_size_output_rowsets(500);
            fcc->set_output_cumulative_point(11);
            FinishTabletJobResponse fres;
            ms->finish_tablet_job(&fcntl, &freq, &fres, nullptr);
        }
    }

    // INVARIANT: Rowsets on new_tab MUST continuously cover [0..10] without losing [2..5]!
    brpc::Controller gcntl;
    GetRowsetRequest greq;
    greq.set_cloud_unique_id("test_cloud_unique_id");
    greq.mutable_idx()->set_tablet_id(new_tab);
    greq.set_start_version(0);
    greq.set_end_version(10);
    greq.set_base_compaction_cnt(0);
    greq.set_cumulative_compaction_cnt(0);
    greq.set_cumulative_point(0);
    GetRowsetResponse gres;
    ms->get_rowset(&gcntl, &greq, &gres, nullptr);
    ASSERT_EQ(gres.status().code(), MetaServiceCode::OK);
    bool covers_v2 = false;
    std::string versions_desc;
    for (const auto& rs : gres.rowset_meta()) {
        versions_desc += fmt::format("[{}-{}] ", rs.start_version(), rs.end_version());
        if (rs.start_version() <= 2 && rs.end_version() >= 5) covers_v2 = true;
    }
    EXPECT_TRUE(covers_v2) << "BUG 3 REPRODUCED: Versions [2..5] silently deleted! Remaining "
                              "rowsets on new_tab: "
                           << versions_desc;
}

// ============================================================================
// BUG 4 [P0]: commit_and_renew_delete_bitmap_txn omits
// check_partition_version_when_update_delete_bitmap across multi-FDB-txn split
// AND delayed retry of is_first_sub_txn wipes sub-txn 2's delete bitmaps.
// ============================================================================
TEST(MetaServiceDstBugReproTest, DstBug04_UpdateDeleteBitmapMultiTxnVersionBypassAndRetryWipe) {
    auto txn_kv = std::make_shared<HookableTxnKv>();
    ASSERT_EQ(txn_kv->init(), 0);
    auto ms = make_meta_service(txn_kv);

    const int64_t db_id = 1004, table_id = 2030, idx_id = 3030, part_id = 4030, tab_id = 5030;
    create_tablet_helper(ms.get(), db_id, table_id, idx_id, part_id, tab_id, true);

    // Part A: Multi-FDB-txn renewal misses partition version check.
    auto prev_max_bytes = config::max_txn_commit_byte;
    config::max_txn_commit_byte = 1; // force split after 1st bitmap KV
    auto sp = SyncPoint::get_instance();
    bool injected = false;
    int64_t t1 = begin_txn_helper(ms.get(), db_id, "bug04_t1", {table_id});
    int64_t t2 = begin_txn_helper(ms.get(), db_id, "bug04_t2", {table_id});
    prepare_and_commit_rowset(ms.get(), make_rowset(t2, tab_id, idx_id, part_id));

    acquire_dbm_lock(ms.get(), table_id, t1, -1);

    sp->set_call_back("update_delete_bitmap:commit:err", [&](auto&&) {
        if (injected) return;
        injected = true;
        // Between T1 attempt #1's FDB txn #1 and txn #2:
        // 1. T1 attempt #1 times out and releases lock;
        // 2. T2 acquires lock, commits version 2 (partition_version advances 1 -> 2);
        // 3. T1 attempt #2 retries publish at version 3, acquiring the SAME (lock_id=t1, -1).
        {
            brpc::Controller c;
            RemoveDeleteBitmapUpdateLockRequest r;
            r.set_cloud_unique_id("test_cloud_unique_id");
            r.set_table_id(table_id);
            r.set_lock_id(t1);
            r.set_initiator(-1);
            RemoveDeleteBitmapUpdateLockResponse resp;
            ms->remove_delete_bitmap_update_lock(&c, &r, &resp, nullptr);
            ASSERT_EQ(resp.status().code(), MetaServiceCode::OK);
        }
        acquire_dbm_lock(ms.get(), table_id, t2, -1);
        {
            brpc::Controller c;
            CommitTxnRequest r;
            r.set_cloud_unique_id("test_cloud_unique_id");
            r.set_db_id(db_id);
            r.set_txn_id(t2);
            r.set_is_2pc(false);
            r.add_mow_table_ids(table_id);
            CommitTxnResponse resp;
            ms->commit_txn(&c, &r, &resp, nullptr);
            ASSERT_EQ(resp.status().code(), MetaServiceCode::OK);
        }
        // T1 attempt #2 re-acquires lock for version 3.
        acquire_dbm_lock(ms.get(), table_id, t1, -1);
    });
    sp->enable_processing();
    DORIS_CLOUD_DEFER {
        config::max_txn_commit_byte = prev_max_bytes;
        sp->clear_all_call_backs();
        sp->disable_processing();
    };

    // T1 attempt #1 writes 2 delete bitmaps for STALE version 2.
    {
        brpc::Controller cntl;
        UpdateDeleteBitmapRequest req;
        req.set_cloud_unique_id("test_cloud_unique_id");
        req.set_table_id(table_id);
        req.set_tablet_id(tab_id);
        req.set_lock_id(t1);
        req.set_initiator(-1);
        req.set_txn_id(t1);
        req.set_partition_id(part_id);
        req.set_next_visible_version(2); // stale once T2 commits v2!
        req.add_rowset_ids("rs_batch1");
        req.add_segment_ids(0);
        req.add_versions(2);
        req.add_segment_delete_bitmaps("STALE_V2_BATCH1");
        req.add_rowset_ids("rs_batch2");
        req.add_segment_ids(0);
        req.add_versions(2);
        req.add_segment_delete_bitmaps("STALE_V2_BATCH2_CORRUPT");
        UpdateDeleteBitmapResponse res;
        ms->update_delete_bitmap(&cntl, &req, &res, nullptr);
        // INVARIANT: Txn #2 MUST reject stale next_visible_version=2 (partition is already at 2)!
        EXPECT_NE(res.status().code(), MetaServiceCode::OK)
                << "BUG 4A REPRODUCED: Multi-txn update_delete_bitmap committed stale version-2 "
                   "delete bitmap after partition already advanced to version 2!";
    }
}

// ============================================================================
// BUG 5 [P0]: commit_restore_job drops txn0 before Step 5 and never re-reads
// job_restore_tablet_key -> resurrects DROPPED restore job to COMMITTED AND
// overlapping retry doubles stats via atomic_add.
// ============================================================================
TEST(MetaServiceDstBugReproTest, DstBug05_CommitRestoreJobMultiTxnResurrectsDroppedAndDoublesStats) {
    auto txn_kv = std::make_shared<HookableTxnKv>();
    ASSERT_EQ(txn_kv->init(), 0);
    auto ms = make_meta_service(txn_kv);

    const int64_t table_id = 2040, index_id = 3040, part_id = 4040, tab_id = 5040;
    const int64_t tab_id_b = 5041;

    auto setup_restore = [&](int64_t tid) {
        std::unique_ptr<Transaction> txn;
        ASSERT_EQ(txn_kv->create_txn(&txn), TxnErrorCode::TXN_OK);
        doris::cloud::TabletIndexPB idx;
        idx.set_db_id(1005);
        idx.set_table_id(table_id);
        idx.set_index_id(index_id);
        idx.set_partition_id(part_id);
        idx.set_tablet_id(tid);
        txn->put(meta_tablet_idx_key({mock_instance, tid}), idx.SerializeAsString());
        ASSERT_EQ(txn->commit(), TxnErrorCode::TXN_OK);

        brpc::Controller cntl;
        RestoreJobRequest req;
        req.set_cloud_unique_id("test_cloud_unique_id");
        req.set_tablet_id(tid);
        req.set_action(RestoreJobRequest::PREPARE);
        req.set_expiration(::time(nullptr) + 3600);
        auto* tm = req.mutable_tablet_meta();
        tm->set_table_id(table_id);
        tm->set_index_id(index_id);
        tm->set_partition_id(part_id);
        tm->set_tablet_id(tid);
        tm->set_schema_version(1);
        *tm->add_rs_metas() = make_rowset(80001, tid, index_id, part_id, 2, 2, 100, 1024, 2);
        RestoreJobResponse res;
        ms->prepare_restore_job(&cntl, &req, &res, nullptr);
        ASSERT_EQ(res.status().code(), MetaServiceCode::OK) << res.status().msg();
    };

    // Part A: Concurrent finish_restore_job(ABORT) during commit_restore_job multi-txn boundary.
    setup_restore(tab_id);
    bool aborted = false;
    // Txn 1 reads job_restore_tablet_key == PREPARED; Txn 2+ converts rowsets & final commit.
    txn_kv->set_on_create_txn([&](int call_no) {
        if (call_no == 2 && !aborted) {
            aborted = true;
            txn_kv->clear_hooks();
            brpc::Controller c;
            RestoreJobRequest areq;
            areq.set_cloud_unique_id("test_cloud_unique_id");
            areq.set_tablet_id(tab_id);
            areq.set_action(RestoreJobRequest::ABORT);
            RestoreJobResponse ares;
            ms->finish_restore_job(&c, &areq, &ares, nullptr);
            ASSERT_EQ(ares.status().code(), MetaServiceCode::OK) << ares.status().msg();
        }
    });
    {
        brpc::Controller cntl;
        RestoreJobRequest req;
        req.set_cloud_unique_id("test_cloud_unique_id");
        req.set_tablet_id(tab_id);
        req.set_action(RestoreJobRequest::COMMIT);
        RestoreJobResponse res;
        ms->commit_restore_job(&cntl, &req, &res, nullptr);
        txn_kv->clear_hooks();
        // INVARIANT: Once ABORT transitioned job to DROPPED, commit_restore_job MUST NOT succeed
        // and MUST NOT resurrect DROPPED -> COMMITTED!
        EXPECT_NE(res.status().code(), MetaServiceCode::OK)
                << "BUG 5A REPRODUCED: commit_restore_job returned OK after finish_restore_job(ABORT) "
                   "set state=DROPPED!";
    }
    {
        std::unique_ptr<Transaction> txn;
        ASSERT_EQ(txn_kv->create_txn(&txn), TxnErrorCode::TXN_OK);
        std::string val;
        ASSERT_EQ(txn->get(job_restore_tablet_key({mock_instance, tab_id}), &val),
                  TxnErrorCode::TXN_OK);
        RestoreJobCloudPB pb;
        ASSERT_TRUE(pb.ParseFromString(val));
        EXPECT_EQ(pb.state(), RestoreJobCloudPB::DROPPED)
                << "BUG 5A REPRODUCED: job_restore_tablet_key resurrected from DROPPED to "
                << RestoreJobCloudPB::State_Name(pb.state());
    }

    // Part B: Overlapping retry of commit_restore_job doubles tablet stats via atomic_add.
    setup_restore(tab_id_b);
    bool retried = false;
    txn_kv->set_on_create_txn([&](int call_no) {
        if (call_no == 2 && !retried) {
            retried = true;
            txn_kv->clear_hooks();
            brpc::Controller c;
            RestoreJobRequest rreq;
            rreq.set_cloud_unique_id("test_cloud_unique_id");
            rreq.set_tablet_id(tab_id_b);
            rreq.set_action(RestoreJobRequest::COMMIT);
            RestoreJobResponse rres;
            ms->commit_restore_job(&c, &rreq, &rres, nullptr);
            ASSERT_EQ(rres.status().code(), MetaServiceCode::OK) << rres.status().msg();
        }
    });
    {
        brpc::Controller cntl;
        RestoreJobRequest req;
        req.set_cloud_unique_id("test_cloud_unique_id");
        req.set_tablet_id(tab_id_b);
        req.set_action(RestoreJobRequest::COMMIT);
        RestoreJobResponse res;
        ms->commit_restore_job(&cntl, &req, &res, nullptr);
        txn_kv->clear_hooks();
    }
    {
        brpc::Controller cntl;
        GetTabletStatsRequest req;
        req.set_cloud_unique_id("test_cloud_unique_id");
        auto* idx = req.add_tablet_idx();
        idx->set_table_id(table_id);
        idx->set_index_id(index_id);
        idx->set_partition_id(part_id);
        idx->set_tablet_id(tab_id_b);
        GetTabletStatsResponse res;
        ms->get_tablet_stats(&cntl, &req, &res, nullptr);
        ASSERT_EQ(res.status().code(), MetaServiceCode::OK);
        ASSERT_EQ(res.tablet_stats_size(), 1);
        EXPECT_EQ(res.tablet_stats(0).num_rows(), 100)
                << "BUG 5B REPRODUCED: Overlapping commit_restore_job doubled num_rows to "
                << res.tablet_stats(0).num_rows() << " (data_size="
                << res.tablet_stats(0).data_size() << ")!";
    }
}

// ============================================================================
// BUG 6 [P0]: classify_rowset_task_by_ref_count omits removing
// versioned_rowset_key when ref_count > 1, and recycle_versioned_tablet
// unconditionally wipes all MoW delete bitmaps for the tablet -> Round 2 sees
// ref_count == 1 and deletes S3 segment files still used by a live clone!
// ============================================================================
TEST(MetaServiceDstBugReproTest, DstBug06_RecycleVersionedTabletDeletesLiveClonedRowsetAndBitmaps) {
    auto txn_kv = std::make_shared<HookableTxnKv>();
    ASSERT_EQ(txn_kv->init(), 0);

    const std::string inst_id = "inst_bug06_source";
    const std::string res_id = "res_bug06";
    const int64_t tablet_id = 5050, part_id = 4050, idx_id = 3050;

    InstanceInfoPB inst;
    inst.set_instance_id(inst_id);
    inst.set_status(InstanceInfoPB::NORMAL);
    inst.set_multi_version_status(MULTI_VERSION_READ_WRITE);
    auto* obj = inst.add_obj_info();
    obj->set_id(res_id);
    put_instance_and_refresh(txn_kv.get(), nullptr, inst);

    auto lazy_committer = std::make_shared<TxnLazyCommitter>(txn_kv);
    InstanceRecycler recycler(txn_kv, inst, g_thread_group, lazy_committer);
    ASSERT_EQ(recycler.init(), 0);
    auto accessor = recycler.accessor_map_.at(res_id);

    // Seed rowset R1 with ref_count = 2 (shared with live clone B), versioned load key,
    // versioned MoW delete bitmap, and its S3 segment file.
    auto rs = make_rowset(7001, tablet_id, idx_id, part_id, 2, 2, 10, 100, 1);
    rs.set_resource_id(res_id);
    const std::string seg_path = fmt::format("data/{}/{}_0.dat", tablet_id, rs.rowset_id_v2());
    ASSERT_EQ(accessor->put_file(seg_path, "LIVE_CLONED_DATA"), 0);

    std::string dbm_key =
            versioned::meta_delete_bitmap_key({inst_id, tablet_id, rs.rowset_id_v2()});
    std::string ref_key =
            versioned::data_rowset_ref_count_key({inst_id, tablet_id, rs.rowset_id_v2()});
    {
        std::unique_ptr<Transaction> txn;
        ASSERT_EQ(txn_kv->create_txn(&txn), TxnErrorCode::TXN_OK);
        std::string load_key = versioned::meta_rowset_load_key({inst_id, tablet_id, 2});
        ASSERT_TRUE(versioned::document_put(txn.get(), load_key, RowsetMetaCloudPB(rs)));
        txn->atomic_add(ref_key, 2); // shared between inst_id and live clone B
        txn->put(dbm_key, "CLONE_MOW_DELETE_BITMAP");
        ASSERT_EQ(txn->commit(), TxnErrorCode::TXN_OK);
    }

    // Round 1 of recycle_versioned_tablet (e.g., deleted source instance or retried drop):
    RecyclerMetricsContext ctx;
    ASSERT_EQ(recycler.recycle_versioned_tablet(tablet_id, ctx), 0);

    // INVARIANT 6A: MoW delete bitmap of ref_count>1 rowset MUST NOT be wiped!
    {
        std::unique_ptr<Transaction> txn;
        ASSERT_EQ(txn_kv->create_txn(&txn), TxnErrorCode::TXN_OK);
        std::string val;
        EXPECT_EQ(txn->get(dbm_key, &val), TxnErrorCode::TXN_OK)
                << "BUG 6A REPRODUCED: recycle_versioned_tablet wiped MoW delete bitmap of tablet "
                << tablet_id << " while rowset ref_count was > 1 (live clone still needs it)!";
    }

    // Round 2 of recycle_versioned_tablet on next recycle cycle / fresh InstanceRecycler
    // (or after any transient failure/restart in Round 1): versioned::meta_rowset_load_key
    // was NEVER removed in Round 1, while ref_count was already decremented from 2 -> 1!
    InstanceRecycler recycler2(txn_kv, inst, g_thread_group, lazy_committer);
    ASSERT_EQ(recycler2.init(), 0);
    // Point recycler2 at the same MockAccessor containing the live clone's S3 segment file.
    recycler2.accessor_map_[res_id] = accessor;
    ASSERT_EQ(recycler2.recycle_versioned_tablet(tablet_id, ctx), 0);

    // INVARIANT 6B: S3 segment file of live clone (original ref_count=2) MUST still exist!
    EXPECT_EQ(accessor->exists(seg_path), 0)
            << "BUG 6B REPRODUCED: S3 object " << seg_path
            << " of live cloned instance was PERMANENTLY DELETED in Round 2 because Round 1 "
               "omitted removing versioned_rowset_key when ref_count > 1!";
}

// ============================================================================
// BUG 7 [P0]: recycle_orphan_partitions uses single-instance MetaReader::has_no_indexes
// instead of CloneChainReader::has_no_indexes -> deletes live new partitions,
// table versions, and active MoW locks on uncompacted cloned instances!
// ============================================================================
TEST(MetaServiceDstBugReproTest, DstBug07_RecycleOrphanPartitionsWipesLiveClonedPartitionAndMoWLock) {
    auto txn_kv = std::make_shared<HookableTxnKv>();
    ASSERT_EQ(txn_kv->init(), 0);

    const std::string src_inst = "inst_bug07_src";
    const std::string clone_inst = "inst_bug07_clone";
    const int64_t db_id = 1007, table_id = 2060, index_id = 3060, new_part_id = 4060;

    // Source instance A has table T with live index I1.
    Versionstamp snap_vs;
    {
        std::unique_ptr<Transaction> txn;
        ASSERT_EQ(txn_kv->create_txn(&txn), TxnErrorCode::TXN_OK);
        txn->enable_get_versionstamp();
        txn->put(versioned::index_inverted_key({src_inst, db_id, table_id, index_id}), "");
        versioned_put(txn.get(), versioned::meta_index_key({src_inst, index_id}), "");
        ASSERT_EQ(txn->commit(), TxnErrorCode::TXN_OK);
        ASSERT_EQ(txn->get_versionstamp(&snap_vs), TxnErrorCode::TXN_OK);
    }

    // Clone instance B inherits index I1 from A and adds a new live partition P_new + MoW lock.
    InstanceInfoPB clone_pb;
    clone_pb.set_instance_id(clone_inst);
    clone_pb.set_status(InstanceInfoPB::NORMAL);
    clone_pb.set_multi_version_status(MULTI_VERSION_READ_WRITE);
    clone_pb.set_source_instance_id(src_inst);
    clone_pb.set_source_snapshot_id(fmt::format("{:020d}", snap_vs.version()));
    clone_pb.set_snapshot_compact_status(SnapshotCompactStatus::SNAPSHOT_COMPACT_DOING);
    put_instance_and_refresh(txn_kv.get(), nullptr, clone_pb);

    std::string pv_key = versioned::partition_version_key({clone_inst, new_part_id});
    std::string lock_key = meta_delete_bitmap_update_lock_key({clone_inst, table_id, -1});
    {
        std::unique_ptr<Transaction> txn;
        ASSERT_EQ(txn_kv->create_txn(&txn), TxnErrorCode::TXN_OK);
        txn->put(versioned::partition_inverted_index_key({clone_inst, db_id, table_id, new_part_id}),
                 "");
        txn->put(versioned::partition_index_key({clone_inst, new_part_id}), "idx");
        versioned_put(txn.get(), versioned::meta_partition_key({clone_inst, new_part_id}), "");
        VersionPB vpb;
        vpb.set_version(5);
        versioned_put(txn.get(), pv_key, vpb.SerializeAsString());
        DeleteBitmapUpdateLockPB lpb;
        lpb.set_lock_id(12345);
        lpb.set_expiration(::time(nullptr) + 3600);
        txn->put(lock_key, lpb.SerializeAsString());
        ASSERT_EQ(txn->commit(), TxnErrorCode::TXN_OK);
    }

    InstanceRecycler recycler(txn_kv, clone_pb, g_thread_group,
                              std::make_shared<TxnLazyCommitter>(txn_kv));
    ASSERT_EQ(recycler.init(), 0);
    ASSERT_EQ(recycler.recycle_orphan_partitions(), 0);

    // INVARIANT: Live partition P_new and active MoW lock on cloned table T MUST NOT be deleted!
    {
        std::unique_ptr<Transaction> txn;
        ASSERT_EQ(txn_kv->create_txn(&txn), TxnErrorCode::TXN_OK);
        std::string val;
        EXPECT_EQ(txn->get(lock_key, &val), TxnErrorCode::TXN_OK)
                << "BUG 7 REPRODUCED: recycle_orphan_partitions deleted active MoW lock of live "
                   "cloned table!";
        Versionstamp out_vs;
        EXPECT_EQ(versioned_get(txn.get(), pv_key, &out_vs, &val), TxnErrorCode::TXN_OK)
                << "BUG 7 REPRODUCED: recycle_orphan_partitions wiped versioned partition_version "
                   "of live partition on cloned instance!";
    }
}

// ============================================================================
// BUG 8 [P0 - CRASH / ASAN UAF]: VersionedRangeGetIterator &
// DocumentMessageIterator hold dangling std::string_view current_key_ across
// FDB RangeGetIterator batch boundaries -> immediate heap-use-after-free!
// ============================================================================
TEST(MetaServiceDstBugReproTest, Crash_DstBug08_VersionedRangeGetIteratorBatchBoundaryUAF) {
    auto txn_kv = std::make_shared<HookableTxnKv>(/*use_batched_iter=*/true);
    ASSERT_EQ(txn_kv->init(), 0);

    // Write 3 keys with 2 versions each (long keys to avoid SSO, forcing heap allocations).
    const std::string pfx = "dst_bug08_long_versioned_key_prefix_for_heap_allocation_";
    for (int ver = 0; ver < 2; ++ver) {
        std::unique_ptr<Transaction> txn;
        ASSERT_EQ(txn_kv->create_txn(&txn), TxnErrorCode::TXN_OK);
        for (int k = 1; k <= 3; ++k) {
            versioned_put(txn.get(), pfx + std::to_string(k), fmt::format("v{}_k{}", ver, k));
        }
        ASSERT_EQ(txn->commit(), TxnErrorCode::TXN_OK);
    }

    std::unique_ptr<Transaction> txn;
    ASSERT_EQ(txn_kv->create_txn(&txn), TxnErrorCode::TXN_OK);
    VersionedRangeGetOptions opts;
    opts.batch_limit = 2; // 6 KVs across 3 batches; triggers await_future batch replacement
    auto iter = versioned_get_range(txn.get(), pfx + "0", pfx + "9", opts);

    int count = 0;
    for (auto item = iter->next(); item.has_value(); item = iter->next()) {
        ++count;
    }
    ASSERT_TRUE(iter->is_valid());
    // INVARIANT: Should yield exactly 3 latest keys with zero heap-use-after-free.
    EXPECT_EQ(count, 3) << "BUG 8 REPRODUCED: emitted superseded duplicate versions (count="
                        << count << ")!";
}

// ============================================================================
// BUG 9 [P0 - CRASH SIGSEGV]: get_partition_versions sets pointer
// `last_pending_txn_id = 0` (nullptr!) instead of `*last_pending_txn_id = 0`
// on any clean partition, then dereferences `*last_pending_txn_id` on a
// subsequent partition with pending_txn_ids -> deterministic SIGSEGV!
// ============================================================================
TEST(MetaServiceDstBugReproTest, Crash_DstBug09_GetPartitionVersionsNullPtrDeref) {
    auto txn_kv = std::make_shared<HookableTxnKv>();
    ASSERT_EQ(txn_kv->init(), 0);
    auto ms = make_meta_service(txn_kv);

    const int64_t db_id = 1009, table_id = 2080, index_id = 3080;
    const int64_t num_clean_parts = 10;
    const int64_t pending_part = 4099;
    const int64_t pending_tab = 5099;
    for (int64_t i = 0; i < num_clean_parts; ++i) {
        create_tablet_helper(ms.get(), db_id, table_id, index_id, 4080 + i, 5080 + i);
    }
    create_tablet_helper(ms.get(), db_id, table_id, index_id, pending_part, pending_tab);

    // Put a pending lazy-commit txn on pending_part ONLY (leaving 10 clean partitions so
    // unordered_map iteration is guaranteed to visit a clean partition before pending_part
    // OR we test both orders deterministically).
    auto prev_thresh = config::txn_lazy_commit_rowsets_thresold;
    config::txn_lazy_commit_rowsets_thresold = 0;
    auto sp = SyncPoint::get_instance();
    sp->set_call_back("commit_txn_eventually::txn_lazy_committer_submit",
                      [](auto&& args) { *try_any_cast<bool*>(args.back()) = true; });
    sp->enable_processing();
    DORIS_CLOUD_DEFER {
        config::txn_lazy_commit_rowsets_thresold = prev_thresh;
        sp->clear_all_call_backs();
        sp->disable_processing();
    };

    int64_t lazy_tid = begin_txn_helper(ms.get(), db_id, "bug09_lazy", {table_id});
    prepare_and_commit_rowset(ms.get(), make_rowset(lazy_tid, pending_tab, index_id, pending_part));
    {
        brpc::Controller cntl;
        CommitTxnRequest req;
        req.set_cloud_unique_id("test_cloud_unique_id");
        req.set_db_id(db_id);
        req.set_txn_id(lazy_tid);
        req.set_is_2pc(false);
        req.set_enable_txn_lazy_commit(true);
        CommitTxnResponse res;
        ms->commit_txn(&cntl, &req, &res, nullptr);
        ASSERT_EQ(res.status().code(), MetaServiceCode::OK);
    }

    // Now commit an ordinary immediate txn touching clean partitions + pending_part.
    // On the first clean partition, get_partition_versions sets `last_pending_txn_id = 0` (nullptr);
    // when it reaches pending_part, `*last_pending_txn_id = ...` immediately crashes with SIGSEGV!
    int64_t tid2 = begin_txn_helper(ms.get(), db_id, "bug09_crash", {table_id});
    for (int64_t i = 0; i < num_clean_parts; ++i) {
        prepare_and_commit_rowset(ms.get(), make_rowset(tid2, 5080 + i, index_id, 4080 + i));
    }
    prepare_and_commit_rowset(ms.get(), make_rowset(tid2, pending_tab, index_id, pending_part));
    {
        brpc::Controller cntl;
        CommitTxnRequest req;
        req.set_cloud_unique_id("test_cloud_unique_id");
        req.set_db_id(db_id);
        req.set_txn_id(tid2);
        req.set_is_2pc(false);
        CommitTxnResponse res;
        ms->commit_txn(&cntl, &req, &res, nullptr);
        EXPECT_EQ(res.status().code(), MetaServiceCode::OK);
    }
}

// ============================================================================
// BUG 10 [P0 - CRASH DCHECK / VISIBLE->ABORTED]: InstanceRecycler::abort_timeout_txn
// reads txn_running_key in Txn 1; lazy commit transitions COMMITTED -> VISIBLE
// and removes txn_running_key; handle_txn_running_kv opens Txn 2, reads
// TXN_STATUS_VISIBLE, hits DCHECK crash in ASAN/DEBUG and overwrites
// VISIBLE -> ABORTED in RELEASE (breaking label exactly-once dedup)!
// ============================================================================
TEST(MetaServiceDstBugReproTest, Crash_DstBug10_AbortTimeoutTxnRegressesVisibleToAborted) {
    auto txn_kv = std::make_shared<HookableTxnKv>();
    ASSERT_EQ(txn_kv->init(), 0);
    auto ms = make_meta_service(txn_kv);

    const int64_t db_id = 1010, table_id = 2090, idx_id = 3090, part_id = 4090, tab_id = 5090;
    create_tablet_helper(ms.get(), db_id, table_id, idx_id, part_id, tab_id);

    auto prev_thresh = config::txn_lazy_commit_rowsets_thresold;
    config::txn_lazy_commit_rowsets_thresold = 0;
    auto sp = SyncPoint::get_instance();
    sp->set_call_back("commit_txn_eventually::txn_lazy_committer_submit",
                      [](auto&& args) { *try_any_cast<bool*>(args.back()) = true; });
    sp->enable_processing();

    int64_t tid = begin_txn_helper(ms.get(), db_id, "bug10_exact_once_label", {table_id}, 60000);
    prepare_and_commit_rowset(ms.get(), make_rowset(tid, tab_id, idx_id, part_id));
    {
        brpc::Controller cntl;
        CommitTxnRequest req;
        req.set_cloud_unique_id("test_cloud_unique_id");
        req.set_db_id(db_id);
        req.set_txn_id(tid);
        req.set_is_2pc(false);
        req.set_enable_txn_lazy_commit(true);
        CommitTxnResponse res;
        ms->commit_txn(&cntl, &req, &res, nullptr);
        ASSERT_EQ(res.status().code(), MetaServiceCode::OK);
    }
    config::txn_lazy_commit_rowsets_thresold = prev_thresh;
    sp->clear_all_call_backs();
    sp->disable_processing();

    // Set running_pb.timeout_time in the past (original prepare timeout elapsed before lazy commit finished).
    {
        std::unique_ptr<Transaction> txn;
        ASSERT_EQ(txn_kv->create_txn(&txn), TxnErrorCode::TXN_OK);
        std::string rk = txn_running_key({mock_instance, db_id, tid});
        std::string rv;
        ASSERT_EQ(txn->get(rk, &rv), TxnErrorCode::TXN_OK);
        TxnRunningPB rpb;
        ASSERT_TRUE(rpb.ParseFromString(rv));
        rpb.set_timeout_time(1);
        txn->put(rk, rpb.SerializeAsString());
        ASSERT_EQ(txn->commit(), TxnErrorCode::TXN_OK);
    }

    InstanceInfoPB inst;
    inst.set_instance_id(mock_instance);
    auto lazy_committer = std::make_shared<TxnLazyCommitter>(txn_kv);
    InstanceRecycler recycler(txn_kv, inst, g_thread_group, lazy_committer);
    ASSERT_EQ(recycler.init(), 0);

    // Deterministic interleaving: Txn 1 in abort_timeout_txn is scan_and_recycle's range scan
    // (which snapshots the expired txn_running_key). Right when handle_txn_running_kv creates
    // Txn 2, the lazy committer completes COMMITTED -> VISIBLE and removes txn_running_key!
    bool advanced = false;
    txn_kv->set_on_create_txn([&](int call_no) {
        if (call_no == 2 && !advanced) {
            advanced = true;
            txn_kv->clear_hooks();
            auto task = lazy_committer->submit(mock_instance, tid);
            auto [c, m] = task->wait();
            ASSERT_EQ(c, MetaServiceCode::OK) << m;
        }
    });

    // In ASAN/DEBUG: crashes at DCHECK(txn_info.status() != TXN_STATUS_VISIBLE) (recycler.cpp:7264).
    // In RELEASE: overwrites TXN_STATUS_VISIBLE -> TXN_STATUS_ABORTED!
    ASSERT_EQ(recycler.abort_timeout_txn(), 0);
    txn_kv->clear_hooks();

    std::unique_ptr<Transaction> txn;
    ASSERT_EQ(txn_kv->create_txn(&txn), TxnErrorCode::TXN_OK);
    std::string iv;
    ASSERT_EQ(txn->get(txn_info_key({mock_instance, db_id, tid}), &iv), TxnErrorCode::TXN_OK);
    TxnInfoPB info;
    ASSERT_TRUE(info.ParseFromString(iv));
    EXPECT_EQ(info.status(), TxnStatusPB::TXN_STATUS_VISIBLE)
            << "BUG 10 REPRODUCED: TXN_STATUS_VISIBLE regressed to "
            << TxnStatusPB_Name(info.status());
}

// ============================================================================
// BUG 11 [P0]: commit_txn_eventually sets defer_deleting_pending_delete_bitmaps=true
// AFTER serializing & putting info_key -> INT64_MAX lock & pending_key leaked
// forever; next urgent load steals lock and deletes T1's visible delete bitmaps!
// ============================================================================
TEST(MetaServiceDstBugReproTest, DstBug11_LazyCommitDeferDeleteBitmapNeverPersistedAndLockSteal) {
    auto txn_kv = std::make_shared<HookableTxnKv>();
    ASSERT_EQ(txn_kv->init(), 0);
    auto ms = make_meta_service(txn_kv);

    auto prev_thresh = config::txn_lazy_commit_rowsets_thresold;
    auto prev_defer = config::txn_lazy_commit_defer_deleting_pending_delete_bitmaps;
    config::txn_lazy_commit_rowsets_thresold = 0;
    config::txn_lazy_commit_defer_deleting_pending_delete_bitmaps = true;
    DORIS_CLOUD_DEFER {
        config::txn_lazy_commit_rowsets_thresold = prev_thresh;
        config::txn_lazy_commit_defer_deleting_pending_delete_bitmaps = prev_defer;
    };

    const int64_t db_id = 1011, table_id = 2100, idx_id = 3100, part_id = 4100, tab_id = 5100;
    create_tablet_helper(ms.get(), db_id, table_id, idx_id, part_id, tab_id, true);

    // T1: MoW lazy commit writes delete bitmap + pending_key, commits via commit_txn_eventually.
    int64_t t1 = begin_txn_helper(ms.get(), db_id, "bug11_t1", {table_id});
    prepare_and_commit_rowset(ms.get(), make_rowset(t1, tab_id, idx_id, part_id));
    acquire_dbm_lock(ms.get(), table_id, t1, -1);
    const std::string t1_target_rs = "rs_deleted_by_t1";
    {
        brpc::Controller cntl;
        UpdateDeleteBitmapRequest req;
        req.set_cloud_unique_id("test_cloud_unique_id");
        req.set_table_id(table_id);
        req.set_tablet_id(tab_id);
        req.set_lock_id(t1);
        req.set_initiator(-1);
        req.set_txn_id(t1);
        req.set_partition_id(part_id);
        req.set_next_visible_version(2);
        req.add_rowset_ids(t1_target_rs);
        req.add_segment_ids(0);
        req.add_versions(2);
        req.add_segment_delete_bitmaps("T1_COMMITTED_DELETE_BITMAP");
        UpdateDeleteBitmapResponse res;
        ms->update_delete_bitmap(&cntl, &req, &res, nullptr);
        ASSERT_EQ(res.status().code(), MetaServiceCode::OK);
    }
    {
        brpc::Controller cntl;
        CommitTxnRequest req;
        req.set_cloud_unique_id("test_cloud_unique_id");
        req.set_db_id(db_id);
        req.set_txn_id(t1);
        req.set_is_2pc(false);
        req.set_enable_txn_lazy_commit(true);
        req.add_mow_table_ids(table_id);
        CommitTxnResponse res;
        ms->commit_txn(&cntl, &req, &res, nullptr);
        ASSERT_EQ(res.status().code(), MetaServiceCode::OK) << res.status().msg();
        ASSERT_TRUE(res.is_lazy_commit());
        ASSERT_FALSE(res.is_lazy_commit_incomplete()); // TxnLazyCommitTask fully finished!
    }

    // INVARIANT 11A: After TxnLazyCommitTask finishes (TXN_STATUS_VISIBLE), lock_key MUST be released!
    {
        std::unique_ptr<Transaction> txn;
        ASSERT_EQ(txn_kv->create_txn(&txn), TxnErrorCode::TXN_OK);
        std::string lval;
        TxnErrorCode err =
                txn->get(meta_delete_bitmap_update_lock_key({mock_instance, table_id, -1}), &lval);
        EXPECT_EQ(err, TxnErrorCode::TXN_KEY_NOT_FOUND)
                << "BUG 11A REPRODUCED: Delete bitmap lock stuck permanently with INT64_MAX "
                   "expiration after lazy commit finished!";
    }

    // Now T2 arrives, retries > 500ms, sets urgent=true -> steals T1's INT64_MAX lock and runs
    // update_delete_bitmap -> remove_pending_delete_bitmap WIPES T1's ALREADY-COMMITTED bitmaps!
    int64_t t2 = begin_txn_helper(ms.get(), db_id, "bug11_t2", {table_id});
    acquire_dbm_lock(ms.get(), table_id, t2, -1, 60, /*urgent=*/true);
    {
        brpc::Controller cntl;
        UpdateDeleteBitmapRequest req;
        req.set_cloud_unique_id("test_cloud_unique_id");
        req.set_table_id(table_id);
        req.set_tablet_id(tab_id);
        req.set_lock_id(t2);
        req.set_initiator(-1);
        req.set_txn_id(t2);
        req.set_partition_id(part_id);
        req.set_next_visible_version(3);
        req.add_rowset_ids("rs_deleted_by_t2");
        req.add_segment_ids(0);
        req.add_versions(3);
        req.add_segment_delete_bitmaps("T2_DELETE_BITMAP");
        UpdateDeleteBitmapResponse res;
        ms->update_delete_bitmap(&cntl, &req, &res, nullptr);
        ASSERT_EQ(res.status().code(), MetaServiceCode::OK);
    }

    // INVARIANT 11B: T1's committed visible delete bitmap at version 2 MUST still exist!
    {
        brpc::Controller cntl;
        GetDeleteBitmapRequest req;
        req.set_cloud_unique_id("test_cloud_unique_id");
        req.set_tablet_id(tab_id);
        req.add_rowset_ids(t1_target_rs);
        req.add_begin_versions(0);
        req.add_end_versions(2);
        GetDeleteBitmapResponse res;
        ms->get_delete_bitmap(&cntl, &req, &res, nullptr);
        ASSERT_EQ(res.status().code(), MetaServiceCode::OK);
        EXPECT_EQ(res.segment_delete_bitmaps_size(), 1)
                << "BUG 11B REPRODUCED: Urgent load T2 stole leaked INT64_MAX lock and DELETED "
                   "T1's already-committed visible delete bitmap!";
    }
}

// ============================================================================
// BUG 12 [P0]: start_schema_change_job preempts prior SC on another BE and
// blinds-overwrites new_tablet_job_key with clear_compaction() without
// releasing SC1's (-2, I1) lock -> SC1 & SC2 hold lock simultaneously -> stale
// SC1 wipes SC2's delete bitmaps before SC2 commits new_tablet PB_RUNNING!
// ============================================================================
TEST(MetaServiceDstBugReproTest, DstBug12_StartSchemaChangeWipesStopTokenLeavingDualMoWLock) {
    auto txn_kv = std::make_shared<HookableTxnKv>();
    ASSERT_EQ(txn_kv->init(), 0);
    auto ms = make_meta_service(txn_kv);

    const int64_t db_id = 1012, table_id = 2110, old_idx = 3110, new_idx = 3111, part_id = 4110;
    const int64_t old_tab = 5110, new_tab = 5111;
    create_tablet_helper(ms.get(), db_id, table_id, old_idx, part_id, old_tab, true,
                         doris::TabletStatePB::PB_RUNNING);
    create_tablet_helper(ms.get(), db_id, table_id, new_idx, part_id, new_tab, true,
                         doris::TabletStatePB::PB_NOTREADY);

    const std::string sc_id = "sc_mow_bug12";
    const int64_t init1 = 10001, init2 = 10002;

    auto start_sc = [&](const std::string& be_initiator) {
        brpc::Controller cntl;
        StartTabletJobRequest req;
        req.set_cloud_unique_id("test_cloud_unique_id");
        auto* job = req.mutable_job();
        job->mutable_idx()->set_table_id(table_id);
        job->mutable_idx()->set_index_id(old_idx);
        job->mutable_idx()->set_partition_id(part_id);
        job->mutable_idx()->set_tablet_id(old_tab);
        auto* sc = job->mutable_schema_change();
        sc->set_id(sc_id);
        sc->set_initiator(be_initiator);
        sc->set_alter_version(1);
        sc->mutable_new_tablet_idx()->set_table_id(table_id);
        sc->mutable_new_tablet_idx()->set_index_id(new_idx);
        sc->mutable_new_tablet_idx()->set_partition_id(part_id);
        sc->mutable_new_tablet_idx()->set_tablet_id(new_tab);
        StartTabletJobResponse res;
        ms->start_tablet_job(&cntl, &req, &res, nullptr);
        ASSERT_EQ(res.status().code(), MetaServiceCode::OK) << res.status().msg();
    };

    auto register_stop_token = [&](const std::string& token_id, const std::string& be_init,
                                   int64_t dbm_init) {
        brpc::Controller cntl;
        StartTabletJobRequest req;
        req.set_cloud_unique_id("test_cloud_unique_id");
        auto* job = req.mutable_job();
        job->mutable_idx()->set_table_id(table_id);
        job->mutable_idx()->set_index_id(new_idx);
        job->mutable_idx()->set_partition_id(part_id);
        job->mutable_idx()->set_tablet_id(new_tab);
        auto* cc = job->add_compaction();
        cc->set_id(token_id);
        cc->set_initiator(be_init);
        cc->set_type(TabletCompactionJobPB::STOP_TOKEN);
        cc->set_base_compaction_cnt(0);
        cc->set_cumulative_compaction_cnt(0);
        cc->set_delete_bitmap_lock_initiator(dbm_init);
        cc->set_lease(::time(nullptr) + 3600);
        cc->set_expiration(::time(nullptr) + 3600);
        StartTabletJobResponse res;
        ms->start_tablet_job(&cntl, &req, &res, nullptr);
        ASSERT_EQ(res.status().code(), MetaServiceCode::OK) << res.status().msg();
    };

    // 1. SC1 on BE1 starts SC, registers STOP_TOKEN(init1), acquires (-2, init1).
    start_sc("be1:9050");
    register_stop_token("stop_tok_1", "be1:9050", init1);
    acquire_dbm_lock(ms.get(), table_id, SCHEMA_CHANGE_DELETE_BITMAP_LOCK_ID, init1);

    // 2. FE reschedules SC2 to BE2 -> preempts SC1 (overwriting new_tablet_job_key with
    //    clear_compaction()!), registers STOP_TOKEN(init2), acquires (-2, init2).
    start_sc("be2:9050");
    register_stop_token("stop_tok_2", "be2:9050", init2);
    acquire_dbm_lock(ms.get(), table_id, SCHEMA_CHANGE_DELETE_BITMAP_LOCK_ID, init2);

    // 3. SC2 writes its valid delete bitmaps to new_tab.
    const std::string sc2_rs = "sc2_valid_rowset";
    {
        brpc::Controller cntl;
        UpdateDeleteBitmapRequest req;
        req.set_cloud_unique_id("test_cloud_unique_id");
        req.set_table_id(table_id);
        req.set_tablet_id(new_tab);
        req.set_lock_id(SCHEMA_CHANGE_DELETE_BITMAP_LOCK_ID);
        req.set_initiator(init2);
        req.add_rowset_ids(sc2_rs);
        req.add_segment_ids(0);
        req.add_versions(2);
        req.add_segment_delete_bitmaps("SC2_VALID_DELETE_BITMAP");
        UpdateDeleteBitmapResponse res;
        ms->update_delete_bitmap(&cntl, &req, &res, nullptr);
        ASSERT_EQ(res.status().code(), MetaServiceCode::OK);
    }

    // 4. Stale SC1 calls update_delete_bitmap(-2, init1): MUST be fenced with LOCK_EXPIRED!
    {
        brpc::Controller cntl;
        UpdateDeleteBitmapRequest req;
        req.set_cloud_unique_id("test_cloud_unique_id");
        req.set_table_id(table_id);
        req.set_tablet_id(new_tab);
        req.set_lock_id(SCHEMA_CHANGE_DELETE_BITMAP_LOCK_ID);
        req.set_initiator(init1);
        req.add_rowset_ids("sc1_stale_rowset");
        req.add_segment_ids(0);
        req.add_versions(2);
        req.add_segment_delete_bitmaps("SC1_STALE_BITMAP");
        UpdateDeleteBitmapResponse res;
        ms->update_delete_bitmap(&cntl, &req, &res, nullptr);
        EXPECT_NE(res.status().code(), MetaServiceCode::OK)
                << "BUG 12 REPRODUCED: Stale SC1 passed check_delete_bitmap_lock after SC2 "
                   "preempted it, wiping SC2's pending delete bitmaps!";
    }

    // Verify SC2's delete bitmap survived.
    {
        brpc::Controller cntl;
        GetDeleteBitmapRequest req;
        req.set_cloud_unique_id("test_cloud_unique_id");
        req.set_tablet_id(new_tab);
        req.add_rowset_ids(sc2_rs);
        req.add_begin_versions(0);
        req.add_end_versions(2);
        GetDeleteBitmapResponse res;
        ms->get_delete_bitmap(&cntl, &req, &res, nullptr);
        ASSERT_EQ(res.status().code(), MetaServiceCode::OK);
        EXPECT_EQ(res.segment_delete_bitmaps_size(), 1)
                << "BUG 12 REPRODUCED: SC2's valid delete bitmap was PERMANENTLY ERASED by stale SC1!";
    }
}

// ============================================================================
// BUG 13 [P0]: In MULTI_VERSION_WRITE_ONLY (mandatory migration stage),
// TxnLazyCommitTask::commit_partition reads non-versioned partition_version_key
// leaving versionstamp == Versionstamp::min(), so convert_tmp_rowsets fails
// 100% with TXN_ID_NOT_FOUND and permanently wedges every touched partition!
// ============================================================================
TEST(MetaServiceDstBugReproTest, DstBug13_LazyCommitFailsPermanentlyInMultiVersionWriteOnly) {
    auto txn_kv = std::make_shared<HookableTxnKv>();
    ASSERT_EQ(txn_kv->init(), 0);
    std::shared_ptr<ResourceManager> rm;
    auto ms = make_meta_service(txn_kv, /*use_mock_rm=*/true, &rm);

    InstanceInfoPB inst;
    inst.set_instance_id(mock_instance);
    inst.set_multi_version_status(MULTI_VERSION_WRITE_ONLY);
    put_instance_and_refresh(txn_kv.get(), rm.get(), inst);
    ASSERT_TRUE(rm->is_version_write_enabled(mock_instance));
    ASSERT_FALSE(rm->is_version_read_enabled(mock_instance));

    auto prev_thresh = config::txn_lazy_commit_rowsets_thresold;
    config::txn_lazy_commit_rowsets_thresold = 0;
    DORIS_CLOUD_DEFER { config::txn_lazy_commit_rowsets_thresold = prev_thresh; };

    const int64_t db_id = 1013, table_id = 2120, idx_id = 3120, part_id = 4120, tab_id = 5120;
    create_tablet_helper(ms.get(), db_id, table_id, idx_id, part_id, tab_id);

    // 1. Lazy commit txn 1 in MULTI_VERSION_WRITE_ONLY.
    int64_t t1 = begin_txn_helper(ms.get(), db_id, "bug13_t1", {table_id});
    prepare_and_commit_rowset(ms.get(), make_rowset(t1, tab_id, idx_id, part_id));
    {
        brpc::Controller cntl;
        CommitTxnRequest req;
        req.set_cloud_unique_id("test_cloud_unique_id");
        req.set_db_id(db_id);
        req.set_txn_id(t1);
        req.set_is_2pc(false);
        req.set_enable_txn_lazy_commit(true);
        CommitTxnResponse res;
        ms->commit_txn(&cntl, &req, &res, nullptr);
        ASSERT_EQ(res.status().code(), MetaServiceCode::OK);
        EXPECT_FALSE(res.is_lazy_commit_incomplete())
                << "BUG 13 REPRODUCED: Lazy commit failed during MULTI_VERSION_WRITE_ONLY!";
    }

    // 2. Subsequent write txn 2 on the same partition tries to advance t1 -> permanently wedged!
    int64_t t2 = begin_txn_helper(ms.get(), db_id, "bug13_t2", {table_id});
    prepare_and_commit_rowset(ms.get(), make_rowset(t2, tab_id, idx_id, part_id));
    {
        brpc::Controller cntl;
        CommitTxnRequest req;
        req.set_cloud_unique_id("test_cloud_unique_id");
        req.set_db_id(db_id);
        req.set_txn_id(t2);
        req.set_is_2pc(false);
        req.set_enable_txn_lazy_commit(false);
        CommitTxnResponse res;
        ms->commit_txn(&cntl, &req, &res, nullptr);
        EXPECT_EQ(res.status().code(), MetaServiceCode::OK)
                << "BUG 13 REPRODUCED: Partition permanently wedged in MULTI_VERSION_WRITE_ONLY: "
                << res.status().code() << " / " << res.status().msg();
    }
}

// ============================================================================
// BUG 14 [P0/P1 - CRASH LOG_FATAL]: Two concurrent commit_partition RPCs on a
// newly created table both snapshot-read missing versioned::table_version_key
// -> both write min_timestamp = UINT64_MAX -> recycle_operation_logs crashes
// permanently on LOG_FATAL("table version is less than min read versionstamp")!
// ============================================================================
TEST(MetaServiceDstBugReproTest, Crash_DstBug14_ConcurrentCommitPartitionMissingTableVersionLogFatal) {
    auto txn_kv = std::make_shared<HookableTxnKv>();
    ASSERT_EQ(txn_kv->init(), 0);
    std::shared_ptr<ResourceManager> rm;
    auto ms = make_meta_service(txn_kv, /*use_mock_rm=*/true, &rm);

    InstanceInfoPB inst;
    inst.set_instance_id(mock_instance);
    inst.set_status(InstanceInfoPB::NORMAL);
    inst.set_multi_version_status(MULTI_VERSION_READ_WRITE);
    put_instance_and_refresh(txn_kv.get(), rm.get(), inst);

    const int64_t db_id = 1014, table_id = 2130, idx_id = 3130, p1 = 4131, p2 = 4132;
    for (int64_t pid : {p1, p2}) {
        brpc::Controller cntl;
        PartitionRequest req;
        req.set_cloud_unique_id("test_cloud_unique_id");
        req.set_db_id(db_id);
        req.set_table_id(table_id);
        req.add_index_ids(idx_id);
        req.add_partition_ids(pid);
        req.set_expiration(::time(nullptr) + 3600);
        PartitionResponse res;
        ms->prepare_partition(&cntl, &req, &res, nullptr);
        ASSERT_EQ(res.status().code(), MetaServiceCode::OK);
    }

    // Interleave commit_partition(p2) right before commit_partition(p1) commits, AFTER p1 already
    // snapshot-read missing versioned::table_version_key (min_read_version == UINT64_MAX).
    // Because snapshot=true adds NO read conflict on table_version_key, BOTH commit with
    // min_timestamp = UINT64_MAX!
    bool ran_p2 = false;
    txn_kv->set_on_before_commit([&](int) {
        if (ran_p2) return;
        ran_p2 = true;
        brpc::Controller c;
        PartitionRequest r;
        r.set_cloud_unique_id("test_cloud_unique_id");
        r.set_db_id(db_id);
        r.set_table_id(table_id);
        r.add_index_ids(idx_id);
        r.add_partition_ids(p2);
        r.set_need_update_table_version(true);
        PartitionResponse resp;
        ms->commit_partition(&c, &r, &resp, nullptr);
        ASSERT_EQ(resp.status().code(), MetaServiceCode::OK) << resp.status().msg();
    });
    {
        brpc::Controller cntl;
        PartitionRequest req;
        req.set_cloud_unique_id("test_cloud_unique_id");
        req.set_db_id(db_id);
        req.set_table_id(table_id);
        req.add_index_ids(idx_id);
        req.add_partition_ids(p1);
        req.set_need_update_table_version(true);
        PartitionResponse res;
        ms->commit_partition(&cntl, &req, &res, nullptr);
        txn_kv->clear_hooks();
        ASSERT_EQ(res.status().code(), MetaServiceCode::OK) << res.status().msg();
    }

    // Now Recycler runs recycle_operation_logs() -> crashes with LOG_FATAL permanently!
    InstanceRecycler recycler(txn_kv, inst, g_thread_group,
                              std::make_shared<TxnLazyCommitter>(txn_kv));
    ASSERT_EQ(recycler.init(), 0);
    EXPECT_EQ(recycler.recycle_operation_logs(), 0);
}

// ============================================================================
// BUG 15 [P1]: process_schema_change_job early return for alter_version < 2
// (empty table/partition Rollup/MV) never clears schema_change from base
// tablet's job_key -> permanently deadlocks all BASE & FULL compaction!
// ============================================================================
TEST(MetaServiceDstBugReproTest, DstBug15_SchemaChangeAlterVersionLt2DeadlocksBaseCompaction) {
    auto txn_kv = std::make_shared<HookableTxnKv>();
    ASSERT_EQ(txn_kv->init(), 0);
    auto ms = make_meta_service(txn_kv);

    const int64_t db_id = 1015, table_id = 2140, old_idx = 3140, new_idx = 3141, part_id = 4140;
    const int64_t old_tab = 5140, new_tab = 5141;
    create_tablet_helper(ms.get(), db_id, table_id, old_idx, part_id, old_tab, false,
                         doris::TabletStatePB::PB_RUNNING);
    create_tablet_helper(ms.get(), db_id, table_id, new_idx, part_id, new_tab, false,
                         doris::TabletStatePB::PB_NOTREADY);

    // 1. Start & commit SC/Rollup on empty partition (alter_version = 1).
    {
        brpc::Controller cntl;
        StartTabletJobRequest req;
        req.set_cloud_unique_id("test_cloud_unique_id");
        auto* job = req.mutable_job();
        job->mutable_idx()->set_table_id(table_id);
        job->mutable_idx()->set_index_id(old_idx);
        job->mutable_idx()->set_partition_id(part_id);
        job->mutable_idx()->set_tablet_id(old_tab);
        auto* sc = job->mutable_schema_change();
        sc->set_id("rollup_empty_bug15");
        sc->set_initiator("be1:9050");
        sc->set_alter_version(1);
        sc->mutable_new_tablet_idx()->set_table_id(table_id);
        sc->mutable_new_tablet_idx()->set_index_id(new_idx);
        sc->mutable_new_tablet_idx()->set_partition_id(part_id);
        sc->mutable_new_tablet_idx()->set_tablet_id(new_tab);
        StartTabletJobResponse res;
        ms->start_tablet_job(&cntl, &req, &res, nullptr);
        ASSERT_EQ(res.status().code(), MetaServiceCode::OK);
    }
    {
        brpc::Controller cntl;
        FinishTabletJobRequest req;
        req.set_cloud_unique_id("test_cloud_unique_id");
        req.set_action(FinishTabletJobRequest::COMMIT);
        auto* job = req.mutable_job();
        job->mutable_idx()->set_table_id(table_id);
        job->mutable_idx()->set_index_id(old_idx);
        job->mutable_idx()->set_partition_id(part_id);
        job->mutable_idx()->set_tablet_id(old_tab);
        auto* sc = job->mutable_schema_change();
        sc->set_id("rollup_empty_bug15");
        sc->set_initiator("be1:9050");
        sc->set_alter_version(1);
        sc->set_output_cumulative_point(2);
        sc->mutable_new_tablet_idx()->set_table_id(table_id);
        sc->mutable_new_tablet_idx()->set_index_id(new_idx);
        sc->mutable_new_tablet_idx()->set_partition_id(part_id);
        sc->mutable_new_tablet_idx()->set_tablet_id(new_tab);
        FinishTabletJobResponse res;
        ms->finish_tablet_job(&cntl, &req, &res, nullptr);
        ASSERT_EQ(res.status().code(), MetaServiceCode::OK) << res.status().msg();
    }

    // 2. Subsequent BASE compaction [0, 5] on live base tablet MUST succeed (SC already finished!).
    {
        brpc::Controller cntl;
        StartTabletJobRequest req;
        req.set_cloud_unique_id("test_cloud_unique_id");
        auto* job = req.mutable_job();
        job->mutable_idx()->set_table_id(table_id);
        job->mutable_idx()->set_index_id(old_idx);
        job->mutable_idx()->set_partition_id(part_id);
        job->mutable_idx()->set_tablet_id(old_tab);
        auto* bc = job->add_compaction();
        bc->set_id("base_compact_after_rollup");
        bc->set_initiator("be1:9050");
        bc->set_type(TabletCompactionJobPB::BASE);
        bc->set_base_compaction_cnt(0);
        bc->set_cumulative_compaction_cnt(0);
        bc->add_input_versions(0);
        bc->add_input_versions(5);
        bc->set_lease(::time(nullptr) + 3600);
        bc->set_expiration(::time(nullptr) + 3600);
        StartTabletJobResponse res;
        ms->start_tablet_job(&cntl, &req, &res, nullptr);
        EXPECT_EQ(res.status().code(), MetaServiceCode::OK)
                << "BUG 15 REPRODUCED: Base compaction permanently deadlocked on live base tablet "
                   "after empty Rollup/SC finished: "
                << res.status().code() << " / " << res.status().msg();
    }
}

// ============================================================================
// BUG 16 [P1]: (A) process_compaction_job commits mutated stats_key on
// too_few_rowsets error (need_commit=true); (B) snapshot_get_tablet_stats=true
// races with fix_versioned_tablet_stats_internal with zero FDB conflict,
// permanently losing all accumulated load stats!
// ============================================================================
TEST(MetaServiceDstBugReproTest, DstBug16_CompactionTooFewRowsetsAndSnapshotStatsCorruption) {
    auto txn_kv = std::make_shared<HookableTxnKv>();
    ASSERT_EQ(txn_kv->init(), 0);
    auto ms = make_meta_service(txn_kv);

    const int64_t db_id = 1016, table_id = 2150, idx_id = 3150, part_id = 4150;
    const int64_t tab_a = 5150, tab_b = 5151;
    create_tablet_helper(ms.get(), db_id, table_id, idx_id, part_id, tab_a);
    create_tablet_helper(ms.get(), db_id, table_id, idx_id, part_id, tab_b);

    // Part A: Failed compaction (too_few_rowsets) still commits incremented cc_cnt & mutated stats!
    {
        brpc::Controller cntl;
        StartTabletJobRequest req;
        req.set_cloud_unique_id("test_cloud_unique_id");
        auto* job = req.mutable_job();
        job->mutable_idx()->set_table_id(table_id);
        job->mutable_idx()->set_index_id(idx_id);
        job->mutable_idx()->set_partition_id(part_id);
        job->mutable_idx()->set_tablet_id(tab_a);
        auto* cc = job->add_compaction();
        cc->set_id("cc_fail_bug16a");
        cc->set_initiator("be1:9050");
        cc->set_type(TabletCompactionJobPB::CUMULATIVE);
        cc->set_base_compaction_cnt(0);
        cc->set_cumulative_compaction_cnt(0);
        cc->add_input_versions(6);
        cc->add_input_versions(9);
        cc->set_lease(::time(nullptr) + 3600);
        cc->set_expiration(::time(nullptr) + 3600);
        StartTabletJobResponse res;
        ms->start_tablet_job(&cntl, &req, &res, nullptr);
        ASSERT_EQ(res.status().code(), MetaServiceCode::OK);
    }
    {
        brpc::Controller cntl;
        FinishTabletJobRequest req;
        req.set_cloud_unique_id("test_cloud_unique_id");
        req.set_action(FinishTabletJobRequest::COMMIT);
        auto* job = req.mutable_job();
        job->mutable_idx()->set_table_id(table_id);
        job->mutable_idx()->set_index_id(idx_id);
        job->mutable_idx()->set_partition_id(part_id);
        job->mutable_idx()->set_tablet_id(tab_a);
        auto* cc = job->add_compaction();
        cc->set_id("cc_fail_bug16a");
        cc->set_initiator("be1:9050");
        cc->set_type(TabletCompactionJobPB::CUMULATIVE);
        cc->add_input_versions(6);
        cc->add_input_versions(9);
        cc->add_output_versions(9);
        cc->add_output_rowset_ids("dummy_rs");
        cc->add_txn_id(99999);
        cc->set_num_input_rowsets(4);
        cc->set_num_input_rows(40);
        cc->set_num_input_segments(4);
        cc->set_size_input_rowsets(400);
        cc->set_segment_size_input_rowsets(400);
        cc->set_num_output_rowsets(4); // keep num_rowsets >= 1 to avoid DCHECK crash
        cc->set_num_output_rows(40);
        cc->set_num_output_segments(4);
        cc->set_size_output_rowsets(400);
        cc->set_segment_size_output_rowsets(400);
        cc->set_output_cumulative_point(10);
        FinishTabletJobResponse res;
        ms->finish_tablet_job(&cntl, &req, &res, nullptr);
        ASSERT_EQ(res.status().code(), MetaServiceCode::UNDEFINED_ERR);
    }
    {
        brpc::Controller cntl;
        GetTabletStatsRequest req;
        req.set_cloud_unique_id("test_cloud_unique_id");
        auto* idx = req.add_tablet_idx();
        idx->set_table_id(table_id);
        idx->set_index_id(idx_id);
        idx->set_partition_id(part_id);
        idx->set_tablet_id(tab_a);
        GetTabletStatsResponse res;
        ms->get_tablet_stats(&cntl, &req, &res, nullptr);
        ASSERT_EQ(res.status().code(), MetaServiceCode::OK);
        EXPECT_EQ(res.tablet_stats(0).cumulative_compaction_cnt(), 0)
                << "BUG 16A REPRODUCED: Failed compaction (UNDEFINED_ERR too_few_rowsets) still "
                   "committed cumulative_compaction_cnt="
                << res.tablet_stats(0).cumulative_compaction_cnt()
                << " and cumulative_point=" << res.tablet_stats(0).cumulative_point() << "!";
    }

    // Part B: snapshot_get_tablet_stats=true vs fix_versioned_tablet_stats_internal.
    // Load 5 rowsets (v2..v6, each 10 rows / 100 bytes -> split stats = +50 rows, +500 bytes, +5 rowsets).
    for (int v = 2; v <= 6; ++v) {
        int64_t tid = begin_txn_helper(ms.get(), db_id, fmt::format("bug16b_v{}", v), {table_id});
        prepare_and_commit_rowset(ms.get(), make_rowset(tid, tab_b, idx_id, part_id, 0, 0, 10, 100, 1));
        brpc::Controller cntl;
        CommitTxnRequest req;
        req.set_cloud_unique_id("test_cloud_unique_id");
        req.set_db_id(db_id);
        req.set_txn_id(tid);
        req.set_is_2pc(false);
        CommitTxnResponse res;
        ms->commit_txn(&cntl, &req, &res, nullptr);
        ASSERT_EQ(res.status().code(), MetaServiceCode::OK);
    }
    // Start cumu compaction [2, 3] on tab_b.
    const std::string cc_id = "cc_snap_bug16b";
    int64_t cc_tid = 91601;
    {
        brpc::Controller cntl;
        StartTabletJobRequest req;
        req.set_cloud_unique_id("test_cloud_unique_id");
        auto* job = req.mutable_job();
        job->mutable_idx()->set_table_id(table_id);
        job->mutable_idx()->set_index_id(idx_id);
        job->mutable_idx()->set_partition_id(part_id);
        job->mutable_idx()->set_tablet_id(tab_b);
        auto* cc = job->add_compaction();
        cc->set_id(cc_id);
        cc->set_initiator("be1:9050");
        cc->set_type(TabletCompactionJobPB::CUMULATIVE);
        cc->set_base_compaction_cnt(0);
        cc->set_cumulative_compaction_cnt(0);
        cc->add_input_versions(2);
        cc->add_input_versions(3);
        cc->set_lease(::time(nullptr) + 3600);
        cc->set_expiration(::time(nullptr) + 3600);
        StartTabletJobResponse res;
        ms->start_tablet_job(&cntl, &req, &res, nullptr);
        ASSERT_EQ(res.status().code(), MetaServiceCode::OK);
    }
    auto out_rs = make_rowset(cc_tid, tab_b, idx_id, part_id, 2, 3, 20, 200, 1);
    prepare_and_commit_rowset(ms.get(), out_rs);

    // Interleave fix_versioned_tablet_stats_internal right before compaction's txn commits!
    // fix_versioned_tablet_stats_internal merges split stats into stats_key and deletes all 6 split keys.
    // Because compaction read stats_key & split keys with snapshot=true, compaction commits with
    // ZERO FDB conflict and overwrites stats_key with pre-merge values (losing all 50 rows & 500 bytes)!
    bool ran_fix = false;
    txn_kv->set_on_before_commit([&](int) {
        if (ran_fix) return;
        ran_fix = true;
        doris::cloud::TabletIndexPB tidx;
        tidx.set_db_id(db_id);
        tidx.set_table_id(table_id);
        tidx.set_index_id(idx_id);
        tidx.set_partition_id(part_id);
        tidx.set_tablet_id(tab_b);
        auto [fc, fm] = fix_versioned_tablet_stats_internal(
                txn_kv.get(), mock_instance, tidx, false, false, ms->resource_mgr().get());
        ASSERT_EQ(fc, MetaServiceCode::OK) << fm;
    });
    {
        brpc::Controller cntl;
        FinishTabletJobRequest req;
        req.set_cloud_unique_id("test_cloud_unique_id");
        req.set_action(FinishTabletJobRequest::COMMIT);
        auto* job = req.mutable_job();
        job->mutable_idx()->set_table_id(table_id);
        job->mutable_idx()->set_index_id(idx_id);
        job->mutable_idx()->set_partition_id(part_id);
        job->mutable_idx()->set_tablet_id(tab_b);
        auto* cc = job->add_compaction();
        cc->set_id(cc_id);
        cc->set_initiator("be1:9050");
        cc->set_type(TabletCompactionJobPB::CUMULATIVE);
        cc->add_input_versions(2);
        cc->add_input_versions(3);
        cc->add_output_versions(3);
        cc->add_output_rowset_ids(out_rs.rowset_id_v2());
        cc->add_txn_id(cc_tid);
        cc->set_num_input_rowsets(2);
        cc->set_num_input_rows(20);
        cc->set_num_input_segments(2);
        cc->set_size_input_rowsets(200);
        cc->set_segment_size_input_rowsets(200);
        cc->set_num_output_rowsets(1);
        cc->set_num_output_rows(20);
        cc->set_num_output_segments(1);
        cc->set_size_output_rowsets(200);
        cc->set_segment_size_output_rowsets(200);
        cc->set_output_cumulative_point(4);
        FinishTabletJobResponse res;
        ms->finish_tablet_job(&cntl, &req, &res, nullptr);
        txn_kv->clear_hooks();
        ASSERT_EQ(res.status().code(), MetaServiceCode::OK) << res.status().msg();
    }
    {
        brpc::Controller cntl;
        GetTabletStatsRequest req;
        req.set_cloud_unique_id("test_cloud_unique_id");
        auto* idx = req.add_tablet_idx();
        idx->set_table_id(table_id);
        idx->set_index_id(idx_id);
        idx->set_partition_id(part_id);
        idx->set_tablet_id(tab_b);
        GetTabletStatsResponse res;
        ms->get_tablet_stats(&cntl, &req, &res, nullptr);
        ASSERT_EQ(res.status().code(), MetaServiceCode::OK);
        // INVARIANT: Total rows MUST remain 50 (500 bytes, 5 rowsets: [0-1], [2-3], [4], [5], [6]).
        EXPECT_EQ(res.tablet_stats(0).num_rows(), 50)
                << "BUG 16B REPRODUCED: snapshot_get_tablet_stats=true raced with "
                   "fix_versioned_tablet_stats_internal (zero FDB conflict), corrupting num_rows="
                << res.tablet_stats(0).num_rows()
                << ", data_size=" << res.tablet_stats(0).data_size()
                << ", num_rowsets=" << res.tablet_stats(0).num_rowsets() << "!";
    }
}

// ============================================================================
// BUG 17 [P1]: (A) 2PC TXN_STATUS_PRECOMMITTED commit_txn_immediately checks
// prepare_time + timeout_ms instead of precommit_time + precommit_timeout_ms;
// (B) begin_sub_txn missing `return` on sub_txn_num mismatch mutates FDB while
// returning UNDEFINED_ERR!
// ============================================================================
TEST(MetaServiceDstBugReproTest, DstBug17_TwoPhasePrecommitTimeoutAndBeginSubTxnNonIdempotent) {
    auto txn_kv = std::make_shared<HookableTxnKv>();
    ASSERT_EQ(txn_kv->init(), 0);
    auto ms = make_meta_service(txn_kv);

    const int64_t db_id = 1017, table_id = 2160, idx_id = 3160, part_id = 4160, tab_id = 5160;
    create_tablet_helper(ms.get(), db_id, table_id, idx_id, part_id, tab_id);

    // Part A: 2PC txn with timeout_ms=1000, precommit_timeout_ms=3600000 (1 hour).
    int64_t t2pc = begin_txn_helper(ms.get(), db_id, "bug17_2pc", {table_id}, 1000, 3600000);
    prepare_and_commit_rowset(ms.get(), make_rowset(t2pc, tab_id, idx_id, part_id));
    {
        brpc::Controller cntl;
        PrecommitTxnRequest req;
        req.set_cloud_unique_id("test_cloud_unique_id");
        req.set_db_id(db_id);
        req.set_txn_id(t2pc);
        PrecommitTxnResponse res;
        ms->precommit_txn(&cntl, &req, &res, nullptr);
        ASSERT_EQ(res.status().code(), MetaServiceCode::OK) << res.status().msg();
    }
    // Deterministically set prepare_time 5s before precommit_time (so prepare_time + 1s < now,
    // while precommit_time + 3600s >> now — zero sleep!).
    {
        std::unique_ptr<Transaction> txn;
        ASSERT_EQ(txn_kv->create_txn(&txn), TxnErrorCode::TXN_OK);
        std::string ik = txn_info_key({mock_instance, db_id, t2pc});
        std::string iv;
        ASSERT_EQ(txn->get(ik, &iv), TxnErrorCode::TXN_OK);
        TxnInfoPB info;
        ASSERT_TRUE(info.ParseFromString(iv));
        info.set_prepare_time(info.precommit_time() - 5000);
        txn->put(ik, info.SerializeAsString());
        ASSERT_EQ(txn->commit(), TxnErrorCode::TXN_OK);
    }
    // INVARIANT: A PRECOMMITTED 2PC txn well within precommit_timeout_ms MUST commit successfully!
    {
        brpc::Controller cntl;
        CommitTxnRequest req;
        req.set_cloud_unique_id("test_cloud_unique_id");
        req.set_db_id(db_id);
        req.set_txn_id(t2pc);
        req.set_is_2pc(true);
        CommitTxnResponse res;
        ms->commit_txn(&cntl, &req, &res, nullptr);
        EXPECT_EQ(res.status().code(), MetaServiceCode::OK)
                << "BUG 17A REPRODUCED: 2PC PRECOMMITTED txn rejected despite being within "
                   "precommit_timeout_ms: "
                << res.status().code() << " / " << res.status().msg();
    }

    // Part B: Retry of begin_sub_txn (e.g. after KV_TXN_MAYBE_COMMITTED or RPC timeout) hits
    // sub_txn_num mismatch -> returns UNDEFINED_ERR YET STILL commits a duplicate sub_txn_id!
    int64_t tsub = begin_txn_helper(ms.get(), db_id, "bug17_sub", {table_id});
    auto call_begin_sub = [&]() {
        brpc::Controller cntl;
        BeginSubTxnRequest req;
        req.set_cloud_unique_id("test_cloud_unique_id");
        req.set_txn_id(tsub);
        req.set_sub_txn_num(0);
        req.set_db_id(db_id);
        req.set_label("bug17_sub_retry");
        req.add_table_ids(table_id);
        BeginSubTxnResponse res;
        ms->begin_sub_txn(&cntl, &req, &res, nullptr);
        return res;
    };
    auto r1 = call_begin_sub();
    ASSERT_EQ(r1.status().code(), MetaServiceCode::OK);
    auto r2 = call_begin_sub(); // duplicate retry with same sub_txn_num=0
    ASSERT_EQ(r2.status().code(), MetaServiceCode::UNDEFINED_ERR);
    // INVARIANT: An RPC returning UNDEFINED_ERR MUST NOT mutate persisted txn_info!
    {
        std::unique_ptr<Transaction> txn;
        ASSERT_EQ(txn_kv->create_txn(&txn), TxnErrorCode::TXN_OK);
        std::string iv;
        ASSERT_EQ(txn->get(txn_info_key({mock_instance, db_id, tsub}), &iv), TxnErrorCode::TXN_OK);
        TxnInfoPB info;
        ASSERT_TRUE(info.ParseFromString(iv));
        EXPECT_EQ(info.sub_txn_ids_size(), 1)
                << "BUG 17B REPRODUCED: begin_sub_txn returned UNDEFINED_ERR yet still persisted "
                   "duplicate sub_txn_id (sub_txn_ids_size="
                << info.sub_txn_ids_size() << ")!";
    }
}

// ============================================================================
// BUG 18 [P1]: ResourceManager::init() drops instance_source_snapshot_info_ &
// ignores has_successor_instance_id(), AND out-of-order refresh_instance()
// permanently overwrites newer cache state with stale FDB snapshot!
// ============================================================================
TEST(MetaServiceDstBugReproTest, DstBug18_ResourceManagerInitAndOutOfOrderRefreshCacheCorruption) {
    auto txn_kv = std::make_shared<HookableTxnKv>();
    ASSERT_EQ(txn_kv->init(), 0);

    // Part A: ResourceManager::init() on restart omits instance_source_snapshot_info_ and
    // inserts clusters of an instance that already has successor_instance_id!
    const std::string pred_id = "inst_z_predecessor";
    const std::string succ_id = "inst_a_successor";
    const std::string clone_id = "inst_clone_b";
    {
        std::unique_ptr<Transaction> txn;
        ASSERT_EQ(txn_kv->create_txn(&txn), TxnErrorCode::TXN_OK);

        InstanceInfoPB pred;
        pred.set_instance_id(pred_id);
        pred.set_successor_instance_id(succ_id);
        auto* c1 = pred.add_clusters();
        c1->set_cluster_id("cid1");
        c1->set_cluster_name("cname1");
        c1->set_type(ClusterPB::COMPUTE);
        c1->add_nodes()->set_cloud_unique_id("1:shared_cuid:node1");
        txn->put(instance_key(pred_id), pred.SerializeAsString());

        InstanceInfoPB succ;
        succ.set_instance_id(succ_id);
        succ.set_original_instance_id(pred_id);
        succ.set_predecessor_instance_id(pred_id);
        auto* c2 = succ.add_clusters();
        c2->set_cluster_id("cid1");
        c2->set_cluster_name("cname1");
        c2->set_type(ClusterPB::COMPUTE);
        c2->add_nodes()->set_cloud_unique_id("1:shared_cuid:node1");
        txn->put(instance_key(succ_id), succ.SerializeAsString());

        InstanceInfoPB clone;
        clone.set_instance_id(clone_id);
        clone.set_source_instance_id(succ_id);
        clone.set_source_snapshot_id("00000000000000000100");
        clone.set_snapshot_compact_status(SnapshotCompactStatus::SNAPSHOT_COMPACT_DOING);
        txn->put(instance_key(clone_id), clone.SerializeAsString());

        ASSERT_EQ(txn->commit(), TxnErrorCode::TXN_OK);
    }

    auto rm = std::make_shared<ResourceManager>(txn_kv);
    ASSERT_EQ(rm->init(), 0);

    std::string out_src;
    Versionstamp out_vs;
    EXPECT_TRUE(rm->get_source_snapshot_info(clone_id, &out_src, &out_vs))
            << "BUG 18A REPRODUCED: ResourceManager::init() left instance_source_snapshot_info_ "
               "empty on restart!";

    std::vector<NodeInfo> nodes;
    ASSERT_EQ(rm->get_node("1:shared_cuid:node1", &nodes), "");
    EXPECT_EQ(nodes.size(), 1) << "BUG 18A REPRODUCED: ResourceManager::init() inserted rolled-back "
                                  "predecessor's cluster into node_info_ (nodes.size()="
                               << nodes.size() << ", last wins=" << nodes.back().instance_id << ")!";

    // Part B: Out-of-order refresh_instance() permanently regresses cache from v2 back to v1!
    const std::string inst_id = "inst_bug18_race";
    InstanceInfoPB v1;
    v1.set_instance_id(inst_id);
    v1.set_multi_version_status(MULTI_VERSION_WRITE_ONLY);
    put_instance_and_refresh(txn_kv.get(), rm.get(), v1);

    // Thread/Call 1 calls refresh_instance(inst_id), reads v1 (MULTI_VERSION_WRITE_ONLY), and
    // before writing into mtx_-protected cache, Call 2 commits v2 (MULTI_VERSION_READ_WRITE)
    // and refreshes v2 into cache!
    bool upgraded = false;
    txn_kv->set_on_after_get([&](std::string_view key, TxnErrorCode err) {
        if (!upgraded && err == TxnErrorCode::TXN_OK && key == instance_key(inst_id)) {
            upgraded = true;
            InstanceInfoPB v2 = v1;
            v2.set_multi_version_status(MULTI_VERSION_READ_WRITE);
            put_instance_and_refresh(txn_kv.get(), rm.get(), v2);
            ASSERT_TRUE(rm->is_version_read_enabled(inst_id));
        }
    });
    auto [rc, rmsg] = rm->refresh_instance(inst_id);
    txn_kv->clear_hooks();
    ASSERT_EQ(rc, MetaServiceCode::OK) << rmsg;
    // INVARIANT: Cache MUST stay at newer FDB state v2 (MULTI_VERSION_READ_WRITE)!
    EXPECT_TRUE(rm->is_version_read_enabled(inst_id))
            << "BUG 18B REPRODUCED: Out-of-order refresh_instance permanently regressed "
               "ResourceManager cache from MULTI_VERSION_READ_WRITE back to MULTI_VERSION_WRITE_ONLY!";
}

// ============================================================================
// BUG 19 [P1]: (A) commit_partition_internal calls partition_exists() checking
// ONLY request->partition_ids(0), falsely returning OK for a recycled partition;
// (B) SnapshotChainCompactor leaves ip_port_ == "" breaking lease fencing!
// ============================================================================
TEST(MetaServiceDstBugReproTest, DstBug19_CommitPartitionChecksFirstOnlyAndEmptyLeaseOwner) {
    auto txn_kv = std::make_shared<HookableTxnKv>();
    ASSERT_EQ(txn_kv->init(), 0);
    auto ms = make_meta_service(txn_kv);

    const int64_t db_id = 1019, table_id = 2180, idx_id = 3180, p0 = 4180, p1 = 4181;
    // p0 already committed (tablet exists); p1's recycle_partition_key was recycled (no tablets!).
    create_tablet_helper(ms.get(), db_id, table_id, idx_id, p0, 5180);

    // Retry of commit_partition([p0, p1]) after batch 1 committed p0 and recycler deleted p1:
    // INVARIANT: MUST return INVALID_ARGUMENT ("partition has been recycled"), NOT OK!
    {
        brpc::Controller cntl;
        PartitionRequest req;
        req.set_cloud_unique_id("test_cloud_unique_id");
        req.set_db_id(db_id);
        req.set_table_id(table_id);
        req.add_index_ids(idx_id);
        req.add_partition_ids(p0);
        req.add_partition_ids(p1);
        PartitionResponse res;
        ms->commit_partition(&cntl, &req, &res, nullptr);
        EXPECT_NE(res.status().code(), MetaServiceCode::OK)
                << "BUG 19A REPRODUCED: commit_partition returned OK for recycled/deleted "
                   "partition p1 because partition_exists() only checked partition_ids(0)!";
    }

    // Part B: SnapshotChainCompactor::ip_port_ is "" -> Node 2 takes over expired lease, then
    // stale Node 1 calls lease_instance_recycle_job(..., ip_port="") -> returns 0 instead of 1!
    const std::string inst_id = "inst_bug19_lease";
    std::string job_key = job_snapshot_chain_compactor_key(inst_id);
    // Node 1 acquires lease with empty ip_port_ (as SnapshotChainCompactor does at line 35, 104).
    ASSERT_EQ(prepare_instance_recycle_job(txn_kv.get(), job_key, inst_id, "", 1), 0);
    // Simulate lease expiration by setting expiration_time_ms = 1 (zero sleep).
    {
        std::unique_ptr<Transaction> txn;
        ASSERT_EQ(txn_kv->create_txn(&txn), TxnErrorCode::TXN_OK);
        std::string val;
        ASSERT_EQ(txn->get(job_key, &val), TxnErrorCode::TXN_OK);
        JobRecyclePB pb;
        ASSERT_TRUE(pb.ParseFromString(val));
        pb.set_expiration_time_ms(1);
        txn->put(job_key, pb.SerializeAsString());
        ASSERT_EQ(txn->commit(), TxnErrorCode::TXN_OK);
    }
    // Node 2 (also ip_port_ == "") takes over the expired lease.
    ASSERT_EQ(prepare_instance_recycle_job(txn_kv.get(), job_key, inst_id, "", 60000), 0);
    // Stale Node 1 attempts to renew lease: INVARIANT requires return == 1 (fenced/stop)!
    int lease_ret = lease_instance_recycle_job(txn_kv.get(), job_key, inst_id, "");
    EXPECT_EQ(lease_ret, 1)
            << "BUG 19B REPRODUCED: lease_instance_recycle_job returned " << lease_ret
            << " instead of 1 (fenced) because SnapshotChainCompactor/Migrator leave ip_port_=\"\"!";
}

// ============================================================================
// BUG 20 [P1 - CRASH SIGSEGV]: get_rowset calls txn.reset() before checking
// mutable config::wait_txn_lazy_commit_during_reads -> when set to false, falls
// through to internal_get_tablet_stats(..., nullptr, ...) -> immediate SIGSEGV!
// ============================================================================
TEST(MetaServiceDstBugReproTest, Crash_DstBug20_GetRowsetNullTxnDerefWhenWaitLazyCommitDisabled) {
    auto txn_kv = std::make_shared<HookableTxnKv>();
    ASSERT_EQ(txn_kv->init(), 0);
    auto ms = make_meta_service(txn_kv);

    const int64_t db_id = 1020, table_id = 2190, idx_id = 3190, part_id = 4190, tab_id = 5190;
    create_tablet_helper(ms.get(), db_id, table_id, idx_id, part_id, tab_id);

    auto prev_thresh = config::txn_lazy_commit_rowsets_thresold;
    auto prev_wait = config::wait_txn_lazy_commit_during_reads;
    config::txn_lazy_commit_rowsets_thresold = 0;
    auto sp = SyncPoint::get_instance();
    sp->set_call_back("commit_txn_eventually::txn_lazy_committer_submit",
                      [](auto&& args) { *try_any_cast<bool*>(args.back()) = true; });
    sp->enable_processing();
    DORIS_CLOUD_DEFER {
        config::txn_lazy_commit_rowsets_thresold = prev_thresh;
        config::wait_txn_lazy_commit_during_reads = prev_wait;
        sp->clear_all_call_backs();
        sp->disable_processing();
    };

    int64_t tid = begin_txn_helper(ms.get(), db_id, "bug20_lazy", {table_id});
    prepare_and_commit_rowset(ms.get(), make_rowset(tid, tab_id, idx_id, part_id));
    {
        brpc::Controller cntl;
        CommitTxnRequest req;
        req.set_cloud_unique_id("test_cloud_unique_id");
        req.set_db_id(db_id);
        req.set_txn_id(tid);
        req.set_is_2pc(false);
        req.set_enable_txn_lazy_commit(true);
        CommitTxnResponse res;
        ms->commit_txn(&cntl, &req, &res, nullptr);
        ASSERT_EQ(res.status().code(), MetaServiceCode::OK);
    }

    // Operator flips mutable runtime config wait_txn_lazy_commit_during_reads = false.
    config::wait_txn_lazy_commit_during_reads = false;
    brpc::Controller cntl;
    GetRowsetRequest req;
    req.set_cloud_unique_id("test_cloud_unique_id");
    req.mutable_idx()->set_tablet_id(tab_id);
    req.set_start_version(0);
    req.set_end_version(2);
    req.set_base_compaction_cnt(0);
    req.set_cumulative_compaction_cnt(0);
    req.set_cumulative_point(0);
    GetRowsetResponse res;
    // Immediately dereferences nullptr txn at meta_service.cpp:3462 -> SIGSEGV!
    ms->get_rowset(&cntl, &req, &res, nullptr);
    EXPECT_EQ(res.status().code(), MetaServiceCode::OK);
}

int main(int argc, char** argv) {
    const std::string conf_file = "doris_cloud.conf";
    if (!doris::cloud::config::init(conf_file.c_str(), true)) {
        std::cerr << "failed to init config file, conf=" << conf_file << std::endl;
        return -1;
    }
    config::enable_retry_txn_conflict = false;
    config::enable_txn_store_retry = false;
    config::enable_check_instance_id = false;
    config::enable_cloud_txn_lazy_commit = true;
    config::recycler_sleep_before_scheduling_seconds = 0;

    if (!doris::cloud::init_glog("meta_service_dst_bug_repro_test")) {
        std::cerr << "failed to init glog" << std::endl;
        return -1;
    }
    ::testing::InitGoogleTest(&argc, argv);

    auto s3_pool = std::make_shared<SimpleThreadPool>(4);
    s3_pool->start();
    auto tablet_pool = std::make_shared<SimpleThreadPool>(4);
    tablet_pool->start();
    auto group_pool = std::make_shared<SimpleThreadPool>(4);
    group_pool->start();
    g_thread_group = RecyclerThreadPoolGroup(std::move(s3_pool), std::move(tablet_pool),
                                             std::move(group_pool));

    int ret = RUN_ALL_TESTS();
    g_thread_group = RecyclerThreadPoolGroup();
    return ret;
}
