#pragma once
// TsCase: trader-server 的行情通道。继承 pandora 的 strat::StrategyBase，
// 只做一件事：把 MD 回调(onTrade/onOrderbook/onBookTicker)翻译成
// hft/libnst 的 shm 消息(ShmMessage.h)，按 symbol 广播到 /md_{symbol_name}
// (ShmBCast.h)。协议与 hft/md/main.cpp 的 QuoteServer 完全一致，hft 侧
// ShmMDSession 可直接读取。live-only：无回测分支。
//
// 下单通道: cfg(prod.venues[].accounts[].account_id) 里的数字账户各建一对
// shm 通道 —— /order_src_{N}(reader, 策略下单/撤单) + /order_rsp_{N}(writer,
// 回报)。src 收到 shm::NewOrder/CancelOrder 后经 pandora OMS 执行; OMS 回调
// (onOrderAcked/Canceled/Expired/Filled/Rejected/CancelRejected) 按
// ResponseHeader.account_id 路由回对应 rsp 通道(通道不存在则丢弃)。
// 错误码映射与 uc-mm/strat/oms_test_case.cpp 保持一致。
#include "oms/order_manager.h"
#include "strat/strategy_base.h"
#include <common/ConfigFileParser.h>
#include <common/LevelBook.h>
#include <common/LiveTimer.h>
#include <common/MarketDataMessage.h>
#include <common/ShmBCast.h>
#include <common/ShmMessage.h>
#include <common/Typedef.h>
#include <common/Universe.h>
#include <array>
#include <map>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

class TsCase : public strat::StrategyBase {
  using this_type = TsCase;

public:
  TsCase() : uni_(true /*live only*/, Timestamp::now().to_ndate_str()) {}
  ~TsCase() = default;
  void init(const ConfigFileParser &parser);

  // Redis 回调：不使用
  virtual void onRedisSubscribe(const std::string &) override {}
  virtual void onRedisUnsubscribe(const std::string &) override {}
  virtual void onRedisPatternSubscribe(const std::string &) override {}
  virtual void onRedisPatternUnsubscribe(const std::string &) override {}
  virtual void onRedisSubscribeMessage(const std::string &,
                                       const std::string &) override {}
  virtual void onRedisPublish(const std::string &,
                              const std::string &) override {}
  virtual void onRedisDisconnect() override {}
  virtual void onRedisClose() override {}

  // OMS 回调：翻译为 shm 回报, 按 account_id 路由到 /order_rsp_{N}
  virtual void onOrderAcked(const oms::ResponseHeader &header,
                            const oms::OrderUpdate &msg) override;
  virtual void onOrderCanceled(const oms::ResponseHeader &header,
                               const oms::OrderUpdate &msg) override;
  virtual void onOrderExpired(const oms::ResponseHeader &header,
                              const oms::OrderUpdate &msg) override;
  virtual void onOrderFilled(const oms::ResponseHeader &header,
                             const oms::OrderUpdate &msg) override;
  virtual void onOrderRejected(const oms::ResponseHeader &header,
                               const oms::ErrorMsg &msg) override;
  virtual void onCancelRejected(const oms::ResponseHeader &header,
                                const oms::ErrorMsg &msg) override;
  virtual void onUnifiedErrorResp(const oms::ResponseHeader &header,
                                  const oms::ErrorMsg &msg) override;
  // 交易所仓位推送(ws position 流) -> 逐 symbol 转发 shm PositionUpdate
  // 到该账号的回报通道; 需 cfg venue 的 ws_update_options.position = true
  virtual void onPositionUpdate(oms::PositionUpdate *resp) override;
  virtual void onDataStreamSubscribe(const oms::ResponseHeader &) override {}
  virtual void onSubscribeDisconnected(const oms::ResponseHeader &,
                                       const oms::ErrorMsg &) override {}

  // MD 回调：翻译并广播
  virtual void onTrade(const MD::Trade &trade) override;
  virtual void onOrderbook(const MD::Orderbook &orderbook) override;
  virtual void onBookTicker(const MD::BookTicker &book_ticker) override;

  virtual void onMdLoaderEnd() override;
  virtual void onDerivedEvent() override {
    live_timer_.poll();
    for (auto &[id, ch] : order_channels_)
      ch->src_reader.poll();
    if (okx_agent_)
      poll_okx_sbe_trades();
  }
  void on_timer(const Timestamp now);

  // 订单请求通道 ShmReader 的回调载体(每账户一个)
  struct OrderChannel;
  void on_order_msg(OrderChannel &ch, const void *data);

private:
  const std::string translate_symbol_name(Exchange::Vendor vendor,
                                          Exchange::Market market,
                                          const Exchange::Symbol &symbol);
  void publish(const MarketDataMessage &msg);

  void init_order_channels();
  // [client] account_map_file: 虚拟 account_id -> 真实 account 映射表
  // (多策略共享同一真实账号, 各自用虚拟 id 命名 shm 通道)。
  void load_account_map(const ConfigFileParser &parser);
  void validate_universe_in_cfg();
  // universe 交易所 -> md 数据来源 venue 的 (vendor, market)
  std::pair<Exchange::Vendor, Exchange::Market>
  md_venue(const SymbolRuleExt *rule);
  // 按 universe 逐 symbol 调 subscribeMd (trade/orderbook/bookticker),
  // 取代 cfg prod.modules.md.subscribe.symbols 的静态订阅
  void subscribe_md_from_universe();
  void send_rsp(const std::string &account_id, uint8_t type, const void *body,
                size_t body_len);
  // OMS 回报头里是真实 account: 广播给映射到它的全部虚拟 account_id 通道;
  // 未映射的账号退化为单通道直发(旧行为)。
  void broadcast_rsp(const oms::ResponseHeader &header, uint8_t type,
                     const void *body, size_t body_len);

  void write_quote(size_t cid, uint8_t type, double price, double qty,
                   uint8_t side, bool is_packet_end, int64_t exchange_time);
  void send_snapshots(const Timestamp now);
  // md 断流检测(2026-10-22): pandora 的 bitget 行情连接断了不报错也不重连
  // (1021 一天 4 次, 最长 5.5h), 策略按冻结价格空转。按 cid × 订阅流记录
  // 最近一次回调的本机时刻, on_timer 每 10s 检查, 超过 30s 无数据 ERROR。
  enum MdStream : size_t { MD_TRADE = 0, MD_ORDERBOOK, MD_BOOKTICKER, MD_NSTREAM };
  void check_md_staleness(const Timestamp now);

  Universe uni_;
  LiveTimer<this_type> live_timer_;
  MarketDataMessage msg_;
  std::vector<ShmWriter *> writers_;
  std::vector<LevelBook *> books_; // 本地簿: 新策略上线时重放 SNAPSHOT
  Timestamp snapshot_due_;         // 非零 = 已排期, 到下一整秒发送
  char send_buf_[SHM_ALIGN_SIZE] = {0};
  // 按 cid: 各订阅流最近一次收到回调的本机时刻(init 时置为启动时刻)
  std::vector<std::array<Timestamp, MD_NSTREAM>> md_last_recv_;
  Timestamp md_check_next_; // 下一次断流检查时刻(每 10s)

public:
  // ---- 下单通道: 每账户 src(reader, 策略->ucts) + rsp(writer, ucts->策略) ----
  struct OrderChannel {
    struct SrcProc { // ShmReader 需要 on_read(proc) 形状的处理器
      TsCase *ts;
      OrderChannel *ch;
      void on_read(const void *data) { ts->on_order_msg(*ch, data); }
    };
    std::string account_str; // cfg 里的 account_id 原文(如 "001"), 即通道名后缀
    bool online = false;     // src 通道心跳新鲜 => 策略在线
    uint64_t last_session = 0; // src writer 的 incarnation, 变化 = 策略重启
    SrcProc proc;
    ShmReader<SrcProc> src_reader;
    ShmWriter rsp_writer;
    oms::RequestHeader oms_header = {};
    uint64_t rsp_seqnum = 0;
    OrderChannel(TsCase *ts, const std::string &acc_str)
        : account_str(acc_str), proc{ts, this},
          src_reader("/order_src_" + acc_str, &proc, SHM_ORDER_SRC_CAPACITY),
          rsp_writer("/order_rsp_" + acc_str, SHM_ORDER_RSP_CAPACITY) {}
  };

private:
  std::map<std::string, OrderChannel *> order_channels_; // key = 虚拟 account_id
  // account_map.csv(全局公共文件, git 同步): 逻辑 account_id -> 物理 account,
  // 纯翻译表, 不做与 cfg 的交叉校验。本实例实际服务哪些逻辑 id 由
  // [client] account_ids= 决定(served_account_ids_)。
  std::map<std::string, std::string> virt2real_;
  // 逻辑 account_id -> 账户类型(account_map.csv 第 3 列 type, 缺省 um):
  // um -> Market::LINEAR, spot -> Market::SPOT; 其它(含 margin)TW。同一真实账号
  // 可同时有 "001"(um) 与 "001_spot"(spot) 两个逻辑 id, 分别走不同 venue。
  std::map<std::string, Exchange::Market> virt2market_;
  std::vector<std::string> served_account_ids_;
  // [client] binance_um_send_via_http (默认 true): 币安合约下单走 HTTP(REST)
  // 还是 ws-api。撤单一律 ws-api, 不受此开关影响。ini 写 false 可切回 ws 下单
  // (2026-10-08 曾因 pandora HTTP 会话被对端关闭时整批拒单临时切回过)。
  bool binance_um_send_via_http_ = true;
  // 只含本实例服务的 id: "<vendor>:<market>:<物理 account>" -> 关联逻辑 id 列表
  // (回报广播用)。键必须带 venue: 同一物理账号的 um 与 spot 通道共用 account
  // 字符串, 只按账号广播会把 LINEAR 的 ACK/CANCELED/仓位推送发进 spot 通道
  // (hft 两边 oid 都从 0 起, 会串单)。
  std::map<std::string, std::vector<std::string>> real2virts_;
  static std::string venue_key(int vendor, int market, const std::string &real) {
    return std::to_string(vendor) + ":" + std::to_string(market) + ":" + real;
  }
  std::vector<std::string> oms_symbol_names_; // 按 cid, "btc-usdt" 形式
  // 反查表: "<vendor>:<market>:<oms symbol>" -> sid, 供 onPositionUpdate 把
  // 交易所 symbol 翻译回 shm sid。key 必须带 venue —— 同一交易对的 PERP 与
  // SPOT 的 oms 名相同(如 eth-usdt), 只按名字会互相覆盖(strat004 事故)。
  std::map<std::string, uint64_t> oms_symbol_to_sid_;
  char rsp_buf_[SHM_ALIGN_SIZE] = {0};

  // ---- HACK(2026-12-05): OKX 永续成交改收 SBE trades(合并版) ----
  // pandora md 层把 OKX 的 trade 主题写死成 JSON trades-all(逐笔, business 线路,
  // 比盘口晚 ~2ms 且粒度与 gexiao 录制/训练数据不同)。[client] okx_sbe_trades=true
  // 时: 不再向 md 层订阅 OKX PERP 的 trade, 改由本进程自建一个交易所层 Agent,
  // 连 /ws/v5/public-sbe 订 trades(每个吃单每个成交价一条, 带 count), 解码
  // TradesChannelEvent(template 1005) 后按 TRADE 写 shm。缺省 false = 旧行为。
  bool okx_sbe_trades_ = false;
  Exchange::Agent *okx_agent_ = nullptr;
  Exchange::SessionId okx_sbe_sid_ = 0;
  std::thread okx_w1_, okx_w2_; // Agent 的两个 worker 循环(join_worker1/2 即循环本体)
  struct OkxSbeSym {
    size_t cid;
    double ct_val; // 张 -> 币
  };
  std::unordered_map<int64_t, OkxSbeSym> okx_code2sym_; // instIdCode -> cid
  uint64_t okx_sbe_ntrade_ = 0, okx_sbe_nmatch_ = 0;
  void init_okx_sbe_trades();
  void poll_okx_sbe_trades();
  void subscribe_okx_sbe_trades();
};
