// TsCase 实现。MD 翻译逻辑与 uc-mm/strat/oms_test_case.cpp 保持一致
// (含 Binance LINEAR 只放行 MARKET trade 的过滤)；shm 广播与 hft/md/main.cpp
// 的 QuoteServer::book_message 保持一致(消息格式/CLEAR 处理/心跳)。
// include 顺序: logger_define.h 必须早于首次引入 quill 的头(见 uc-mm 同名注释)。
#include "utils/logger_define.h"

#include "ts_case.h"

#include "oms/error_code.h" // OMS_ERRNO_* 内部统一错误码
#include "utils/config_helper.h"
#include "utils/misc.h"
#include <algorithm>
#include <cstdlib>
#include <cstring>
#include <unordered_map>
#include <set>

namespace {
// ResponseHeader.account_id 是定长 char[32], 不保证以 '\0' 结尾
inline std::string account_str(const oms::ResponseHeader &header) {
  return std::string(header.account_id,
                     strnlen(header.account_id, sizeof(header.account_id)));
}
// order_id / trade_id 是数字字符串(binance), 转 uint64; 非数字得 0
inline uint64_t id_to_u64(const char *id) { return strtoull(id, nullptr, 10); }
// pandora exchange_timestamp 为 ns; shm 回执 update_time 统一用 us
inline uint64_t rsp_us(const oms::ResponseHeader &h) {
  return h.exchange_timestamp / 1000;
}
} // namespace

void TsCase::init(const ConfigFileParser &parser) {
  const auto sys_config_file =
      parser.get<std::string>("environment", "sys_config_file");

  uni_.init(parser);
  if (!uni_.production())
    TW("ucts is live-only");
  StrategyBase::init(sys_config_file);

  const auto now = Timestamp::now();
  const int64_t timeout_interval_ms = 100;
  live_timer_.init(Timestamp(now.nsec() / (timeout_interval_ms * 1000000LL) *
                             (timeout_interval_ms * 1000000LL)),
                   Timestamp::max_time(),
                   Duration::from_nsec(timeout_interval_ms * 1000000LL), this);
  INFO("live timer start:{} delta:{}ms", live_timer_.start().to_date_time(),
       live_timer_.delta().msec());

  for (size_t cid = 0; cid < uni_.num_symbols(); cid++) {
    const auto *rule = uni_.symbol_rule(cid);
    // 与 hft/md/main.cpp 完全一致: /md_{symbol_name}, capacity 1<<14;
    // hft 侧 ShmMDSession 以 "md_"+symbol_name 打开同一对象。
    writers_.push_back(
        new ShmWriter("/md_" + rule->symbol_name, SHM_MD_CAPACITY));
    writers_[cid]->connect();
    books_.push_back(new LevelBook(cid, uni_));
  }
  // 断流检测起点 = 启动时刻: 启动后某一路始终无数据, 30s 后同样报出
  md_last_recv_.assign(uni_.num_symbols(), {now, now, now});
  md_check_next_ = now + Duration::from_sec(10);

  load_account_map(parser);
  init_order_channels();

  // HACK: OKX 永续成交走自建 SBE trades(见 ts_case.h), 必须在 md 订阅之前定
  okx_sbe_trades_ = parser.get<bool>("client", "okx_sbe_trades", false);
  INFO("okx_sbe_trades:{}", okx_sbe_trades_);
  if (okx_sbe_trades_)
    init_okx_sbe_trades();

  // md 订阅由 universe 驱动(subscribeMd), 不再依赖 cfg 的静态 symbols 列表
  subscribe_md_from_universe();

  requestMdLoader();
}

// universe 交易所 -> md 数据来源 venue 的 (vendor, market):
// 股票交易所(NYSEARCA 等)的数据经 IBKR 进来且约定 market=MARGIN(4);
// crypto 按合约类型取 LINEAR/SPOT。validate 与订阅共用此映射。
std::pair<Exchange::Vendor, Exchange::Market>
TsCase::md_venue(const SymbolRuleExt *rule) {
  const auto market = rule->er.contract_type == enums::ContractType::PERP
                          ? Exchange::Market::LINEAR
                          : Exchange::Market::SPOT;
  switch (rule->er.exchange) {
  case enums::Exchange::BINANCE:
    return {Exchange::Vendor::BINANCE, market};
  case enums::Exchange::BITGET:
    return {Exchange::Vendor::BITGET, market};
  case enums::Exchange::OKX:
    return {Exchange::Vendor::OKX, market};
  case enums::Exchange::NYSEARCA:
    return {Exchange::Vendor::IBKR, Exchange::Market::MARGIN};
  default:
    TW("symbol:{} unsupported exchange", rule->symbol_name);
  }
  return {Exchange::Vendor::BINANCE, market}; // unreachable (TW throws)
}

// 逐 symbol 订阅 trade/orderbook/bookticker 三个 topic;
// symbol 为 "quote-base" 小写(oms_symbol_names_, 与 oms 交易名同构)。
// 任一订阅失败(返回 nullopt)直接 TW: 缺流的 md 通道会永远空转, 宁可拒绝启动。
void TsCase::subscribe_md_from_universe() {
  static const std::pair<MD::TopicType, const char *> kTopics[] = {
      {MD::TopicType::Trade, "trade"},
      {MD::TopicType::Orderbook, "orderbook"},
      {MD::TopicType::BookTicker, "bookticker"},
  };
  for (size_t cid = 0; cid < uni_.num_symbols(); cid++) {
    const auto *rule = uni_.symbol_rule(cid);
    const auto [vendor, market] = md_venue(rule);
    for (const auto &[topic, topic_name] : kTopics) {
      // HACK: 该 symbol 的成交已由自建 SBE trades 提供, 不再订 md 层的 trades-all
      if (topic == MD::TopicType::Trade && okx_sbe_trades_ &&
          vendor == Exchange::Vendor::OKX &&
          market == Exchange::Market::LINEAR) {
        INFO("subscribeMd {} skip trade topic (okx_sbe_trades)",
             oms_symbol_names_[cid]);
        continue;
      }
      const auto tid =
          subscribeMd(vendor, market, topic, oms_symbol_names_[cid]);
      if (!tid)
        TW("subscribeMd failed: {} vendor:{} market:{} topic:{}",
           rule->symbol_name, (int)vendor, (int)market, topic_name);
      INFO("subscribeMd {} vendor:{} market:{} topic:{} -> topic_id:{}",
           oms_symbol_names_[cid], (int)vendor, (int)market, topic_name, *tid);
    }
  }
}

// cfg prod.venues 里的 vendor 字段是字面量整数, 与 Exchange::Vendor 枚举序号
// 必须一致; 上游若在枚举中间插入/重排会静默错位, 用 static_assert 钉死。
static_assert((int)Exchange::Vendor::BINANCE == 0, "Vendor enum reordered");
static_assert((int)Exchange::Vendor::BITGET == 7, "Vendor enum reordered");
static_assert((int)Exchange::Vendor::OKX == 4, "Vendor enum reordered");
static_assert((int)Exchange::Vendor::IBKR == 11, "Vendor enum reordered");
static_assert((int)Exchange::Market::MARGIN == 4, "Market enum reordered");

inline const std::string
TsCase::translate_symbol_name(Exchange::Vendor vendor, Exchange::Market market,
                              const Exchange::Symbol &symbol) {
  std::string symbol_name;
  switch (vendor) {
  case Exchange::Vendor::BINANCE:
    symbol_name += "BINANCE";
    break;
  case Exchange::Vendor::BITGET:
    symbol_name += "BITGET";
    break;
  case Exchange::Vendor::OKX:
    symbol_name += "OKX";
    break;
  case Exchange::Vendor::IBKR: {
    // 股票: ticker 可能来自不同交易所(NYSE Arca/NASDAQ/...), 无法像 crypto
    // 一样从 vendor+market 机械拼出 —— 用硬编码映射逐个接入。未收录的
    // ticker 返回空串, 调用方 uni_.cid("")==INVALID_CID 直接跳过。
    // IBKR 数据当前只做接收与翻译(md 转发), 不接下单通道。
    static const std::unordered_map<std::string, std::string> stock_map = {
        {"soxl-usd", "NYSEARCA_SPOT_SOXL_USD"},
    };
    std::string ticker(symbol);
    std::transform(ticker.begin(), ticker.end(), ticker.begin(), ::tolower);
    const auto iter = stock_map.find(ticker);
    return iter == stock_map.end() ? "" : iter->second;
  }
  default:
    TW("invalid vendor:{}", vendor);
  }
  switch (market) {
  case Exchange::Market::LINEAR:
    symbol_name += "_PERP";
    break;
  case Exchange::Market::SPOT:
    symbol_name += "_SPOT";
    break;
  default:
    TW("invalid market:{}", market);
  }
  symbol_name += "_";
  if (vendor == Exchange::Vendor::BINANCE ||
      vendor == Exchange::Vendor::BITGET || vendor == Exchange::Vendor::OKX) {
    symbol_name += symbol;
    std::replace(symbol_name.begin(), symbol_name.end(), '-', '_');
    std::transform(symbol_name.begin(), symbol_name.end(), symbol_name.begin(),
                   ::toupper);
  }
  return symbol_name;
}

void TsCase::write_quote(size_t cid, uint8_t type, double price, double qty,
                         uint8_t side, bool is_packet_end,
                         int64_t exchange_time) {
  shm::Header *header = (shm::Header *)send_buf_;
  header->type = type;
  shm::Quote *body = (shm::Quote *)(send_buf_ + sizeof(shm::Header));
  body->price = price;
  body->qty = qty;
  body->side = side;
  body->exchange_time = exchange_time;
  body->is_packet_end = is_packet_end;
  writers_[cid]->write(send_buf_, sizeof(shm::Header) + sizeof(shm::Quote));
}

void TsCase::publish(const MarketDataMessage &msg) {
  switch (msg.type) {
  case enums::EventType::TRADE:
  case enums::EventType::BBO:
  case enums::EventType::DIFF:
  case enums::EventType::SNAPSHOT: {
    write_quote(msg.cid, msg.type, msg.price, msg.qty, msg.side,
                msg.is_packet_end, msg.exchange_time.nsec());
    // 本地簿与转发流保持一致, 供新上线策略的 SNAPSHOT 重放
    books_[msg.cid]->book_message(msg);
  } break;
  case enums::EventType::CLEAR: {
    shm::Header *header = (shm::Header *)send_buf_;
    header->type = msg.type;
    writers_[msg.cid]->write(send_buf_, sizeof(shm::Header));
    books_[msg.cid]->book_message(msg);
  } break;
  default:
    ERROR("invalid message type:{}", (int)msg.type);
    break;
  }
}

// 从本地簿向所有 md 通道重放 SNAPSHOT(与交易所快照同构, 策略端 LevelBook
// 幂等重建)。空簿跳过 —— 宁可让策略再等周期快照, 不发误导性的空簿。
void TsCase::send_snapshots(const Timestamp now) {
  using namespace enums::Side;
  for (size_t cid = 0; cid < uni_.num_symbols(); cid++) {
    const auto &bids = books_[cid]->levels(BUY);
    const auto &asks = books_[cid]->levels(SELL);
    if (bids.empty() || asks.empty()) {
      WARNING("snapshot skip {}: local book empty",
              uni_.symbol_rule(cid)->symbol_name);
      continue;
    }
    for (auto it = bids.begin(); it != bids.end(); ++it)
      write_quote(cid, enums::EventType::SNAPSHOT, it->first,
                  it->second.total_size(), BUY, false, now.nsec());
    for (auto it = asks.begin(); it != asks.end(); ++it)
      write_quote(cid, enums::EventType::SNAPSHOT, it->first,
                  it->second.total_size(), SELL,
                  std::next(it) == asks.end(), now.nsec());
    INFO("snapshot sent {}: {} bids {} asks",
         uni_.symbol_rule(cid)->symbol_name, bids.size(), asks.size());
  }
}

inline void TsCase::onTrade(const MD::Trade &trade) {
  msg_.cid =
      uni_.cid(translate_symbol_name(trade.vendor, trade.market, trade.symbol));
  if (msg_.cid == Universe::INVALID_CID)
    return;
  md_last_recv_[msg_.cid][MD_TRADE] = Timestamp::now();
  // 不按 r1(成交类型)过滤(RPI 等也是真实市场成交, 且模型/sim 数据不区分);
  // 只按合法性静默丢弃 price/qty 非正的 print(半 tick 判断, 浮点不与 0 直接比;
  // 实盘 feed 的非常规 print 带 price=0, 会污染标记价与 trade 信号) ——
  // 与 gexiao 数据转换逻辑一致。
  {
    const auto *rule = uni_.symbol_rule(msg_.cid);
    if (static_cast<double>(trade.price) < rule->half_price_tick ||
        static_cast<double>(trade.quantity) < rule->half_size_tick)
      return;
  }
  msg_.type = enums::EventType::TRADE;
  msg_.price = static_cast<double>(trade.price);
  msg_.qty = static_cast<double>(trade.quantity);
  msg_.side = (enums::Side::Enum)trade.side;
  msg_.local_time = Timestamp(trade.localTimestamp);
  msg_.exchange_time = Timestamp(trade.exchangeTimestamp);
  msg_.is_packet_end = true;
  publish(msg_);
}

inline void TsCase::onOrderbook(const MD::Orderbook &orderbook) {
  msg_.cid = uni_.cid(translate_symbol_name(orderbook.vendor, orderbook.market,
                                            orderbook.symbol));
  if (msg_.cid == Universe::INVALID_CID)
    return;
  md_last_recv_[msg_.cid][MD_ORDERBOOK] = Timestamp::now();
  size_t idx = 0;
  msg_.type = orderbook.isSnapshot ? enums::EventType::SNAPSHOT
                                   : enums::EventType::DIFF;
  msg_.local_time = Timestamp(orderbook.localTimestamp);
  msg_.exchange_time = Timestamp(orderbook.exchangeTimestamp);
  msg_.side = enums::Side::BUY;
  for (const auto &s : orderbook.bids) {
    msg_.price = static_cast<double>(s.first);
    msg_.qty = static_cast<double>(s.second);
    msg_.is_packet_end =
        (idx == orderbook.bids.size() - 1 && orderbook.asks.empty());
    publish(msg_);
    idx++;
  }
  idx = 0;
  msg_.side = enums::Side::SELL;
  for (const auto &s : orderbook.asks) {
    msg_.price = static_cast<double>(s.first);
    msg_.qty = static_cast<double>(s.second);
    msg_.is_packet_end = (idx == orderbook.asks.size() - 1);
    publish(msg_);
    idx++;
  }
}

inline void TsCase::onBookTicker(const MD::BookTicker &book_ticker) {
  msg_.cid = uni_.cid(translate_symbol_name(
      book_ticker.vendor, book_ticker.market, book_ticker.symbol));
  if (msg_.cid == Universe::INVALID_CID)
    return;
  md_last_recv_[msg_.cid][MD_BOOKTICKER] = Timestamp::now();
  msg_.type = enums::EventType::BBO;
  msg_.local_time = Timestamp(book_ticker.localTimestamp);
  msg_.exchange_time = Timestamp(book_ticker.exchangeTimestamp);
  msg_.price = static_cast<double>(book_ticker.bidPrice);
  msg_.qty = static_cast<double>(book_ticker.bidQuantity);
  msg_.is_packet_end = false;
  msg_.side = enums::Side::BUY;
  publish(msg_);
  msg_.price = static_cast<double>(book_ticker.askPrice);
  msg_.qty = static_cast<double>(book_ticker.askQuantity);
  msg_.is_packet_end = true;
  msg_.side = enums::Side::SELL;
  publish(msg_);
}

void TsCase::on_timer(const Timestamp now) {
  // 心跳: md/rsp writer 每 100ms tick 刷新
  for (auto *writer : writers_)
    writer->reset_hb(now);
  for (auto &[id, ch] : order_channels_) {
    ch->rsp_writer.reset_hb(now);
    // 策略上线探测: 策略侧 ShmTrader 每 1s 刷 order_src 心跳;
    // 3s 内有心跳视为在线, 离线->在线的沿触发快照排期。
    // session(incarnation) 变化 = 策略快速重启(心跳来不及变陈旧), 同样
    // 视为上线沿补发快照。
    const uint64_t hb = ch->src_reader.heartbeat();
    const uint64_t sess = ch->src_reader.session();
    const bool restarted =
        ch->last_session != 0 && sess != 0 && sess != ch->last_session;
    if (sess != 0)
      ch->last_session = sess;
    if (restarted) {
      WARNING("strategy account:{} restarted (session change)",
              ch->account_str);
      ch->online = false; // 走下面的上线沿逻辑重新排期快照
    }
    const bool online = hb != 0 && now < Timestamp(hb) + Duration::from_sec(3);
    if (online && !ch->online) {
      // 不立即发: 等下一整秒, 同窗口上线的多个策略合并成一次广播
      if (snapshot_due_ == Timestamp())
        snapshot_due_ = Timestamp((now.nsec() / 1000000000LL + 1) * 1000000000LL);
      INFO("strategy account:{} online, snapshot due {}", ch->account_str,
           snapshot_due_.to_date_time());
    } else if (!online && ch->online)
      WARNING("strategy account:{} offline", ch->account_str);
    ch->online = online;
  }
  if (snapshot_due_ != Timestamp() && now >= snapshot_due_) {
    snapshot_due_ = Timestamp();
    send_snapshots(now);
  }
  if (now >= md_check_next_) {
    md_check_next_ = now + Duration::from_sec(10);
    check_md_staleness(now);
  }
}

// 每 10s: 任一 symbol 的任一订阅流超过 30s 没有回调 -> ERROR(持续断流则每 10s
// 报一次, 时长递增)。只报警不自动重订阅 —— 恢复仍需重启 ucts。
void TsCase::check_md_staleness(const Timestamp now) {
  static const char *kStreamName[MD_NSTREAM] = {"trade", "orderbook",
                                                "bookticker"};
  const Duration stale = Duration::from_sec(30); // 10s 误报太多(1022 改 30s)
  for (size_t cid = 0; cid < uni_.num_symbols(); cid++) {
    for (size_t k = 0; k < MD_NSTREAM; k++) {
      const Timestamp last = md_last_recv_[cid][k];
      if (now - last > stale)
        ERROR("md stream stale: symbol:{} stream:{} no data for {:.1f}s "
              "(last recv {})",
              uni_.symbol_rule(cid)->symbol_name, kStreamName[k],
              (now - last).nsec() / 1e9, last.to_date_time());
    }
  }
}

// ---------------------------------------------------------------------------
// HACK: OKX SBE trades(合并版成交), 说明见 ts_case.h
// ---------------------------------------------------------------------------
namespace {
#pragma pack(push, 1)
struct OkxSbeHeader {
  uint16_t blockLength, templateId, schemaId, version;
};
// okx_sbe_1_0.xml TradesChannelEvent id=1005
struct OkxSbeTrade {
  int64_t instIdCode, tsUs, outTime, seqId, pxMantissa, szMantissa, tradeId;
  int16_t count;
  int8_t side; // sideEnum: 0 SELL, 1 BUY (吃单方向)
  int8_t pxExponent, szExponent;
  int8_t source;
};
#pragma pack(pop)
inline double okx_pow10(int e) {
  static const double tbl[] = {1e-12, 1e-11, 1e-10, 1e-9, 1e-8, 1e-7, 1e-6,
                               1e-5,  1e-4,  1e-3,  1e-2, 1e-1, 1e0,  1e1,
                               1e2,   1e3,   1e4,   1e5,  1e6,  1e7,  1e8};
  if (e < -12 || e > 8)
    TW("okx sbe exponent out of range:{}", e);
  return tbl[e + 12];
}
} // namespace

void TsCase::init_okx_sbe_trades() {
  // 线路与凭据取 cfg 里 OKX LINEAR venue(与 md/oms 同一 venue); 凭据不打日志。
  // 实测(1205, colo)public-sbe 的 trades 不登录即可订阅, 凭据只是接口必填。
  std::string key, secret, pass;
  int line = 0;
  bool found = false;
  const auto &venues =
      utils::ConfigHelper::getInstance()->getSetting("prod.venues");
  for (int i = 0; i < venues.getLength() && !found; i++) {
    const int vendor = venues[i]["vendor"];
    const int market = venues[i]["market"];
    if (vendor != (int)Exchange::Vendor::OKX ||
        market != (int)Exchange::Market::LINEAR)
      continue;
    venues[i].lookupValue("line", line);
    const auto &accounts = venues[i]["accounts"];
    if (accounts.getLength() > 0) {
      accounts[0].lookupValue("api_key", key);
      accounts[0].lookupValue("api_secret", secret);
      accounts[0].lookupValue("passphrase", pass);
    }
    found = true;
  }
  if (!found)
    TW("okx_sbe_trades=true but no OKX LINEAR venue in prod.venues");

  const auto &profile =
      getProfiles()->get(Exchange::Vendor::OKX, Exchange::Market::LINEAR);
  for (size_t cid = 0; cid < uni_.num_symbols(); cid++) {
    const auto *rule = uni_.symbol_rule(cid);
    const auto [vendor, market] = md_venue(rule);
    if (vendor != Exchange::Vendor::OKX || market != Exchange::Market::LINEAR)
      continue;
    const auto &info = profile.getSymbolInfo(oms_symbol_names_[cid]);
    const double ct_val = static_cast<double>(info.quanto_multiplier);
    if (info.inst_id_code <= 0 || !(ct_val > 0))
      TW("okx sbe trades: bad profile for {} inst_id_code:{} ct_val:{}",
         rule->symbol_name, info.inst_id_code, ct_val);
    okx_code2sym_[info.inst_id_code] = {cid, ct_val};
    INFO("okx sbe trades: {} instIdCode:{} ct_val:{} size_tick:{}",
         rule->symbol_name, info.inst_id_code, ct_val, rule->size_tick);
  }
  if (okx_code2sym_.empty()) {
    INFO("okx sbe trades: no OKX PERP symbol in universe, skip");
    return;
  }

  okx_agent_ = new Exchange::Agent(*getProfiles());
  okx_w1_ = std::thread([this] { okx_agent_->join_worker1(); });
  okx_w2_ = std::thread([this] { okx_agent_->join_worker2(); });
  Exchange::Okx::LineConfig lc;
  lc.type = line == 1 ? Exchange::Okx::LineConfig::Type::Colo
                      : Exchange::Okx::LineConfig::Type::Normal;
  okx_sbe_sid_ = okx_agent_->okx_new_sbe_stream(lc, key, secret, pass);
  INFO("okx sbe trades: stream created sid:{} line:{} symbols:{}",
       (size_t)okx_sbe_sid_, line, okx_code2sym_.size());
}

void TsCase::subscribe_okx_sbe_trades() {
  size_t i = 0;
  for (const auto &[code, sym] : okx_code2sym_) {
    Exchange::Okx::SBE::Subscribe::Req req;
    req.customReqId = 9000 + (i++);
    req.channel = "trades";
    req.instIdCode = code;
    okx_agent_->send(okx_sbe_sid_, req);
    INFO("okx sbe trades: subscribe trades instIdCode:{} ({})", code,
         uni_.symbol_rule(sym.cid)->symbol_name);
  }
}

void TsCase::poll_okx_sbe_trades() {
  Exchange::Event ev;
  for (int n = 0; n < 64 && okx_agent_->recv(ev); n++) {
    switch (ev.type) {
    case Exchange::Event::Type::Okx_SBE_Push: {
      const auto *p = (const Exchange::Okx::SBE::Push *)ev.data;
      if (p->len < sizeof(OkxSbeHeader) + sizeof(OkxSbeTrade))
        break;
      OkxSbeHeader h;
      memcpy(&h, p->buf, sizeof(h));
      if (h.templateId != 1005)
        break;
      OkxSbeTrade t;
      memcpy(&t, p->buf + sizeof(h), sizeof(t));
      const auto it = okx_code2sym_.find(t.instIdCode);
      if (it == okx_code2sym_.end())
        break;
      const size_t cid = it->second.cid;
      const Timestamp now = Timestamp::now();
      md_last_recv_[cid][MD_TRADE] = now;
      const double px = t.pxMantissa * okx_pow10(t.pxExponent);
      const double qty =
          t.szMantissa * okx_pow10(t.szExponent) * it->second.ct_val;
      const auto *rule = uni_.symbol_rule(cid);
      // 与 onTrade 相同的合法性过滤
      if (px < rule->half_price_tick || qty < rule->half_size_tick)
        break;
      okx_sbe_ntrade_++;
      okx_sbe_nmatch_ += t.count;
      msg_.cid = cid;
      msg_.type = enums::EventType::TRADE;
      msg_.price = px;
      msg_.qty = qty;
      msg_.side = t.side == 1 ? enums::Side::BUY : enums::Side::SELL;
      msg_.local_time = now;
      msg_.exchange_time = Timestamp(t.tsUs * 1000);
      msg_.is_packet_end = true;
      publish(msg_);
    } break;
    case Exchange::Event::Type::Session_Connected:
      INFO("okx sbe trades: session connected sid:{}", (size_t)ev.sessionId);
      subscribe_okx_sbe_trades();
      break;
    case Exchange::Event::Type::Session_Disconnected:
      ERROR("okx sbe trades: session disconnected sid:{}, reconnecting",
            (size_t)ev.sessionId);
      okx_agent_->reconnect_session(ev.sessionId);
      break;
    case Exchange::Event::Type::Okx_Error: {
      const auto *e = (const Exchange::Okx::Error *)ev.data;
      ERROR("okx sbe trades: error code:{} msg:{}", e->code, e->msg);
    } break;
    default:
      INFO("okx sbe trades: event type:{}", (int)ev.type);
      break;
    }
    okx_agent_->free(ev);
  }
}

// ---------------------------------------------------------------------------
// 下单通道
// ---------------------------------------------------------------------------

// 数量原样透传, ucts 不做任何换算。数量一律按币(2026-10-27 起 OKX 永续也是):
// pandora 对 OKX 永续的行情/下单/回报/仓位自行做张<->币换算, 对外只用币;
// hft 侧 SymbolRule.size_tick 也按币(OKX = lotSz × ctVal), contract_size 均为 1。

void TsCase::init_order_channels() {
  // 每个 symbol 预生成 oms 交易 symbol 名, 格式与
  // uc-mm/strat/UCTraderMaker_1.cpp 一致: "btc-usdt" (quote-base 小写)
  for (size_t cid = 0; cid < uni_.num_symbols(); cid++) {
    const auto *rule = uni_.symbol_rule(cid);
    std::string name = enums::Asset::Enum_Name(rule->quote) + "-" +
                       enums::Asset::Enum_Name(rule->base);
    std::transform(name.begin(), name.end(), name.begin(), ::tolower);
    oms_symbol_names_.push_back(name);
    const auto [md_vendor, md_market] = md_venue(rule);
    oms_symbol_to_sid_[fmt::format("{}:{}:{}", (int)md_vendor, (int)md_market,
                                   name)] = rule->sid;
    INFO("sid:{} cid:{} {} oms symbol:{} contract_size:{}", rule->sid, cid,
         rule->symbol_name, name, rule->contract_size);
  }

  validate_universe_in_cfg();

  // 本实例服务的逻辑 account_id 由 [client] account_ids 显式给出。
  // 对每个 id: 必须在 account_map 里(TW), 其物理 account 必须在 cfg 的
  // 可交易 venue 里(TW)。除此之外不做任何多余校验 —— account_map 是全局
  // 公共翻译表(git 同步, 各服务器同版本), cfg 里多余账号 / map 里多余条目
  // 都是正常的。
  const auto &venues =
      utils::ConfigHelper::getInstance()->getSetting("prod.venues");
  for (const auto &virt : served_account_ids_) {
    const auto vit = virt2real_.find(virt);
    if (vit == virt2real_.end())
      TW("account_ids: {} 不在 account_map 里", virt);
    const std::string &real = vit->second;
    // 账户类型(um/spot)决定目标 market; 在 cfg 可交易 venue 里找
    // market 匹配且 accounts 含该物理账号的 venue, 取其 vendor。同一物理账号
    // 可同时出现在 LINEAR 与 SPOT 两个 venue 下(同一把 key 两种权限)。
    const int want_market = (int)virt2market_.at(virt);
    int found_vendor = -1, found_market = -1;
    for (int i = 0; i < venues.getLength() && found_vendor < 0; i++) {
      const auto &venue = venues[i];
      int restrict_type = 0;
      venue.lookupValue("restrict_type", restrict_type);
      if (restrict_type >= 2)
        continue; // OMS 被禁的 venue 不能承载下单通道
      const int market = venue["market"];
      if (market != want_market)
        continue;
      const auto &accounts = venue["accounts"];
      for (int j = 0; j < accounts.getLength(); j++) {
        const char *acc_c = accounts[j]["account_id"];
        if (real == acc_c) {
          found_vendor = venue["vendor"];
          found_market = market;
          break;
        }
      }
    }
    if (found_vendor < 0)
      TW("account_ids: {} -> {} 不在任何 market={}({}) 的可交易 venue 的 "
         "accounts 里(cfg 该 venue 的 accounts 要列出真实账号 {})",
         virt, real, want_market,
         want_market == (int)Exchange::Market::SPOT ? "spot" : "um", real);
    if (order_channels_.count(virt))
      TW("duplicated account_id:{} in account_ids", virt);
    auto *ch = new OrderChannel(this, virt);
    ch->oms_header.vendor = (oms::Vendor)found_vendor;
    ch->oms_header.market = (oms::Market)found_market;
    string_to_char_array(real, ch->oms_header.account_id);
    // 下单通道: 币安合约由 [client] binance_um_send_via_http 决定走 HTTP(REST,
    // 默认 true)还是 ws-api; 其它 venue(币安现货 / bitget / okx ...)下单一律
    // ws-api(pandora 默认, header transport_protocol=DEFAULT)。撤单一律 ws-api
    // —— pandora 的 OrderManager::cancelOrder(oid) 自建 header, 用它自己的
    // 默认 transport(DEFAULT=WS), 与这里下单用的通道无关, 所以不用单独设置。
    if (binance_um_send_via_http_ &&
        found_vendor == (int)Exchange::Vendor::BINANCE &&
        ch->oms_header.market == oms::Market::LINEAR)
      ch->oms_header.transport_protocol = oms::TransportProtocol::HTTP;
    ch->src_reader.connect();
    ch->rsp_writer.connect();
    order_channels_[virt] = ch;
    real2virts_[venue_key(found_vendor, found_market, real)].push_back(virt);
    INFO("order channel virt:{} real:{} type:{} /order_src_{} /order_rsp_{} "
         "vendor:{} market:{} new_order_via:{} cancel_via:ws",
         virt, real,
         found_market == (int)Exchange::Market::SPOT ? "spot" : "um", virt,
         virt, found_vendor, found_market,
         ch->oms_header.transport_protocol == oms::TransportProtocol::HTTP
             ? "http"
             : "ws");
  }
  if (order_channels_.empty())
    WARNING("account_ids 为空, order channel disabled");
}

// account_map.csv: 每行 "logical_account_id,physical_account[,type]"; '#' 开头
// 与表头行跳过。type 缺省 um(合约, LINEAR), 可为 spot(现货, SPOT); 其它值(含
// 尚未支持的 margin)TW。全局公共翻译表, 只查表不校验(与 cfg 的交叉检查在
// init_order_channels 按 account_ids 逐个做)。infra-core 的 shell 脚本只取
// 前两列($1==id{print $2}), 第 3 列对它们透明。
void TsCase::load_account_map(const ConfigFileParser &parser) {
  const auto path =
      parser.get<std::string>("client", "account_map_file");
  FILE *f = fopen(path.c_str(), "r");
  if (!f)
    TW("account_map_file {} not found", path);
  char line[256];
  while (fgets(line, sizeof(line), f)) {
    std::string s(line);
    while (!s.empty() && (s.back() == '\n' || s.back() == '\r' ||
                          s.back() == ' '))
      s.pop_back();
    if (s.empty() || s[0] == '#')
      continue;
    const auto comma = s.find(',');
    if (comma == std::string::npos)
      TW("account_map_file bad line: '{}'", s);
    const std::string virt = s.substr(0, comma);
    std::string real = s.substr(comma + 1);
    std::string type = "um";
    const auto comma2 = real.find(',');
    if (comma2 != std::string::npos) {
      type = real.substr(comma2 + 1);
      real = real.substr(0, comma2);
      while (!type.empty() && type.back() == ' ')
        type.pop_back();
      if (type.empty())
        type = "um";
    }
    if (virt == "account_id" || virt == "virtual_account_id") // 表头
      continue;
    if (virt.empty() || real.empty())
      TW("account_map_file bad line: '{}'", s);
    if (virt2real_.count(virt))
      TW("account_map_file duplicated account_id: {}", virt);
    Exchange::Market market;
    if (type == "um")
      market = Exchange::Market::LINEAR;
    else if (type == "spot")
      market = Exchange::Market::SPOT;
    else
      TW("account_map_file account_id {} type '{}' 不支持(只认 um/spot)", virt,
         type);
    virt2real_[virt] = real;
    virt2market_[virt] = market;
  }
  fclose(f);
  INFO("account_map: {} entries loaded from {}", virt2real_.size(), path);

  // [client] account_ids: 本实例服务的逻辑 id, 逗号分隔; 键必填, 值可为空
  // (纯 md 实例)。
  const auto ids =
      parser.get<std::string>("client", "account_ids");
  std::string cur;
  for (const char c : ids + ",") {
    if (c == ',') {
      if (!cur.empty())
        served_account_ids_.push_back(cur);
      cur.clear();
    } else if (c != ' ') {
      cur += c;
    }
  }
  INFO("account_ids: [{}]", fmt::format("{}", fmt::join(served_account_ids_, ",")));

  // [client] binance_um_send_via_http: 可选键, 缺省 true(HTTP 下单)。
  binance_um_send_via_http_ =
      parser.get<bool>("client", "binance_um_send_via_http", true);
  INFO("binance_um_send_via_http: {}", binance_um_send_via_http_);
}

// universe 里的每个 symbol 在 prod.venues 必须有对应 vendor+market 的 venue,
// 否则 md agent 无会话可用, 直接 TW 拒绝启动。
void TsCase::validate_universe_in_cfg() {
  auto *helper = utils::ConfigHelper::getInstance();
  const auto &venues = helper->getSetting("prod.venues");
  for (size_t cid = 0; cid < uni_.num_symbols(); cid++) {
    const auto *rule = uni_.symbol_rule(cid);
    const auto [want_vendor_e, want_market_e] = md_venue(rule);
    const int want_vendor = (int)want_vendor_e;
    const int want_market = (int)want_market_e;
    bool venue_found = false;
    for (int i = 0; i < venues.getLength() && !venue_found; i++) {
      const int vendor = venues[i]["vendor"];
      const int market = venues[i]["market"];
      venue_found = (vendor == want_vendor && market == want_market);
    }
    if (!venue_found)
      TW("symbol:{} no venue vendor:{} market:{} in prod.venues",
         rule->symbol_name, want_vendor, want_market);
    INFO("universe symbol:{} validated (vendor:{} market:{} md:{})",
         rule->symbol_name, want_vendor, want_market, oms_symbol_names_[cid]);
  }
}

void TsCase::on_order_msg(OrderChannel &ch, const void *data) {
  const shm::Header *header = (const shm::Header *)data;
  const char *body = (const char *)data + sizeof(shm::Header);
  auto &oms = getOrderManager(ch.oms_header.vendor, ch.oms_header.market);
  switch (header->type) {
  case enums::EventType::NEW_ORDER: {
    const shm::NewOrder *req = (const shm::NewOrder *)body;
    const auto *rule = uni_.symbol_rule_from_sid(req->sid);
    // sid 不在 universe 内, 或 symbol 合约类型与通道 venue 的 market 不符
    // (PERP<->LINEAR / SPOT<->SPOT) 都直接拒单
    if (rule == NULL ||
        (ch.oms_header.market == oms::Market::LINEAR
             ? rule->er.contract_type != enums::ContractType::PERP
             : rule->er.contract_type != enums::ContractType::SPOT)) {
      ERROR("account:{} bad sid:{} ({}) oid:{}", ch.account_str, req->sid,
            rule ? rule->symbol_name : "unknown", req->oid);
      shm::OrderReject rej = {req->oid, 0};
      send_rsp(ch.account_str, enums::EventType::ORDER_REJECT, &rej,
               sizeof(rej));
      break;
    }
    oms::NewOrder oms_order{};
    oms_order.client_order_id = req->oid;
    string_to_char_array(oms_symbol_names_[rule->cid], oms_order.symbol);
    oms_order.price = req->price;
    oms_order.qty = req->qty;
    oms_order.side = (oms::Side)req->side;
    oms_order.type = oms::OrderType::LIMIT;
    oms_order.tif = req->order_type == enums::OrderType::GTX
                        ? oms::OrderTif::GTX
                    : req->order_type == enums::OrderType::RPI
                        ? oms::OrderTif::RPI
                        : oms::OrderTif::GTC;
    // reduce_only 只对合约有意义; 现货(SPOT venue)没有 reduceOnly 参数, 策略
    // close_only 模式发的"reduce-only 平仓单"在现货上就是普通反向单, 这里不透传
    // 该选项(透传的话 executor 可能把 reduceOnly 发给交易所被 -1104 拒掉)。
    if (req->reduce_only && ch.oms_header.market == oms::Market::LINEAR)
      oms_order.option_type |= oms::REQ_OPTION_REDUCE_ONLY_ORDER;
    // req->recv_window_ms: 目前 pandora 下单不设置 recv_window, 只透传不使用
    oms.sendOrder(&ch.oms_header, &oms_order);
  } break;
  case enums::EventType::CANCEL_ORDER: {
    const shm::CancelOrder *req = (const shm::CancelOrder *)body;
    oms.cancelOrder(req->oid);
  } break;
  default:
    ERROR("account:{} invalid order msg type:{}", ch.account_str,
          (int)header->type);
    break;
  }
}

// 回报广播: OMS ResponseHeader 里的是真实账号 + venue(vendor/market) ——
// 映射表里有 "<vendor>:<market>:<账号>" 就发给全部关联的虚拟 account_id 通道
// (各通道独立 seqnum); 没有则按账号原名直发(旧行为, 直连账号)。按 venue 分开
// 是因为同一真实账号的 um/spot 通道回报不能互串。
// 策略侧按 oid(订单类)/sid(FILL/仓位)自行识别归属, 见 libnst TraderBase。
void TsCase::broadcast_rsp(const oms::ResponseHeader &header, uint8_t type,
                           const void *body, size_t body_len) {
  const std::string real_account = account_str(header);
  const auto it = real2virts_.find(
      venue_key((int)header.vendor, (int)header.market, real_account));
  if (it == real2virts_.end()) {
    send_rsp(real_account, type, body, body_len);
    return;
  }
  for (const auto &virt : it->second)
    send_rsp(virt, type, body, body_len);
}

void TsCase::send_rsp(const std::string &account_id, uint8_t type,
                      const void *body, size_t body_len) {
  auto it = order_channels_.find(account_id);
  if (it == order_channels_.end()) {
    // 其他账户(未开通道)的回报直接丢弃
    DEBUG("rsp type:{} for unknown account:{}, dropped", (int)type,
          account_id);
    return;
  }
  shm::Header *header = (shm::Header *)rsp_buf_;
  header->type = type;
  header->seqnum = it->second->rsp_seqnum++;
  memcpy(rsp_buf_ + sizeof(shm::Header), body, body_len);
  it->second->rsp_writer.write(rsp_buf_, sizeof(shm::Header) + body_len);
}

void TsCase::onOrderAcked(const oms::ResponseHeader &header,
                          const oms::OrderUpdate &msg) {
  shm::Ack ack = {msg.client_order_id, id_to_u64(msg.order_id), rsp_us(header)};
  broadcast_rsp(header,enums::EventType::ACK, &ack, sizeof(ack));
}

void TsCase::onOrderCanceled(const oms::ResponseHeader &header,
                             const oms::OrderUpdate &msg) {
  shm::Canceled cxl = {msg.client_order_id, rsp_us(header)};
  broadcast_rsp(header,enums::EventType::CANCELED, &cxl,
           sizeof(cxl));
}

void TsCase::onOrderExpired(const oms::ResponseHeader &header,
                            const oms::OrderUpdate &msg) {
  // 与 uc-mm 一致: EXPIRED 按 CANCELED 处理
  shm::Canceled cxl = {msg.client_order_id, rsp_us(header)};
  broadcast_rsp(header,enums::EventType::CANCELED, &cxl,
           sizeof(cxl));
}

void TsCase::onOrderFilled(const oms::ResponseHeader &header,
                           const oms::OrderUpdate &msg) {
  shm::Fill fill = {};
  fill.oid = msg.client_order_id;
  fill.tid = id_to_u64(msg.trade_id);
  fill.filled_price = static_cast<double>(msg.last_fill_price);
  fill.filled_size = static_cast<double>(msg.last_fill_qty);
  fill.filled = static_cast<double>(msg.filled); // pandora 提供累计成交量
  fill.side = (uint8_t)msg.side; // oms::Side 与 enums::Side 同值(BUY=0,SELL=1)
  fill.is_maker = (msg.liq == oms::Liquidity::MAKER);
  fill.update_time = rsp_us(header);
  // sid: 共享账号广播下策略靠它过滤归属(oms symbol -> sid, 带 venue 前缀,
  // 与 onPositionUpdate 同一张反查表)。查不到(非 universe 的 symbol, 例如
  // 手工单)时置 1: 任何策略的 symbol_rule_from_sid(1) 都是 NULL -> 全部忽略
  // (0 是 legacy 哨兵, 语义是"计入", 不能用)。side/is_maker 已并入
  // update_time 的 uint64 位域, 本结构与旧版不兼容, ucts/策略须同批部署。
  std::string fsym(msg.symbol, strnlen(msg.symbol, sizeof(msg.symbol)));
  std::transform(fsym.begin(), fsym.end(), fsym.begin(), ::tolower);
  const auto sit = oms_symbol_to_sid_.find(fmt::format(
      "{}:{}:{}", (int)header.vendor, (int)header.market, fsym));
  fill.sid = sit == oms_symbol_to_sid_.end() ? 1 : sit->second;
  broadcast_rsp(header,enums::EventType::FILL, &fill, sizeof(fill));
}

void TsCase::onOrderRejected(const oms::ResponseHeader &header,
                             const oms::ErrorMsg &msg) {
  // 错误码映射与 uc-mm/strat/oms_test_case.cpp 一致
  // 默认 MKT_REJECT(通用市场拒单), 不再是 OK(0): 策略收到 SENT_REJECTED 时能
  // 区分"被拒"与"无错误"。已映射的按 pandora 内部统一码(交易所无关)优先。
  shm::OrderReject rej = {msg.client_order_id, enums::ErrorCode::MKT_REJECT,
                          rsp_us(header)};
  // GTX post-only 被吃, 预期行为不打日志。优先用 pandora 的内部统一码
  // OMS_ERRNO_POST_ONLY_REJECT(-3010); 保留 -5022(合约)兼容未映射到内部码的
  // 旧版 pandora。现货 LIMIT_MAKER 被吃是 -2010 "Order would immediately match
  // and take.", 当前 pandora 把它归成通用 -4000 而非 -3010(jp001 001 现货
  // 20261023 实测), 须按 msg 识别 —— 现货 -2010 也用于余额不足, 不能只看码。
  if (msg.internal_error_code == oms::OMS_ERRNO_POST_ONLY_REJECT ||
      msg.exchange_error_code == -5022 ||
      (msg.exchange_error_code == -2010 &&
       strstr(msg.exchange_error_msg, "immediately match") != nullptr))
    rej.reason = enums::ErrorCode::MKT_REJECT_FAIL_EXECUTED_AS_MAKER;
  else {
    ERROR("account:{} new order[{}] reject: internal ec:{} exchange ec:{} "
          "internal reason:{} exchange reason:{}",
          account_str(header), msg.client_order_id, msg.internal_error_code,
          msg.exchange_error_code, msg.internal_error_msg,
          msg.exchange_error_msg);
    if (msg.internal_error_code == -3006 || msg.exchange_error_code == -2019 ||
        (msg.exchange_error_code == -2010 &&
         strstr(msg.exchange_error_msg, "insufficient balance") != nullptr))
      // pandora OMS_ERRNO_BALANCE_NOT_ENOUGH / binance 合约 -2019 "Margin is
      // insufficient" / 币安现货 -2010 "Account has insufficient balance"(现货
      // -2010 还用于 LIMIT_MAKER 被吃, 须按 msg 区分): 资金不足。策略侧据此退避,
      // 不要 ms 级重发(jp003 strat008 20260914 一秒 1625 次; jp002 strat00102
      // 20261009 现货 USDT 不够第 5 档买单, 40s 内 491 次)。
      rej.reason = enums::ErrorCode::MKT_REJECT_INSUFFICIENT_MARGIN;
    else if (msg.exchange_error_code == -1008)
      rej.reason = enums::ErrorCode::MKT_REJECT_MARKET_DOWN;
  }
  broadcast_rsp(header,enums::EventType::ORDER_REJECT, &rej,
           sizeof(rej));
}

void TsCase::onPositionUpdate(oms::PositionUpdate *resp) {
  // resp->header.size = positions 字节数(见 oms/msg.h 注释), 逐条转发。
  // universe 之外的 symbol(账户里其他持仓)直接跳过, 不打日志避免刷屏。
  // 仓位推送只来自 LINEAR(合约) executor; broadcast_rsp 按 venue 路由, 不会
  // 进同一账号的 spot 通道(现货没有仓位概念, 不广播)。
  const auto &header = resp->header;
  const int n = header.size / (int)sizeof(oms::PositionInfo);
  for (int i = 0; i < n; i++) {
    const auto &p = resp->positions[i];
    std::string sym(p.symbol, strnlen(p.symbol, sizeof(p.symbol)));
    std::transform(sym.begin(), sym.end(), sym.begin(), ::tolower);
    const auto it = oms_symbol_to_sid_.find(fmt::format(
        "{}:{}:{}", (int)header.vendor, (int)header.market, sym));
    if (it == oms_symbol_to_sid_.end())
      continue;
    const double pos = static_cast<double>(p.position_amt);
    shm::PositionUpdate pu = {it->second, pos};
    broadcast_rsp(header, enums::EventType::POSITION_UPDATE, &pu, sizeof(pu));
    // 仓位推送频率很高(每笔成交/每次结算都推), 逐条打日志会淹没 ts.log;
    // 策略侧收到后自己会做对账并在不一致时告警, 这里不再打。
    // INFO("position update account:{} {} sid:{} pos:{}", acc, sym,
    //      it->second, pos);
  }
}

void TsCase::onCancelRejected(const oms::ResponseHeader &header,
                              const oms::ErrorMsg &msg) {
  shm::CancelReject rej = {msg.client_order_id, enums::ErrorCode::MKT_REJECT,
                           rsp_us(header)}; // 默认 MKT_REJECT, 见 onOrderRejected
  // 订单不存在(多为已成交/已撤/回报丢失): 用 pandora 的内部统一码 -3005
  // "order not found" 判定 —— 交易所无关, 不必逐个维护各交易所原始码。
  // (实测 jp004: 全部 3260 次 not-found 拒单 internal ec 都是 -3005, 而旧代码
  //  只认 binance -2011, 策略侧 reason 恒为 0 无法据此清理本地残单。)
  if (msg.internal_error_code == -3005)
    rej.reason = enums::ErrorCode::CXL_REJECT_ORDER_NOT_FOUND;
  else {
    if (msg.exchange_error_code == -1008)
      rej.reason = enums::ErrorCode::MKT_REJECT_MARKET_DOWN;
    ERROR("account:{} cxl order[{}] reject: internal ec:{} exchange ec:{} "
          "internal reason:{} exchange reason:{}",
          account_str(header), msg.client_order_id, msg.internal_error_code,
          msg.exchange_error_code, msg.internal_error_msg,
          msg.exchange_error_msg);
  }
  broadcast_rsp(header,enums::EventType::CANCEL_REJECT, &rej,
           sizeof(rej));
}

void TsCase::onUnifiedErrorResp(const oms::ResponseHeader &header,
                                const oms::ErrorMsg &msg) {
  ERROR("account:{} unified error[{}]: internal ec:{} exchange ec:{} "
        "internal reason:{} exchange reason:{}",
        account_str(header), msg.client_order_id, msg.internal_error_code,
        msg.exchange_error_code, msg.internal_error_msg,
        msg.exchange_error_msg);
}

void TsCase::onMdLoaderEnd() { INFO("onMdLoaderEnd"); }
