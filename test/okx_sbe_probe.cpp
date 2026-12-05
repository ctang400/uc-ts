// OKX SBE trades 探针(hack 验证用): 直接用 pandora 交易所层 Agent 建一条
// /ws/v5/public-sbe 连接, 登录后订阅 trades(合并版), 解码 TradesChannelEvent
// (template 1005, okx_sbe_1_0.xml) 并逐条打印。不经 pandora md 层, 不下单。
// 用法: okx_sbe_probe <ucts cfg> <seconds> <instIdCode> [instIdCode ...]
// 凭据取 cfg prod.venues 中 vendor=4 market=1 的第一个 account, 不打印。
#include "exchange/exchange.h"
#include "utils/config_helper.h"
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <string>
#include <thread>
#include <vector>

#pragma pack(push, 1)
struct SbeHeader {
  uint16_t blockLength, templateId, schemaId, version;
};
struct SbeTrade { // TradesChannelEvent id=1005
  int64_t instIdCode, tsUs, outTime, seqId, pxMantissa, szMantissa, tradeId;
  int16_t count;
  int8_t side; // 0 SELL 1 BUY
  int8_t pxExponent, szExponent;
  int8_t source;
};
#pragma pack(pop)

static int64_t now_ns() {
  timespec ts;
  clock_gettime(CLOCK_REALTIME, &ts);
  return ts.tv_sec * 1000000000LL + ts.tv_nsec;
}

int main(int argc, char **argv) {
  if (argc < 4) {
    fprintf(stderr, "usage: %s <cfg> <secs> <instIdCode>...\n", argv[0]);
    return 1;
  }
  const double secs = atof(argv[2]);
  std::vector<int64_t> codes;
  for (int i = 3; i < argc; i++)
    codes.push_back(atoll(argv[i]));

  auto *helper = utils::ConfigHelper::getInstance();
  if (!helper->init(argv[1])) {
    fprintf(stderr, "cfg init failed\n");
    return 1;
  }
  std::string key, secret, pass;
  int line = 0;
  const auto &venues = helper->getSetting("prod.venues");
  for (int i = 0; i < venues.getLength(); i++) {
    const int vendor = venues[i]["vendor"], market = venues[i]["market"];
    if (vendor != 4 || market != 1)
      continue;
    venues[i].lookupValue("line", line);
    const auto &acc = venues[i]["accounts"][0];
    acc.lookupValue("api_key", key);
    acc.lookupValue("api_secret", secret);
    acc.lookupValue("passphrase", pass);
    break;
  }
  if (key.empty()) {
    fprintf(stderr, "no okx linear account in cfg\n");
    return 1;
  }
  printf("# okx linear venue found, line=%d, key len=%zu\n", line, key.size());

  auto *profiles = Exchange::Profiles::create({});
  Exchange::Agent agent(*profiles);
  // Agent 自身不起线程: join_worker1/2 即 worker 循环本体, 需调用方各给一个线程
  std::thread w1([&] { agent.join_worker1(); });
  std::thread w2([&] { agent.join_worker2(); });
  Exchange::Okx::LineConfig lc;
  lc.type = line == 1 ? Exchange::Okx::LineConfig::Type::Colo
                      : Exchange::Okx::LineConfig::Type::Normal;
  const auto sid = agent.okx_new_sbe_stream(lc, key, secret, pass);
  printf("# sbe session id=%zu\n", (size_t)sid);
  fflush(stdout);

  const int64_t t_end = now_ns() + (int64_t)(secs * 1e9);
  uint64_t n_trade = 0, n_other_tpl = 0;
  const bool sub_on_connect = getenv("SUB_ON_CONNECT") != nullptr;
  Exchange::Event ev;
  while (now_ns() < t_end) {
    if (!agent.recv(ev))
      continue;
    const int64_t lt = now_ns();
    switch (ev.type) {
    case Exchange::Event::Type::Session_Connected:
      printf("# %ld connected sid=%zu\n", lt, (size_t)ev.sessionId);
      if (sub_on_connect)
        for (size_t i = 0; i < codes.size(); i++) {
          Exchange::Okx::SBE::Subscribe::Req req;
          req.customReqId = 2000 + i;
          req.channel = "trades";
          req.instIdCode = codes[i];
          agent.send(sid, req);
        }
      break;
    case Exchange::Event::Type::Session_Disconnected:
      printf("# %ld disconnected sid=%zu\n", lt, (size_t)ev.sessionId);
      break;
    case Exchange::Event::Type::Okx_LogonSuccessful: {
      printf("# %ld logon ok, subscribing %zu codes\n", lt, codes.size());
      for (size_t i = 0; i < codes.size(); i++) {
        Exchange::Okx::SBE::Subscribe::Req req;
        req.customReqId = 1000 + i;
        req.channel = "trades";
        req.instIdCode = codes[i];
        agent.send(sid, req);
      }
    } break;
    case Exchange::Event::Type::Okx_LogonFailed:
      printf("# %ld logon FAILED\n", lt);
      break;
    case Exchange::Event::Type::Okx_Error: {
      const auto *e = (const Exchange::Okx::Error *)ev.data;
      printf("# %ld okx error code=%s msg=%s\n", lt, e->code.c_str(),
             e->msg.c_str());
    } break;
    case Exchange::Event::Type::Okx_SBE_Push: {
      const auto *p = (const Exchange::Okx::SBE::Push *)ev.data;
      if (p->len < sizeof(SbeHeader))
        break;
      SbeHeader h;
      memcpy(&h, p->buf, sizeof(h));
      if (h.templateId != 1005 || p->len < sizeof(SbeHeader) + sizeof(SbeTrade)) {
        if (n_other_tpl++ < 5)
          printf("# %ld sbe tpl=%u block=%u len=%zu\n", lt, h.templateId,
                 h.blockLength, p->len);
        break;
      }
      SbeTrade t;
      memcpy(&t, p->buf + sizeof(SbeHeader), sizeof(t));
      n_trade++;
      printf("T %ld %ld %ld %ld %ld %ld %d %d %.10g %.10g %d\n", lt,
             (long)t.instIdCode, (long)t.tsUs, (long)t.outTime, (long)t.seqId,
             (long)t.tradeId, (int)t.count, (int)t.side,
             t.pxMantissa * std::pow(10.0, t.pxExponent),
             t.szMantissa * std::pow(10.0, t.szExponent), (int)t.source);
    } break;
    default:
      printf("# %ld event type=%d fmt=%d\n", lt, (int)ev.type, (int)ev.format);
      break;
    }
    agent.free(ev);
    if (n_trade < 3)
      fflush(stdout);
  }
  printf("# done trades=%lu other_tpl=%lu\n", n_trade, n_other_tpl);
  fflush(stdout);
  agent.stop();
  w1.join();
  w2.join();
  return 0;
}
