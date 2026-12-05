// 核对 pandora Profiles 里 OKX LINEAR 的 inst_id_code / quanto_multiplier(ctVal)
#include "exchange/exchange.h"
#include <cstdio>
int main(int argc, char **argv) {
  auto *profiles = Exchange::Profiles::create(
      {{Exchange::Vendor::OKX, Exchange::Market::LINEAR}});
  const auto &p = profiles->get(Exchange::Vendor::OKX, Exchange::Market::LINEAR);
  for (int i = 1; i < argc; i++) {
    try {
      const auto &s = p.getSymbolInfo(argv[i]);
      printf("%s code=%d quanto=%.10g step=%.10g min_qty=%.10g tick=%.10g\n",
             argv[i], s.inst_id_code, static_cast<double>(s.quanto_multiplier),
             static_cast<double>(s.step_size), static_cast<double>(s.min_qty),
             static_cast<double>(s.tick_size));
    } catch (const std::exception &e) {
      printf("%s EXC %s\n", argv[i], e.what());
    }
  }
  return 0;
}
