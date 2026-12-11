// Symbol list from config: "symbols = ALPHA:150.00, BRAVO:42.10, ...". Locate = 1..N in order.
#pragma once
#include <cstdint>
#include <cstdlib>
#include <string>
#include <vector>

#include "common/config.h"

namespace ttt {

struct SymbolDef { std::string name; uint32_t price; };  // price in 1/10000 dollars

inline uint32_t parse_price(const std::string& s) {
    double d = std::strtod(s.c_str(), nullptr);
    return uint32_t(d * 10000.0 + 0.5);
}

inline std::vector<SymbolDef> load_symbols(const Config& c) {
    std::vector<SymbolDef> out;
    for (auto& item : c.get_list("symbols", "ALPHA:150.00,BRAVO:42.10,CHRLY:310.55,DELTA:77.00,ECHOO:12.34,FXTRT:220.00,GOLFF:95.50,HOTEL:501.25")) {
        auto c2 = item.find(':');
        if (c2 == std::string::npos) out.push_back({item, 1000000});
        else out.push_back({item.substr(0, c2), parse_price(item.substr(c2 + 1))});
    }
    return out;
}

}  // namespace ttt
