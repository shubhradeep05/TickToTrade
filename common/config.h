// key = value config parser with # comments, typed getters, and a dump of every value used.
// Start-up only (allocates freely).
#pragma once
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <map>
#include <stdexcept>
#include <string>
#include <vector>

namespace ttt {

class Config {
public:
    Config() = default;
    static Config load(const std::string& path) {
        Config c; c.path_ = path;
        std::ifstream f(path);
        if (!f) throw std::runtime_error("cannot open config: " + path);
        std::string line;
        while (std::getline(f, line)) c.parse_line(line);
        return c;
    }
    // "key=value" overrides from the command line (applied after the file).
    void parse_line(const std::string& raw) {
        std::string line = raw;
        auto hash = line.find('#');
        if (hash != std::string::npos) line = line.substr(0, hash);
        auto eq = line.find('=');
        if (eq == std::string::npos) return;
        std::string k = trim(line.substr(0, eq)), v = trim(line.substr(eq + 1));
        if (!k.empty()) kv_[k] = v;
    }
    void set(const std::string& k, const std::string& v) { kv_[k] = v; }
    bool has(const std::string& k) const { return kv_.count(k) != 0; }

    std::string get_str(const std::string& k, const std::string& def = "") const {
        auto it = kv_.find(k);
        std::string v = it == kv_.end() ? def : it->second;
        used_[k] = v; return v;
    }
    int64_t get_int(const std::string& k, int64_t def = 0) const {
        auto it = kv_.find(k);
        int64_t v = it == kv_.end() ? def : std::strtoll(it->second.c_str(), nullptr, 0);
        used_[k] = std::to_string(v); return v;
    }
    double get_double(const std::string& k, double def = 0.0) const {
        auto it = kv_.find(k);
        double v = it == kv_.end() ? def : std::strtod(it->second.c_str(), nullptr);
        used_[k] = std::to_string(v); return v;
    }
    bool get_bool(const std::string& k, bool def = false) const {
        auto it = kv_.find(k);
        bool v = def;
        if (it != kv_.end()) v = (it->second == "1" || it->second == "true" || it->second == "yes" || it->second == "on");
        used_[k] = v ? "1" : "0"; return v;
    }
    // Comma separated list.
    std::vector<std::string> get_list(const std::string& k, const std::string& def = "") const {
        std::string s = get_str(k, def);
        std::vector<std::string> out; std::string cur;
        for (char ch : s) {
            if (ch == ',') { if (!trim(cur).empty()) out.push_back(trim(cur)); cur.clear(); }
            else cur += ch;
        }
        if (!trim(cur).empty()) out.push_back(trim(cur));
        return out;
    }
    // Everything that was read, in key order (goes into the log for reproducibility).
    std::string dump_used() const {
        std::string s;
        for (auto& [k, v] : used_) s += k + " = " + v + "\n";
        return s;
    }
    static std::string trim(const std::string& s) {
        size_t a = s.find_first_not_of(" \t\r\n"), b = s.find_last_not_of(" \t\r\n");
        return a == std::string::npos ? "" : s.substr(a, b - a + 1);
    }

private:
    std::string path_;
    std::map<std::string, std::string> kv_;
    mutable std::map<std::string, std::string> used_;
};

// Loads `--config <file>` then any `key=value` args. Unknown positional args are returned.
inline Config config_from_args(int argc, char** argv, std::vector<std::string>* rest = nullptr) {
    Config c;
    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        if (a == "--config" && i + 1 < argc) {
            Config f = Config::load(argv[++i]);
            c = f;
        }
    }
    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        if (a == "--config") { ++i; continue; }
        if (a.find('=') != std::string::npos && a.rfind("--", 0) != 0) c.parse_line(a);
        else if (rest) rest->push_back(a);
    }
    return c;
}

}  // namespace ttt
