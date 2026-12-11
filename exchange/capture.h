// Packet capture file format shared by moldcap, replayer, exchange replay and the backtester:
//   repeated [uint64 capture_ns][uint16 len][len bytes of a MoldUDP64 packet]  (little-endian)
#pragma once
#include <cstdint>
#include <cstdio>
#include <string>
#include <vector>

namespace ttt {

class CaptureWriter {
public:
    bool open(const std::string& path) { f_ = std::fopen(path.c_str(), "wb"); return f_ != nullptr; }
    void write(uint64_t ns, const uint8_t* p, uint16_t len) {
        if (!f_) return;
        std::fwrite(&ns, 8, 1, f_); std::fwrite(&len, 2, 1, f_); std::fwrite(p, 1, len, f_);
        ++packets_;
    }
    void flush() { if (f_) std::fflush(f_); }
    void close() { if (f_) { std::fclose(f_); f_ = nullptr; } }
    uint64_t packets() const { return packets_; }
    ~CaptureWriter() { close(); }
private:
    std::FILE* f_ = nullptr;
    uint64_t packets_ = 0;
};

class CaptureReader {
public:
    bool open(const std::string& path) { f_ = std::fopen(path.c_str(), "rb"); return f_ != nullptr; }
    // Returns false at EOF or on a truncated record.
    bool next(uint64_t& ns, std::vector<uint8_t>& pkt) {
        uint16_t len;
        if (std::fread(&ns, 8, 1, f_) != 1 || std::fread(&len, 2, 1, f_) != 1) return false;
        pkt.resize(len);
        return len == 0 || std::fread(pkt.data(), 1, len, f_) == len;
    }
    void rewind() { if (f_) std::fseek(f_, 0, SEEK_SET); }
    void close() { if (f_) { std::fclose(f_); f_ = nullptr; } }
    ~CaptureReader() { close(); }
private:
    std::FILE* f_ = nullptr;
};

}  // namespace ttt
