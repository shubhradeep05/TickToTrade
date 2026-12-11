// Stage 1 tests: golden bytes written by hand from the spec tables, random round trips,
// MoldUDP64 packet edges, SoupBinTCP framing under arbitrary chunking.
#define TTT_TEST_MAIN
#include "common/test.h"

#include <memory>
#include <string>
#include <vector>

#include "common/rng.h"
#include "protocol/itch.h"
#include "protocol/moldudp64.h"
#include "protocol/ouch_lite.h"
#include "protocol/snapshot.h"
#include "protocol/soupbintcp.h"

using namespace ttt;

static std::vector<uint8_t> hex(const std::string& s) {
    std::vector<uint8_t> v; int hi = -1;
    for (char c : s) {
        int d = (c >= '0' && c <= '9') ? c - '0' : (c >= 'A' && c <= 'F') ? c - 'A' + 10 : (c >= 'a' && c <= 'f') ? c - 'a' + 10 : -1;
        if (d < 0) continue;
        if (hi < 0) hi = d; else { v.push_back(uint8_t(hi * 16 + d)); hi = -1; }
    }
    return v;
}
static bool bytes_eq(const uint8_t* a, const std::vector<uint8_t>& b, size_t n) {
    return n == b.size() && std::memcmp(a, b.data(), n) == 0;
}

// Captures whatever the decoder dispatched.
struct Cap {
    char got = 0;
    itch::SystemEvent s; itch::StockDirectory r; itch::AddOrder a; itch::OrderExecuted e; itch::OrderCancel x;
    itch::OrderDelete d; itch::OrderReplace u; itch::Trade p; itch::AddOrderMpid f; itch::OrderExecutedWithPrice c;
    int unknown = 0;
    void on(const itch::SystemEvent& m) { got = 'S'; s = m; }
    void on(const itch::StockDirectory& m) { got = 'R'; r = m; }
    void on(const itch::AddOrder& m) { got = 'A'; a = m; }
    void on(const itch::AddOrderMpid& m) { got = 'F'; f = m; }
    void on(const itch::OrderExecuted& m) { got = 'E'; e = m; }
    void on(const itch::OrderExecutedWithPrice& m) { got = 'C'; c = m; }
    void on(const itch::OrderCancel& m) { got = 'X'; x = m; }
    void on(const itch::OrderDelete& m) { got = 'D'; d = m; }
    void on(const itch::OrderReplace& m) { got = 'U'; u = m; }
    void on(const itch::Trade& m) { got = 'P'; p = m; }
    void on_unknown(const uint8_t*, size_t) { ++unknown; }
};

TEST(itch_golden_add_order) {
    // A | locate 0001 | tracking 0000 | ts 123456789ABC | ref 2A | 'B' | 100 | "ALPHA   " | 150.0000
    auto g = hex("41 0001 0000 123456789ABC 000000000000002A 42 00000064 414C504841202020 0016E360");
    itch::AddOrder m; m.locate = 1; m.ts = 0x123456789ABCULL; m.ref = 42; m.side = 'B'; m.shares = 100;
    m.stock = itch::Stock::from("ALPHA"); m.price = 1500000;
    uint8_t o[64]; size_t n = itch::encode(m, o);
    CHECK(bytes_eq(o, g, n));
    Cap c; CHECK_EQ(itch::decode(g.data(), g.size(), c), size_t(36));
    CHECK_EQ(c.got, 'A'); CHECK_EQ(c.a.ref, 42ULL); CHECK_EQ(c.a.ts, 0x123456789ABCULL);
    CHECK_EQ(c.a.price, 1500000u); CHECK(c.a.stock.view() == "ALPHA"); CHECK_EQ(c.a.locate, 1);
}

TEST(itch_golden_others) {
    uint8_t o[64]; Cap c;
    // System event 'Q'
    itch::SystemEvent s; s.ts = 1; s.event_code = 'Q';
    CHECK(bytes_eq(o, hex("53 0000 0000 000000000001 51"), itch::encode(s, o)));
    // Executed: ref 7, 300 shares, match 9
    itch::OrderExecuted e; e.locate = 2; e.ts = 5; e.ref = 7; e.shares = 300; e.match = 9;
    CHECK(bytes_eq(o, hex("45 0002 0000 000000000005 0000000000000007 0000012C 0000000000000009"), itch::encode(e, o)));
    // Cancel: ref 7, 50 shares
    itch::OrderCancel x; x.locate = 2; x.ts = 5; x.ref = 7; x.shares = 50;
    CHECK(bytes_eq(o, hex("58 0002 0000 000000000005 0000000000000007 00000032"), itch::encode(x, o)));
    // Delete
    itch::OrderDelete d; d.locate = 3; d.ts = 6; d.ref = 0x0102030405060708ULL;
    CHECK(bytes_eq(o, hex("44 0003 0000 000000000006 0102030405060708"), itch::encode(d, o)));
    // Replace 7 -> 8, 200 @ 42.10
    itch::OrderReplace u; u.locate = 2; u.ts = 5; u.orig_ref = 7; u.new_ref = 8; u.shares = 200; u.price = 421000;
    CHECK(bytes_eq(o, hex("55 0002 0000 000000000005 0000000000000007 0000000000000008 000000C8 00066C88"), itch::encode(u, o)));
    CHECK_EQ(itch::decode(o, 35, c), size_t(35)); CHECK_EQ(c.got, 'U'); CHECK_EQ(c.u.new_ref, 8ULL);
    // Trade
    itch::Trade p; p.locate = 1; p.ts = 1; p.ref = 0; p.side = 'S'; p.shares = 10; p.stock = itch::Stock::from("BRAVO");
    p.price = 100; p.match = 3;
    CHECK(bytes_eq(o, hex("50 0001 0000 000000000001 0000000000000000 53 0000000A 425241564F202020 00000064 0000000000000003"),
                   itch::encode(p, o)));
    // Stock directory
    itch::StockDirectory r; r.locate = 1; r.stock = itch::Stock::from("ALPHA");
    CHECK(bytes_eq(o, hex("52 0001 0000 000000000000 414C504841202020 51 4E 00000064 4E 43 5A20 54 4E 4E 31 4E 00000000 4E"),
                   itch::encode(r, o)));
    CHECK_EQ(itch::decode(o, 39, c), size_t(39)); CHECK_EQ(c.got, 'R'); CHECK_EQ(c.r.round_lot, 100u);
}

TEST(itch_f_and_c_messages) {
    uint8_t o[64]; Cap c;
    itch::AddOrderMpid f; f.ref = 5; f.shares = 10; f.price = 100; std::memcpy(f.attribution, "NSDQ", 4);
    CHECK_EQ(itch::encode(f, o), size_t(40));
    CHECK_EQ(itch::decode(o, 40, c), size_t(40)); CHECK_EQ(c.got, 'F'); CHECK_EQ(c.f.ref, 5ULL);
    itch::OrderExecutedWithPrice x; x.ref = 5; x.shares = 3; x.price = 777; x.printable = 'N';
    CHECK_EQ(itch::encode(x, o), size_t(36));
    CHECK_EQ(itch::decode(o, 36, c), size_t(36)); CHECK_EQ(c.got, 'C'); CHECK_EQ(c.c.price, 777u);
    // A handler without on(F) receives it as an AddOrder.
    struct OnlyA { int n = 0; void on(const itch::AddOrder& a) { n += int(a.shares); } } h;
    itch::encode(f, o); CHECK_EQ(itch::decode(o, 40, h), size_t(40)); CHECK_EQ(h.n, 10);
}

TEST(itch_short_and_unknown) {
    uint8_t o[64]; Cap c;
    itch::AddOrder a; size_t n = itch::encode(a, o);
    for (size_t k = 0; k < n; ++k) CHECK_EQ(itch::decode(o, k, c), size_t(0));
    o[0] = 'Z'; CHECK_EQ(itch::decode(o, 36, c), size_t(0)); CHECK(c.unknown > 0);
}

TEST(itch_random_roundtrip) {
    Rng r(1); uint8_t o[64]; Cap c; bool ok = true;
    for (int i = 0; i < 1000000 && ok; ++i) {
        uint64_t ts = r.next() & 0xFFFFFFFFFFFFULL;
        switch (r.below(5)) {
            case 0: { itch::AddOrder m; m.locate = uint16_t(r.next()); m.ts = ts; m.ref = r.next(); m.side = r.chance(.5) ? 'B' : 'S';
                      m.shares = uint32_t(r.next()); m.price = uint32_t(r.next()); m.stock = itch::Stock::from("XYZ");
                      size_t n = itch::encode(m, o); itch::decode(o, n, c);
                      ok = c.got == 'A' && c.a.ref == m.ref && c.a.ts == ts && c.a.shares == m.shares && c.a.price == m.price && c.a.side == m.side && c.a.locate == m.locate; break; }
            case 1: { itch::OrderExecuted m; m.ts = ts; m.ref = r.next(); m.shares = uint32_t(r.next()); m.match = r.next();
                      size_t n = itch::encode(m, o); itch::decode(o, n, c);
                      ok = c.got == 'E' && c.e.ref == m.ref && c.e.shares == m.shares && c.e.match == m.match; break; }
            case 2: { itch::OrderCancel m; m.ts = ts; m.ref = r.next(); m.shares = uint32_t(r.next());
                      size_t n = itch::encode(m, o); itch::decode(o, n, c); ok = c.got == 'X' && c.x.ref == m.ref && c.x.shares == m.shares; break; }
            case 3: { itch::OrderDelete m; m.ts = ts; m.ref = r.next(); size_t n = itch::encode(m, o); itch::decode(o, n, c);
                      ok = c.got == 'D' && c.d.ref == m.ref && c.d.ts == ts; break; }
            case 4: { itch::OrderReplace m; m.ts = ts; m.orig_ref = r.next(); m.new_ref = r.next(); m.shares = uint32_t(r.next()); m.price = uint32_t(r.next());
                      size_t n = itch::encode(m, o); itch::decode(o, n, c);
                      ok = c.got == 'U' && c.u.orig_ref == m.orig_ref && c.u.new_ref == m.new_ref && c.u.price == m.price && c.u.shares == m.shares; break; }
        }
    }
    CHECK(ok);
}

TEST(mold_packet_roundtrip) {
    mold::PacketBuilder b; b.reset(mold::Session::from("20261130A"), 1);
    // empty packet -> count 0 would be a heartbeat; we only test heartbeat helper
    auto hb = b.heartbeat();
    mold::PacketView v; CHECK(v.parse(hb.data(), hb.size())); CHECK(v.is_heartbeat()); CHECK_EQ(v.seq, 1ULL);
    CHECK(v.session == mold::Session::from("20261130A"));
    // one message
    uint8_t m[36]; itch::AddOrder a; a.ref = 1; itch::encode(a, m);
    CHECK(b.try_append(m, 36));
    auto p1 = b.finish();
    CHECK_EQ(p1.size(), size_t(20 + 2 + 36));
    CHECK(v.parse(p1.data(), p1.size())); CHECK_EQ(v.count, 1); CHECK_EQ(v.seq, 1ULL);
    int seen = 0; CHECK(v.for_each([&](uint64_t s, const uint8_t* p, uint16_t l) { CHECK_EQ(s, 1ULL); CHECK_EQ(l, 36); CHECK(p[0] == 'A'); ++seen; }));
    CHECK_EQ(seen, 1);
    CHECK_EQ(b.next_seq(), 2ULL);
    // max messages
    int n = 0; while (b.try_append(m, 36)) ++n;
    CHECK_EQ(n, int((mold::kMaxPacket - 20) / 38));
    auto p2 = b.finish();
    CHECK(p2.size() <= mold::kMaxPacket);
    CHECK(v.parse(p2.data(), p2.size())); CHECK_EQ(v.seq, 2ULL); CHECK_EQ(int(v.count), n);
    uint64_t last = 0; CHECK(v.for_each([&](uint64_t s, const uint8_t*, uint16_t) { last = s; }));
    CHECK_EQ(last, uint64_t(1 + n));
    CHECK_EQ(b.next_seq(), uint64_t(2 + n));
    auto eos = b.end_of_session(); CHECK(v.parse(eos.data(), eos.size())); CHECK(v.is_end_of_session()); CHECK_EQ(v.seq, uint64_t(2 + n));
}

TEST(mold_truncated_rejected) {
    mold::PacketBuilder b; b.reset(mold::Session::from("S"), 10);
    uint8_t m[36] = {'A'};
    for (int i = 0; i < 5; ++i) b.try_append(m, 36);
    auto p = b.finish();
    std::vector<uint8_t> copy(p.begin(), p.end());
    mold::PacketView v;
    for (size_t cut = 0; cut < copy.size(); ++cut) {
        std::vector<uint8_t> t(copy.begin(), copy.begin() + long(cut));  // exact-size heap buffer: ASan catches overreads
        if (!v.parse(t.data(), t.size())) { CHECK(cut < 20); continue; }
        CHECK(!v.valid());
    }
    // Impossible length field
    copy[20] = 0xFF; copy[21] = 0xFF;
    CHECK(v.parse(copy.data(), copy.size())); CHECK(!v.valid());
}

TEST(mold_request_roundtrip) {
    mold::Request r{mold::Session::from("20261130A"), 123456789, 1000};
    uint8_t o[20]; CHECK_EQ(mold::encode(r, o), size_t(20));
    CHECK(bytes_eq(o, hex("3230323631313330 4120 00000000075BCD15 03E8"), 20));
    mold::Request d; CHECK(mold::decode(o, 20, d)); CHECK_EQ(d.seq, 123456789ULL); CHECK_EQ(d.count, 1000);
    CHECK(!mold::decode(o, 19, d));
}

TEST(soup_ascii_numbers) {
    uint8_t b[20];
    soup::format_ascii_u64(b, 20, 0); CHECK(std::memcmp(b, "                   0", 20) == 0);
    soup::format_ascii_u64(b, 20, 1234); CHECK(std::memcmp(b, "                1234", 20) == 0);
    bool ok; CHECK_EQ(soup::parse_ascii_u64(b, 20, &ok), 1234ULL); CHECK(ok);
    soup::format_ascii_u64(b, 20, 18446744073709551615ULL); CHECK_EQ(soup::parse_ascii_u64(b, 20, &ok), 18446744073709551615ULL);
    std::memcpy(b, "      12 34         ", 20); soup::parse_ascii_u64(b, 20, &ok); CHECK(!ok);
    std::memcpy(b, "               12x34", 20); soup::parse_ascii_u64(b, 20, &ok); CHECK(!ok);
}

TEST(soup_golden_login) {
    uint8_t o[64];
    size_t n = soup::encode_login(o, "CLA001", "pass", "", 1);
    CHECK_EQ(n, size_t(49));
    CHECK(bytes_eq(o, hex("002F 4C 434C41303031 70617373202020202020 20202020202020202020 2020202020202020202020202020202020202031"), n));
    soup::LoginRequest lr; CHECK(soup::decode_login(o + 3, 46, lr)); CHECK_EQ(lr.seq, 1ULL);
    CHECK(std::memcmp(lr.user, "CLA001", 6) == 0);
    char sess[10]; std::memcpy(sess, "20261130A ", 10);
    n = soup::encode_login_accepted(o, sess, 77); CHECK_EQ(n, size_t(33));
    CHECK(bytes_eq(o, hex("001F 41 32303236313133304120 2020202020202020202020202020202020203737"), n));
}

struct Collect {
    std::vector<std::pair<char, std::vector<uint8_t>>> got;
    void on_packet(char t, const uint8_t* p, size_t n) { got.push_back({t, std::vector<uint8_t>(p, p + n)}); }
};

TEST(soup_frame_reader_random_chunks) {
    Rng r(5);
    std::vector<uint8_t> stream;
    std::vector<std::pair<char, std::vector<uint8_t>>> sent;
    uint8_t o[4096];
    for (int i = 0; i < 100000; ++i) {
        std::vector<uint8_t> payload(r.below(80));
        for (auto& b : payload) b = uint8_t(r.next());
        char type = "SUHRZ+"[r.below(6)];
        size_t n = soup::put_header(o, type, payload.size());
        if (!payload.empty()) std::memcpy(o + n, payload.data(), payload.size());
        stream.insert(stream.end(), o, o + n + payload.size());
        sent.push_back({type, payload});
    }
    auto fr = std::make_unique<soup::FrameReader<65536>>();
    Collect c;
    size_t pos = 0;
    while (pos < stream.size()) {
        size_t chunk = r.chance(0.2) ? 1 : 1 + r.below(3000);  // single bytes and big chunks
        if (pos + chunk > stream.size()) chunk = stream.size() - pos;
        REQUIRE(fr->feed(stream.data() + pos, chunk, c));
        pos += chunk;
    }
    REQUIRE(c.got.size() == sent.size());
    bool same = true;
    for (size_t i = 0; i < sent.size(); ++i) same = same && c.got[i] == sent[i];
    CHECK(same);
    CHECK_EQ(fr->buffered(), size_t(0));
}

TEST(soup_frame_reader_rejects_oversize) {
    auto fr = std::make_unique<soup::FrameReader<65536>>();
    Collect c;
    uint8_t bad[3] = {0xFF, 0xFF, 'S'};
    CHECK(!fr->feed(bad, 3, c));
    CHECK(fr->error());
    uint8_t zero[2] = {0, 0};
    fr->reset(); CHECK(!fr->feed(zero, 2, c));
}

struct OCap {
    char got = 0; ouch::EnterOrder o; ouch::CancelOrder x; ouch::ReplaceOrder u;
    ouch::Accepted a; ouch::Replaced r; ouch::Executed e; ouch::Canceled c; ouch::Rejected j; ouch::SystemEvent s;
    void on(const ouch::EnterOrder& m) { got = 'O'; o = m; }
    void on(const ouch::CancelOrder& m) { got = 'X'; x = m; }
    void on(const ouch::ReplaceOrder& m) { got = 'u'; u = m; }
    void on(const ouch::Accepted& m) { got = 'A'; a = m; }
    void on(const ouch::Replaced& m) { got = 'U'; r = m; }
    void on(const ouch::Executed& m) { got = 'E'; e = m; }
    void on(const ouch::Canceled& m) { got = 'C'; c = m; }
    void on(const ouch::Rejected& m) { got = 'J'; j = m; }
    void on(const ouch::SystemEvent& m) { got = 'S'; s = m; }
};

TEST(ouch_golden_and_roundtrip) {
    uint8_t o[80]; OCap c;
    ouch::EnterOrder e; e.token = ouch::Token::from("C1000000000A3F"); e.side = 'S'; e.shares = 200;
    e.stock = itch::Stock::from("BRAVO"); e.price = 421000; e.tif = ouch::kTifIoc;
    size_t n = ouch::encode(e, o);
    CHECK(bytes_eq(o, hex("4F 43313030303030303030304133 46 53 000000C8 425241564F202020 00066C88 00000000"), n));
    CHECK_EQ(ouch::decode_inbound(o, n, c), size_t(36)); CHECK_EQ(c.got, 'O'); CHECK(c.o.token == e.token); CHECK_EQ(c.o.tif, 0u);

    ouch::ReplaceOrder rp; rp.existing = ouch::Token::from("A"); rp.replacement = ouch::Token::from("B"); rp.shares = 5; rp.price = 100;
    n = ouch::encode(rp, o); CHECK_EQ(n, size_t(37)); CHECK_EQ(ouch::decode_inbound(o, n, c), size_t(37)); CHECK_EQ(c.got, 'u');
    CHECK(c.u.replacement == rp.replacement);
    ouch::CancelOrder cx; cx.token = ouch::Token::from("A"); n = ouch::encode(cx, o); CHECK_EQ(ouch::decode_inbound(o, n, c), size_t(19));

    ouch::Accepted a; a.ts = 99; a.token = e.token; a.side = 'B'; a.shares = 100; a.stock = itch::Stock::from("ALPHA");
    a.price = 1500000; a.tif = ouch::kTifDay; a.ref = 12345; a.state = 'L';
    n = ouch::encode(a, o); CHECK_EQ(n, size_t(53));
    CHECK(bytes_eq(o, hex("41 0000000000000063 43313030303030303030304133 46 42 00000064 414C504841202020 0016E360 0001869F 0000000000003039 4C"), n));
    CHECK_EQ(ouch::decode_outbound(o, n, c), size_t(53)); CHECK_EQ(c.a.ref, 12345ULL); CHECK_EQ(c.a.tif, 99999u);

    ouch::Replaced r; static_cast<ouch::Accepted&>(r) = a; r.previous = ouch::Token::from("OLD");
    n = ouch::encode(r, o); CHECK_EQ(n, size_t(67)); CHECK_EQ(ouch::decode_outbound(o, n, c), size_t(67));
    CHECK_EQ(c.got, 'U'); CHECK(c.r.previous == r.previous); CHECK_EQ(c.r.ref, 12345ULL);
    ouch::Executed ex; ex.ts = 1; ex.token = e.token; ex.shares = 7; ex.price = 8; ex.liquidity = 'R'; ex.match = 9;
    n = ouch::encode(ex, o);
    CHECK(bytes_eq(o, hex("45 0000000000000001 43313030303030303030304133 46 00000007 00000008 52 0000000000000009"), n));
    CHECK_EQ(ouch::decode_outbound(o, n, c), size_t(40)); CHECK_EQ(c.e.liquidity, 'R');
    ouch::Canceled cn; cn.token = e.token; cn.decrement = 3; cn.reason = 'I'; n = ouch::encode(cn, o);
    CHECK_EQ(ouch::decode_outbound(o, n, c), size_t(28)); CHECK_EQ(c.c.reason, 'I'); CHECK_EQ(c.c.decrement, 3u);
    ouch::Rejected j; j.token = e.token; j.reason = 'D'; n = ouch::encode(j, o);
    CHECK_EQ(ouch::decode_outbound(o, n, c), size_t(24)); CHECK_EQ(c.j.reason, 'D');
    for (size_t k = 0; k < 53; ++k) { ouch::encode(a, o); CHECK_EQ(ouch::decode_outbound(o, k, c), size_t(0)); }
}

TEST(snapshot_end) {
    uint8_t o[32]; CHECK_EQ(snap::encode_end(o, 18442007), size_t(21));
    uint64_t s = 0; CHECK(snap::decode_end(o, 21, s)); CHECK_EQ(s, 18442007ULL);
    CHECK(!snap::decode_end(o, 20, s));
}
