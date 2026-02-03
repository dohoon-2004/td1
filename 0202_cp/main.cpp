#ifdef _WIN32
#ifndef _WIN32_WINNT
#define _WIN32_WINNT 0x0A00
#endif
#endif

#include <boost/asio.hpp>
#include <boost/asio/ssl.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/ssl.hpp>
#include <boost/beast/websocket.hpp>

#include <openssl/ssl.h>
#include <nlohmann/json.hpp>
#include <zlib.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstring>
#include <cstdio>
#include <deque>
#include <fstream>
#include <iostream>
#include <mutex>
#include <optional>
#include <sstream>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

namespace asio  = boost::asio;
namespace ssl   = asio::ssl;
namespace beast = boost::beast;
namespace ws    = beast::websocket;
using tcp       = asio::ip::tcp;
using json      = nlohmann::json;

static inline int64_t now_us_epoch() {
  using namespace std::chrono;
  return duration_cast<microseconds>(system_clock::now().time_since_epoch()).count();
}

// ----- logging (avoid ERROR/DEBUG macro conflicts) -----
enum class LogLv { LV_INFO, LV_WARN, LV_ERR, LV_DBG };
static std::mutex g_log_mtx;

static void log_msg(LogLv lv, const std::string& msg) {
  std::lock_guard<std::mutex> lk(g_log_mtx);
  const char* tag =
      (lv == LogLv::LV_INFO) ? "INFO" :
      (lv == LogLv::LV_WARN) ? "WARN" :
      (lv == LogLv::LV_ERR)  ? "ERROR" : "DEBUG";
  std::cout << "[" << tag << "] " << msg << "\n";
}

// ----- gzip (HTX binary frames) -----
static std::optional<std::string> gzip_decompress(const uint8_t* data, size_t len) {
  z_stream zs;
  std::memset(&zs, 0, sizeof(zs));
  if (inflateInit2(&zs, 16 + MAX_WBITS) != Z_OK) return std::nullopt;

  zs.next_in  = const_cast<Bytef*>(reinterpret_cast<const Bytef*>(data));
  zs.avail_in = static_cast<uInt>(len);

  std::string out;
  out.resize(64 * 1024);

  int ret = Z_OK;
  while (ret == Z_OK) {
    zs.next_out  = reinterpret_cast<Bytef*>(&out[zs.total_out]);
    zs.avail_out = static_cast<uInt>(out.size() - zs.total_out);

    ret = inflate(&zs, 0);

    if (ret == Z_BUF_ERROR || (ret == Z_OK && zs.avail_out == 0)) {
      out.resize(out.size() * 2);
      ret = Z_OK;
    }
  }

  if (ret != Z_STREAM_END) {
    inflateEnd(&zs);
    return std::nullopt;
  }

  out.resize(zs.total_out);
  inflateEnd(&zs);
  return out;
}

// ----- Thread-safe queue -----
template <typename T>
class ThreadSafeQueue {
public:
  explicit ThreadSafeQueue(size_t max_size) : max_size_(max_size) {}

  bool try_push(T&& v) {
    std::lock_guard<std::mutex> lk(m_);
    if (stopped_) return false;
    if (q_.size() >= max_size_) return false;
    q_.emplace_back(std::move(v));
    cv_.notify_one();
    return true;
  }

  bool pop(T& out) {
    std::unique_lock<std::mutex> lk(m_);
    cv_.wait(lk, [&] { return stopped_ || !q_.empty(); });
    if (q_.empty()) return false;
    out = std::move(q_.front());
    q_.pop_front();
    return true;
  }

  void stop() {
    std::lock_guard<std::mutex> lk(m_);
    stopped_ = true;
    cv_.notify_all();
  }

private:
  std::mutex m_;
  std::condition_variable cv_;
  std::deque<T> q_;
  size_t max_size_;
  bool stopped_ = false;
};

// ----- string helpers -----
static inline std::string to_upper(std::string s) {
  for (auto& c : s) c = (char)std::toupper((unsigned char)c);
  return s;
}
static inline std::string to_lower(std::string s) {
  for (auto& c : s) c = (char)std::tolower((unsigned char)c);
  return s;
}

// ----- config -----
struct PipelineConfig {
  int run_seconds = 60;
  int depth = 20;
  bool store_snapshots_in_db = false; // false: skip snapshots in DB
};

struct QuestDBConfig {
  std::string host = "127.0.0.1";
  int port = 9009;               // ILP/TCP
  std::string table = "l2";
};

struct Config {
  QuestDBConfig questdb;
  PipelineConfig pipeline;
  std::vector<std::string> exchanges;
  std::vector<std::string> bases;
  std::vector<std::string> quotes;

  static Config load(const std::string& path) {
    Config c;
    std::ifstream ifs(path);
    if (!ifs) {
      // default if config missing
      c.exchanges = {"binance","bybit","okx","bitget","htx","coinbase"};
      c.bases     = {"BTC","ETH","XRP","SOL","DOGE"};
      c.quotes    = {"USDT","USDC"};
      return c;
    }
    json j; ifs >> j;

    if (j.contains("questdb")) {
      c.questdb.host  = j["questdb"].value("host", "127.0.0.1");
      c.questdb.port  = j["questdb"].value("port", 9009);
      c.questdb.table = j["questdb"].value("table", "l2");
    }
    if (j.contains("pipeline")) {
      c.pipeline.run_seconds = j["pipeline"].value("run_seconds", 60);
      c.pipeline.depth       = j["pipeline"].value("depth", 20);
      c.pipeline.store_snapshots_in_db = j["pipeline"].value("store_snapshots_in_db", false);
    }
    if (j.contains("exchanges") && j["exchanges"].is_array()) {
      for (auto& x : j["exchanges"]) c.exchanges.push_back(x.get<std::string>());
    }
    if (j.contains("bases") && j["bases"].is_array()) {
      for (auto& x : j["bases"]) c.bases.push_back(to_upper(x.get<std::string>()));
    }
    if (j.contains("quotes") && j["quotes"].is_array()) {
      for (auto& x : j["quotes"]) c.quotes.push_back(to_upper(x.get<std::string>()));
    }

    // defaults if missing
    if (c.exchanges.empty()) c.exchanges = {"binance","bybit","okx","bitget","htx","coinbase"};
    if (c.bases.empty())     c.bases     = {"BTC","ETH","XRP","SOL","DOGE"};
    if (c.quotes.empty())    c.quotes    = {"USDT","USDC"};

    return c;
  }
};

// ----- url parse -----
struct ParsedUrl { std::string scheme, host, port, target; };

static ParsedUrl parse_url(const std::string& url) {
  ParsedUrl u;
  auto pos = url.find("://");
  if (pos == std::string::npos) throw std::runtime_error("bad url");
  u.scheme = url.substr(0, pos);

  std::string rest = url.substr(pos + 3);
  auto slash = rest.find('/');
  std::string hostport = (slash == std::string::npos) ? rest : rest.substr(0, slash);
  u.target = (slash == std::string::npos) ? "/" : rest.substr(slash);

  auto colon = hostport.find(':');
  u.host = (colon == std::string::npos) ? hostport : hostport.substr(0, colon);
  u.port = (colon == std::string::npos)
             ? ((u.scheme == "wss" || u.scheme == "https") ? "443" : "80")
             : hostport.substr(colon + 1);
  return u;
}

// ----- orderbook msg -----
struct OrderBookMsg {
  std::string exchange;
  std::string symbol_tag;    // BTC_USDT
  std::string ex_symbol;     // exchange-specific symbol
  bool is_snapshot = false;
  int64_t seq = 0;
  int64_t event_us = 0;
  int64_t recv_us  = 0;
  std::vector<std::pair<double,double>> bids;
  std::vector<std::pair<double,double>> asks;
};

// ----- metrics -----
struct Metrics {
  std::atomic<int64_t> msgs{0};
  std::atomic<int64_t> skipdb{0};
  std::atomic<int64_t> dropped{0};
};

// ----- ILP helpers -----
static inline void append_double(std::string& out, double v) {
  char buf[64];
  std::snprintf(buf, sizeof(buf), "%.10f", v);
  out += buf;
}

// ----- QuestDB writer (ILP/TCP) -----
class QuestDBWriter {
public:
  QuestDBWriter(std::string host, int port, std::string table)
    : host_(std::move(host)), port_(port), table_(std::move(table)), sock_(ioc_) {}

  void start() { connect(); }

  void send_lines(const std::string& bulk) {
    std::lock_guard<std::mutex> lk(m_);
    if (!sock_.is_open()) connect();
    if (!sock_.is_open()) return;

    beast::error_code ec;
    asio::write(sock_, asio::buffer(bulk), ec);
    if (ec) sock_.close();
  }

  std::string make_line(const OrderBookMsg& u, int depth_limit) {
    std::string line;
    line.reserve(512);

    line += table_;
    line += ",exchange=" + u.exchange;
    line += ",symbol=" + u.symbol_tag;
    line += " ";

    line += "is_snap=";
    line += (u.is_snapshot ? "t" : "f");
    line += ",seq=" + std::to_string(u.seq) + "i";
    line += ",event_us=" + std::to_string(u.event_us) + "i";
    line += ",recv_us="  + std::to_string(u.recv_us)  + "i";

    // store depth (b0p,b0q,...)
    for (int i = 0; i < depth_limit && i < (int)u.bids.size(); ++i) {
      line += ",b"; line += std::to_string(i); line += "p="; append_double(line, u.bids[i].first);
      line += ",b"; line += std::to_string(i); line += "q="; append_double(line, u.bids[i].second);
    }
    for (int i = 0; i < depth_limit && i < (int)u.asks.size(); ++i) {
      line += ",a"; line += std::to_string(i); line += "p="; append_double(line, u.asks[i].first);
      line += ",a"; line += std::to_string(i); line += "q="; append_double(line, u.asks[i].second);
    }

    line += " ";
    line += std::to_string(u.recv_us * 1000); // ns
    line += "\n";
    return line;
  }

private:
  void connect() {
    beast::error_code ec;
    tcp::resolver resolver(ioc_);
    auto results = resolver.resolve(host_, std::to_string(port_), ec);
    if (ec) return;

    sock_.close();
    asio::connect(sock_, results, ec);
    if (ec) sock_.close();
  }

  asio::io_context ioc_;
  std::string host_;
  int port_;
  std::string table_;
  tcp::socket sock_;
  std::mutex m_;
};

// ----- adapter base -----
struct ParseResult {
  bool ok = false;
  std::string ex_symbol;
  bool is_snapshot = false;
  int64_t seq = 0;
  int64_t event_us = 0;
  std::vector<std::pair<double,double>> bids;
  std::vector<std::pair<double,double>> asks;
  std::optional<std::string> reply;
};

static inline double j_to_d(const json& v) {
  if (v.is_number_float() || v.is_number_integer()) return v.get<double>();
  if (v.is_string()) return std::stod(v.get<std::string>());
  return 0.0;
}

static inline int64_t j_to_i64(const json& v) {
  if (v.is_number_integer()) return v.get<int64_t>();
  if (v.is_number_float())   return (int64_t)v.get<double>();
  if (v.is_string())         return std::stoll(v.get<std::string>());
  return 0;
}

static inline void parse_levels(const json& arr, std::vector<std::pair<double,double>>& out, int limit) {
  out.clear();
  if (!arr.is_array()) return;
  int n = 0;
  for (auto& lv : arr) {
    if (!lv.is_array() || lv.size() < 2) continue;
    out.emplace_back(j_to_d(lv[0]), j_to_d(lv[1]));
    if (++n >= limit) break;
  }
}

class ExchangeAdapter {
public:
  virtual ~ExchangeAdapter() = default;
  virtual std::string name() const = 0;
  virtual std::string ws_url(const std::vector<std::string>& ex_syms, int depth) const = 0;
  virtual std::vector<std::string> subscribe_msgs(const std::vector<std::string>& ex_syms, int depth) const = 0;
  virtual ParseResult parse(const std::string& payload, bool is_text, int depth) const = 0;
};

// ----- Binance (depth20 stream) -----
class BinanceAdapter : public ExchangeAdapter {
public:
  std::string name() const override { return "binance"; }
  std::string ws_url(const std::vector<std::string>& ex_syms, int depth) const override {
    (void)depth;
    std::string url = "wss://stream.binance.com:9443/stream?streams=";
    for (size_t i = 0; i < ex_syms.size(); ++i) {
      url += (i ? "/" : "");
      url += to_lower(ex_syms[i]) + "@depth20@100ms";
    }
    return url;
  }
  std::vector<std::string> subscribe_msgs(const std::vector<std::string>&, int) const override { return {}; }

  ParseResult parse(const std::string& payload, bool, int depth) const override {
    ParseResult r;
    try {
      auto j = json::parse(payload);
      if (!j.contains("stream") || !j.contains("data")) return r;
      std::string stream = j["stream"].get<std::string>();
      auto at = stream.find('@');
      if (at == std::string::npos) return r;
      r.ex_symbol = to_upper(stream.substr(0, at));

      auto& d = j["data"];
      r.ok = true;
      r.seq = d.value("lastUpdateId", 0LL);
      r.event_us = now_us_epoch();
      parse_levels(d["bids"], r.bids, depth);
      parse_levels(d["asks"], r.asks, depth);
      return r;
    } catch (...) {
      return r;
    }
  }
};

// ----- Bybit (orderbook.50, keep top N) -----
class BybitAdapter : public ExchangeAdapter {
public:
  std::string name() const override { return "bybit"; }
  std::string ws_url(const std::vector<std::string>&, int) const override {
    return "wss://stream.bybit.com/v5/public/spot";
  }
  std::vector<std::string> subscribe_msgs(const std::vector<std::string>& ex_syms, int) const override {
    json j;
    j["op"] = "subscribe";
    j["args"] = json::array();
    for (auto& s : ex_syms) j["args"].push_back("orderbook.50." + s);
    return { j.dump() };
  }
  ParseResult parse(const std::string& payload, bool, int depth) const override {
    ParseResult r;
    try {
      auto j = json::parse(payload);

      if (j.contains("op") && j["op"].is_string() && j["op"].get<std::string>() == "ping") {
        r.reply = "{\"op\":\"pong\"}";
        return r;
      }

      if (!j.contains("topic") || !j.contains("data")) return r;
      std::string topic = j["topic"].get<std::string>();
      auto pos = topic.find_last_of('.');
      if (pos == std::string::npos) return r;
      r.ex_symbol = to_upper(topic.substr(pos + 1));

      auto& d = j["data"];
      r.ok = true;
      r.is_snapshot = (j.value("type", std::string()) == "snapshot");
      r.seq = d.value("u", 0LL);
      int64_t ts = j.value("ts", 0LL);
      r.event_us = (ts > 0) ? ts * 1000 : now_us_epoch();

      if (d.contains("b")) parse_levels(d["b"], r.bids, depth);
      if (d.contains("a")) parse_levels(d["a"], r.asks, depth);
      return r;
    } catch (...) {
      return r;
    }
  }
};

// ----- OKX (books, keep top N) -----
class OkxAdapter : public ExchangeAdapter {
public:
  std::string name() const override { return "okx"; }
  std::string ws_url(const std::vector<std::string>&, int) const override {
    return "wss://ws.okx.com:8443/ws/v5/public";
  }
  std::vector<std::string> subscribe_msgs(const std::vector<std::string>& ex_syms, int) const override {
    json j;
    j["op"] = "subscribe";
    j["args"] = json::array();
    for (auto& s : ex_syms) j["args"].push_back({{"channel","books"}, {"instId", s}});
    return { j.dump() };
  }
  ParseResult parse(const std::string& payload, bool, int depth) const override {
    ParseResult r;
    if (payload == "ping") { r.reply = "pong"; return r; }
    if (payload == "pong") return r;

    try {
      auto j = json::parse(payload);
      if (j.contains("event")) return r;
      if (!j.contains("arg") || !j.contains("data")) return r;
      if (!j["arg"].contains("instId")) return r;

      r.ex_symbol = j["arg"]["instId"].get<std::string>();
      if (!j["data"].is_array() || j["data"].empty()) return r;

      auto& d0 = j["data"][0];
      r.ok = true;
      r.is_snapshot = (j.value("action", std::string()) == "snapshot");
      if (d0.contains("seqId")) r.seq = j_to_i64(d0["seqId"]);
      if (d0.contains("ts")) r.event_us = j_to_i64(d0["ts"]) * 1000;
      else r.event_us = now_us_epoch();

      if (d0.contains("bids")) parse_levels(d0["bids"], r.bids, depth);
      if (d0.contains("asks")) parse_levels(d0["asks"], r.asks, depth);
      return r;
    } catch (...) {
      return r;
    }
  }
};

// ----- Bitget (books, keep top N) -----
class BitgetAdapter : public ExchangeAdapter {
public:
  std::string name() const override { return "bitget"; }
  std::string ws_url(const std::vector<std::string>&, int) const override {
    return "wss://ws.bitget.com/v2/ws/public";
  }
  std::vector<std::string> subscribe_msgs(const std::vector<std::string>& ex_syms, int) const override {
    json j;
    j["op"] = "subscribe";
    j["args"] = json::array();
    for (auto& s : ex_syms) j["args"].push_back({{"instType","sp"}, {"channel","books"}, {"instId", s}});
    return { j.dump() };
  }
  ParseResult parse(const std::string& payload, bool, int depth) const override {
    ParseResult r;
    if (payload == "ping") { r.reply = "pong"; return r; }
    if (payload == "pong") return r;

    try {
      auto j = json::parse(payload);
      if (j.contains("event")) return r;
      if (!j.contains("arg") || !j.contains("data")) return r;
      if (!j["arg"].contains("instId")) return r;

      r.ex_symbol = j["arg"]["instId"].get<std::string>();
      if (!j["data"].is_array() || j["data"].empty()) return r;

      auto& d0 = j["data"][0];
      r.ok = true;
      r.is_snapshot = (j.value("action", std::string()) == "snapshot");
      if (d0.contains("ts")) r.event_us = j_to_i64(d0["ts"]) * 1000;
      else r.event_us = now_us_epoch();

      if (d0.contains("bids")) parse_levels(d0["bids"], r.bids, depth);
      if (d0.contains("asks")) parse_levels(d0["asks"], r.asks, depth);
      return r;
    } catch (...) {
      return r;
    }
  }
};

// ----- HTX (mbp.20) -----
class HtxAdapter : public ExchangeAdapter {
public:
  std::string name() const override { return "htx"; }
  std::string ws_url(const std::vector<std::string>&, int) const override {
    return "wss://api.huobi.pro/ws";
  }
  std::vector<std::string> subscribe_msgs(const std::vector<std::string>& ex_syms, int depth) const override {
    std::vector<std::string> out;
    int id = 1;
    for (auto& s : ex_syms) {
      json j;
      j["sub"] = "market." + to_lower(s) + ".mbp." + std::to_string(depth);
      j["id"]  = std::to_string(id++);
      out.push_back(j.dump());
    }
    return out;
  }
  ParseResult parse(const std::string& payload, bool, int depth) const override {
    (void)depth;
    ParseResult r;
    try {
      auto j = json::parse(payload);
      if (j.contains("ping")) {
        json pong;
        pong["pong"] = j["ping"];
        r.reply = pong.dump();
        return r;
      }
      if (!j.contains("ch") || !j.contains("tick")) return r;

      std::string ch = j["ch"].get<std::string>();
      auto p1 = ch.find("market.");
      auto p2 = ch.find('.', p1 + 7);
      if (p1 == std::string::npos || p2 == std::string::npos) return r;

      r.ex_symbol = to_upper(ch.substr(p1 + 7, p2 - (p1 + 7)));

      auto& tick = j["tick"];
      r.ok = true;
      r.event_us = (tick.contains("ts")) ? (j_to_i64(tick["ts"]) * 1000) : now_us_epoch();

      if (tick.contains("bids")) parse_levels(tick["bids"], r.bids, depth);
      if (tick.contains("asks")) parse_levels(tick["asks"], r.asks, depth);
      return r;
    } catch (...) {
      return r;
    }
  }
};

// ----- Coinbase (level2_batch; skip snapshots in DB) -----
class CoinbaseAdapter : public ExchangeAdapter {
public:
  std::string name() const override { return "coinbase"; }
  std::string ws_url(const std::vector<std::string>&, int) const override {
    return "wss://ws-feed.exchange.coinbase.com";
  }
  std::vector<std::string> subscribe_msgs(const std::vector<std::string>& ex_syms, int) const override {
    json j;
    j["type"] = "subscribe";
    j["product_ids"] = ex_syms;
    j["channels"] = json::array({"level2_batch"});
    return { j.dump() };
  }
  ParseResult parse(const std::string& payload, bool, int depth) const override {
    (void)depth;
    ParseResult r;
    try {
      auto j = json::parse(payload);
      if (!j.contains("type")) return r;
      std::string type = j["type"].get<std::string>();
      if (!j.contains("product_id")) return r;

      r.ex_symbol = j["product_id"].get<std::string>();

      if (type == "snapshot") {
        r.ok = true;
        r.is_snapshot = true;
        return r;
      }
      if (type == "l2update") {
        r.ok = true;
        r.is_snapshot = false;
        r.event_us = now_us_epoch();
        if (j.contains("changes") && j["changes"].is_array()) {
          for (auto& c : j["changes"]) {
            if (!c.is_array() || c.size() < 3) continue;
            std::string side = c[0].get<std::string>();
            double p  = std::stod(c[1].get<std::string>());
            double sz = std::stod(c[2].get<std::string>());
            if (side == "buy") r.bids.emplace_back(p, sz);
            else r.asks.emplace_back(p, sz);
            if ((int)r.bids.size() >= 20 && (int)r.asks.size() >= 20) break;
          }
        }
        return r;
      }
      return r;
    } catch (...) {
      return r;
    }
  }
};

// ----- factory -----
static std::unique_ptr<ExchangeAdapter> make_adapter(const std::string& ex) {
  if (ex == "binance")  return std::make_unique<BinanceAdapter>();
  if (ex == "bybit")    return std::make_unique<BybitAdapter>();
  if (ex == "okx")      return std::make_unique<OkxAdapter>();
  if (ex == "bitget")   return std::make_unique<BitgetAdapter>();
  if (ex == "htx")      return std::make_unique<HtxAdapter>();
  if (ex == "coinbase") return std::make_unique<CoinbaseAdapter>();
  throw std::runtime_error("unknown exchange: " + ex);
}

// ----- symbol mapping per exchange -----
static std::string ex_symbol_of(const std::string& ex, const std::string& base, const std::string& quote) {
  if (ex == "okx")      return base + "-" + quote;
  if (ex == "coinbase") return base + "-" + quote;
  if (ex == "htx")      return to_lower(base + quote);
  return base + quote; // binance/bybit/bitget: BTCUSDT style
}

// ----- websocket loop -----
static void run_exchange_loop(std::atomic<bool>& running,
                              ssl::context& ssl_ctx,
                              ExchangeAdapter& ad,
                              const std::vector<std::string>& ex_syms,
                              const std::unordered_map<std::string, std::string>& sym_tag_by_key,
                              ThreadSafeQueue<OrderBookMsg>& outq,
                              Metrics& metrics,
                              const PipelineConfig& pipe)
{
  const int depth = pipe.depth;

  while (running.load()) {
    try {
      ParsedUrl pu = parse_url(ad.ws_url(ex_syms, depth));

      asio::io_context ioc;
      tcp::resolver resolver(ioc);

      beast::ssl_stream<beast::tcp_stream> stream(ioc, ssl_ctx);

      if (!SSL_set_tlsext_host_name(stream.native_handle(), pu.host.c_str()))
        throw std::runtime_error("SNI set failed");

      auto results = resolver.resolve(pu.host, pu.port);
      beast::get_lowest_layer(stream).connect(results);
      stream.handshake(ssl::stream_base::client);

      ws::stream<beast::ssl_stream<beast::tcp_stream>> wsock(std::move(stream));
      wsock.set_option(ws::stream_base::timeout::suggested(beast::role_type::client));
      wsock.handshake(pu.host, pu.target);

      for (auto& sub : ad.subscribe_msgs(ex_syms, depth)) {
        wsock.write(asio::buffer(sub));
      }

      log_msg(LogLv::LV_INFO, "[" + ad.name() + "] connected");

      beast::flat_buffer buf;
      while (running.load()) {
        wsock.read(buf);

        bool is_text = wsock.got_text();
        std::string payload;

        if (is_text) {
          payload = beast::buffers_to_string(buf.data());
        } else {
          auto data = buf.data();
          std::vector<uint8_t> bytes(asio::buffer_size(data));
          asio::buffer_copy(asio::buffer(bytes), data);

          if (auto dec = gzip_decompress(bytes.data(), bytes.size())) payload = *dec;
          else payload.assign((const char*)bytes.data(), (const char*)bytes.data() + bytes.size());
        }
        buf.consume(buf.size());

        auto pr = ad.parse(payload, is_text, depth);
        if (pr.reply) {
          wsock.write(asio::buffer(*pr.reply));
          continue;
        }
        if (!pr.ok) continue;

        std::string key = pr.ex_symbol;
        if (ad.name() != "okx" && ad.name() != "coinbase") key = to_upper(key);

        auto it = sym_tag_by_key.find(key);
        if (it == sym_tag_by_key.end()) continue;

        OrderBookMsg m;
        m.exchange   = ad.name();
        m.symbol_tag = it->second;
        m.ex_symbol  = pr.ex_symbol;
        m.is_snapshot = pr.is_snapshot;
        m.seq = pr.seq;
        m.event_us = (pr.event_us ? pr.event_us : now_us_epoch());
        m.recv_us  = now_us_epoch();
        m.bids = std::move(pr.bids);
        m.asks = std::move(pr.asks);

        if (m.is_snapshot && !pipe.store_snapshots_in_db) {
          metrics.skipdb.fetch_add(1);
          continue;
        }
        if (!outq.try_push(std::move(m))) {
          metrics.dropped.fetch_add(1);
        }
      }

      beast::error_code ec;
      wsock.close(ws::close_code::normal, ec);
    } catch (const std::exception&) {
      log_msg(LogLv::LV_WARN, "[" + ad.name() + "] retry in 2s...");
      std::this_thread::sleep_for(std::chrono::seconds(2));
    }
  }
}

int main(int argc, char** argv) {
  if (argc != 2) {
    std::cerr << "Usage: orderbook_cpp config.json\n";
    return 1;
  }

  Config cfg = Config::load(argv[1]);

  // SSL: practical mode for Windows vcpkg env
  ssl::context ssl_ctx(ssl::context::tlsv12_client);
  ssl_ctx.set_verify_mode(ssl::verify_none);

  // Build all pairs
  std::vector<std::pair<std::string,std::string>> pairs;
  for (auto& b : cfg.bases) for (auto& q : cfg.quotes) pairs.emplace_back(to_upper(b), to_upper(q));

  ThreadSafeQueue<OrderBookMsg> q(200000);
  Metrics metrics;

  QuestDBWriter db(cfg.questdb.host, cfg.questdb.port, cfg.questdb.table);
  db.start();

  std::atomic<bool> running{true};

  // Writer thread (batch)
  std::thread writer([&] {
    std::string bulk;
    bulk.reserve(1 << 20);
    int lines = 0;

    OrderBookMsg m;
    while (q.pop(m)) {
      bulk += db.make_line(m, cfg.pipeline.depth);
      metrics.msgs.fetch_add(1);
      ++lines;

      if (lines >= 600) {
        db.send_lines(bulk);
        bulk.clear();
        lines = 0;
      }
    }

    if (!bulk.empty()) db.send_lines(bulk);
  });

  // Monitor thread
  std::thread monitor([&] {
    while (running.load()) {
      std::this_thread::sleep_for(std::chrono::seconds(5));
      std::cout << "Msgs=" << metrics.msgs.load()
                << " SkipDB=" << metrics.skipdb.load()
                << " Drop=" << metrics.dropped.load()
                << "\n";
    }
  });

  // Exchange threads
  std::vector<std::thread> ex_threads;

  for (auto& ex : cfg.exchanges) {
    auto ad = make_adapter(ex);

    std::vector<std::string> ex_syms;
    std::unordered_map<std::string, std::string> sym_tag_by_key;

    for (auto& pr : pairs) {
      std::string base = pr.first;
      std::string quote = pr.second;

      std::string es = ex_symbol_of(ex, base, quote);
      std::string key = (ex == "okx" || ex == "coinbase") ? es : to_upper(es);

      ex_syms.push_back(es);
      sym_tag_by_key[key] = base + "_" + quote;
    }

    ExchangeAdapter* raw = ad.release();
    ex_threads.emplace_back([&, raw, ex_syms, sym_tag_by_key] {
      std::unique_ptr<ExchangeAdapter> holder(raw);
      run_exchange_loop(running, ssl_ctx, *holder, ex_syms, sym_tag_by_key, q, metrics, cfg.pipeline);
    });
  }

  log_msg(LogLv::LV_INFO, "Running for " + std::to_string(cfg.pipeline.run_seconds) + " seconds...");
  std::this_thread::sleep_for(std::chrono::seconds(cfg.pipeline.run_seconds));

  running.store(false);
  q.stop();

  for (auto& t : ex_threads) t.join();
  writer.join();
  monitor.join();
  return 0;
}
