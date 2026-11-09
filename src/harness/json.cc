#include "harness/json.h"

#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <stdexcept>

namespace elog::harness {

namespace {

const Json kNull;

class Parser {
 public:
  explicit Parser(const std::string& s) : s_(s) {}

  Json document() {
    Json v = value();
    ws();
    if (i_ != s_.size()) fail("trailing characters");
    return v;
  }

 private:
  [[noreturn]] void fail(const char* what) {
    throw std::runtime_error(std::string("json: ") + what + " at offset " + std::to_string(i_));
  }
  void ws() {
    while (i_ < s_.size() && (s_[i_] == ' ' || s_[i_] == '\n' || s_[i_] == '\t' || s_[i_] == '\r')) i_++;
  }
  bool eat(char c) {
    ws();
    if (i_ < s_.size() && s_[i_] == c) {
      i_++;
      return true;
    }
    return false;
  }
  void expect(char c) {
    if (!eat(c)) fail("unexpected character");
  }
  bool word(const char* w) {
    size_t n = std::char_traits<char>::length(w);
    if (s_.compare(i_, n, w) == 0) {
      i_ += n;
      return true;
    }
    return false;
  }

  Json value() {
    ws();
    if (i_ >= s_.size()) fail("unexpected end");
    char c = s_[i_];
    if (c == '{') {
      i_++;
      Json o = Json::object();
      if (eat('}')) return o;
      do {
        ws();
        std::string k = string();
        expect(':');
        o[k] = value();
      } while (eat(','));
      expect('}');
      return o;
    }
    if (c == '[') {
      i_++;
      Json a = Json::array();
      if (eat(']')) return a;
      do a.push(value());
      while (eat(','));
      expect(']');
      return a;
    }
    if (c == '"') return Json(string());
    if (word("true")) return Json(true);
    if (word("false")) return Json(false);
    if (word("null")) return Json();
    const char* start = s_.c_str() + i_;
    char* end = nullptr;
    double d = std::strtod(start, &end);
    if (end == start) fail("bad value");
    i_ += end - start;
    return Json(d);
  }

  std::string string() {
    if (i_ >= s_.size() || s_[i_] != '"') fail("expected string");
    i_++;
    std::string out;
    while (i_ < s_.size() && s_[i_] != '"') {
      char c = s_[i_++];
      if (c != '\\') {
        out.push_back(c);
        continue;
      }
      if (i_ >= s_.size()) fail("bad escape");
      char e = s_[i_++];
      switch (e) {
        case 'n': out.push_back('\n'); break;
        case 't': out.push_back('\t'); break;
        case 'r': out.push_back('\r'); break;
        case 'b': out.push_back('\b'); break;
        case 'f': out.push_back('\f'); break;
        case 'u': {
          if (i_ + 4 > s_.size()) fail("bad \\u escape");
          unsigned cp = std::strtoul(s_.substr(i_, 4).c_str(), nullptr, 16);
          i_ += 4;
          if (cp < 0x80) {
            out.push_back(static_cast<char>(cp));
          } else if (cp < 0x800) {
            out.push_back(static_cast<char>(0xC0 | (cp >> 6)));
            out.push_back(static_cast<char>(0x80 | (cp & 0x3F)));
          } else {
            out.push_back(static_cast<char>(0xE0 | (cp >> 12)));
            out.push_back(static_cast<char>(0x80 | ((cp >> 6) & 0x3F)));
            out.push_back(static_cast<char>(0x80 | (cp & 0x3F)));
          }
          break;
        }
        default: out.push_back(e);
      }
    }
    if (i_ >= s_.size()) fail("unterminated string");
    i_++;
    return out;
  }

  const std::string& s_;
  size_t i_ = 0;
};

void quote(std::string* out, const std::string& s) {
  out->push_back('"');
  for (char c : s) {
    switch (c) {
      case '"': *out += "\\\""; break;
      case '\\': *out += "\\\\"; break;
      case '\n': *out += "\\n"; break;
      case '\t': *out += "\\t"; break;
      case '\r': *out += "\\r"; break;
      default:
        if (static_cast<unsigned char>(c) < 0x20) {
          char buf[8];
          std::snprintf(buf, sizeof buf, "\\u%04x", c);
          *out += buf;
        } else {
          out->push_back(c);
        }
    }
  }
  out->push_back('"');
}

}  // namespace

Json Json::parse(const std::string& text) { return Parser(text).document(); }

Json& Json::operator[](const std::string& key) {
  if (t_ == NUL) t_ = OBJ;
  if (t_ != OBJ) throw std::runtime_error("json: not an object");
  for (size_t i = 0; i < keys_.size(); i++)
    if (keys_[i] == key) return vals_[i];
  keys_.push_back(key);
  vals_.emplace_back();
  return vals_.back();
}

const Json* Json::find(const std::string& key) const {
  if (t_ != OBJ) return nullptr;
  for (size_t i = 0; i < keys_.size(); i++)
    if (keys_[i] == key) return &vals_[i];
  return nullptr;
}

const Json& Json::get(const std::string& key) const {
  const Json* j = find(key);
  return j ? *j : kNull;
}

void Json::push(Json v) {
  if (t_ == NUL) t_ = ARR;
  if (t_ != ARR) throw std::runtime_error("json: not an array");
  vals_.push_back(std::move(v));
}

std::string Json::dump(int indent) const {
  std::string out;
  dump_to(&out, indent, 0);
  return out;
}

void Json::dump_to(std::string* out, int indent, int depth) const {
  auto newline = [&](int d) {
    if (indent < 0) return;
    out->push_back('\n');
    out->append(static_cast<size_t>(indent * d), ' ');
  };
  switch (t_) {
    case NUL: *out += "null"; break;
    case BOOL: *out += b_ ? "true" : "false"; break;
    case NUM: {
      char buf[32];
      if (std::isfinite(n_) && n_ == std::floor(n_) && std::fabs(n_) < 1e15)
        std::snprintf(buf, sizeof buf, "%lld", static_cast<long long>(n_));
      else if (std::isfinite(n_))
        std::snprintf(buf, sizeof buf, "%.10g", n_);
      else
        std::snprintf(buf, sizeof buf, "null");
      *out += buf;
      break;
    }
    case STR: quote(out, s_); break;
    case ARR:
    case OBJ: {
      bool obj = t_ == OBJ;
      out->push_back(obj ? '{' : '[');
      if (vals_.empty()) {
        out->push_back(obj ? '}' : ']');
        break;
      }
      for (size_t i = 0; i < vals_.size(); i++) {
        if (i) out->push_back(',');
        newline(depth + 1);
        if (obj) {
          quote(out, keys_[i]);
          *out += indent < 0 ? ":" : ": ";
        }
        vals_[i].dump_to(out, indent, depth + 1);
      }
      newline(depth);
      out->push_back(obj ? '}' : ']');
      break;
    }
  }
}

}  // namespace elog::harness
