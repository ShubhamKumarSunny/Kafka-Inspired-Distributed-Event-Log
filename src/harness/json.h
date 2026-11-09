// Minimal JSON value (parse + dump) for the harness: tool summaries, demo
// summaries, benchmark results. Objects keep insertion order.
#pragma once

#include <cstdint>
#include <string>
#include <type_traits>
#include <vector>

namespace elog::harness {

class Json {
 public:
  enum Type { NUL, BOOL, NUM, STR, ARR, OBJ };

  Json() = default;
  Json(bool b) : t_(BOOL), b_(b) {}
  template <class T, std::enable_if_t<std::is_arithmetic_v<T> && !std::is_same_v<T, bool>, int> = 0>
  Json(T v) : t_(NUM), n_(static_cast<double>(v)) {}
  Json(const char* s) : t_(STR), s_(s) {}
  Json(std::string s) : t_(STR), s_(std::move(s)) {}

  static Json array() { Json j; j.t_ = ARR; return j; }
  static Json object() { Json j; j.t_ = OBJ; return j; }
  static Json parse(const std::string& text);  // throws std::runtime_error

  Type type() const { return t_; }
  bool is_null() const { return t_ == NUL; }

  // Object access: operator[] inserts (turning null into an object).
  Json& operator[](const std::string& key);
  const Json* find(const std::string& key) const;
  bool has(const std::string& key) const { return find(key) != nullptr; }
  const std::vector<std::string>& keys() const { return keys_; }

  // Array access.
  void push(Json v);
  size_t size() const { return t_ == OBJ ? keys_.size() : vals_.size(); }
  const Json& at(size_t i) const { return vals_.at(i); }  // array element or i-th object value

  double num(double def = 0) const { return t_ == NUM ? n_ : def; }
  int64_t i64(int64_t def = 0) const { return t_ == NUM ? static_cast<int64_t>(n_) : def; }
  bool boolean(bool def = false) const { return t_ == BOOL ? b_ : def; }
  const std::string& str() const { return s_; }
  // Field helpers on objects: get("x").num() without inserting.
  const Json& get(const std::string& key) const;

  std::string dump(int indent = -1) const;  // indent < 0: one line

 private:
  void dump_to(std::string* out, int indent, int depth) const;

  Type t_ = NUL;
  bool b_ = false;
  double n_ = 0;
  std::string s_;
  std::vector<std::string> keys_;  // OBJ
  std::vector<Json> vals_;         // ARR elements or OBJ values
};

}  // namespace elog::harness
