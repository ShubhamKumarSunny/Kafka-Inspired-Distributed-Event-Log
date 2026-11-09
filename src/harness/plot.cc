#include "harness/plot.h"

#include <algorithm>
#include <cmath>
#include <cstdio>
#include <fstream>
#include <functional>
#include <map>
#include <sstream>
#include <stdexcept>
#include <vector>

#include "harness/analysis.h"

namespace elog::harness {

namespace {

const char* SURFACE = "#fcfcfb";
const char* INK = "#0b0b0b";
const char* INK2 = "#52514e";
const char* GRID = "#e4e3df";
const char* SERIES[] = {"#2a78d6", "#eb6834", "#1baf7a"};  // categorical slots 1-3, fixed order
const char* FONT = "-apple-system, 'Segoe UI', Helvetica, Arial, sans-serif";

std::string esc(const std::string& s) {
  std::string out;
  for (char c : s) {
    if (c == '&') out += "&amp;";
    else if (c == '<') out += "&lt;";
    else if (c == '>') out += "&gt;";
    else out.push_back(c);
  }
  return out;
}

std::string fmt(const char* f, double v) {
  char buf[64];
  std::snprintf(buf, sizeof buf, f, v);
  return buf;
}

std::string krec(double v) {
  if (v >= 1e6) return fmt("%.2fM", v / 1e6);
  return fmt("%.0fk", v / 1000);
}

class Svg {
 public:
  Svg(int w, int h) {
    s_ << "<svg xmlns=\"http://www.w3.org/2000/svg\" width=\"" << w << "\" height=\"" << h << "\" viewBox=\"0 0 "
       << w << " " << h << "\" font-family=\"" << FONT << "\">\n"
       << "<rect width=\"" << w << "\" height=\"" << h << "\" fill=\"" << SURFACE << "\"/>\n";
  }

  // Multi-line text: lines separated by '\n'. anchor: start | middle | end.
  void text(double x, double y, const std::string& t, double size, const char* color, const char* anchor = "start",
            const char* weight = "normal", double rotate = 0) {
    s_ << "<text x=\"" << x << "\" y=\"" << y << "\" font-size=\"" << size << "\" fill=\"" << color
       << "\" text-anchor=\"" << anchor << "\" font-weight=\"" << weight << "\"";
    if (rotate) s_ << " transform=\"rotate(" << rotate << " " << x << " " << y << ")\"";
    s_ << ">";
    std::istringstream ss(t);
    std::string line;
    bool first = true;
    while (std::getline(ss, line)) {
      s_ << "<tspan x=\"" << x << "\" dy=\"" << (first ? 0 : size * 1.3) << "\">" << esc(line) << "</tspan>";
      first = false;
    }
    s_ << "</text>\n";
  }
  void line(double x1, double y1, double x2, double y2, const char* color, double width) {
    s_ << "<line x1=\"" << x1 << "\" y1=\"" << y1 << "\" x2=\"" << x2 << "\" y2=\"" << y2 << "\" stroke=\"" << color
       << "\" stroke-width=\"" << width << "\"/>\n";
  }
  void polyline(const std::vector<std::pair<double, double>>& pts, const char* color, double width) {
    s_ << "<polyline fill=\"none\" stroke=\"" << color << "\" stroke-width=\"" << width
       << "\" stroke-linejoin=\"round\" stroke-linecap=\"round\" points=\"";
    for (auto& [x, y] : pts) s_ << x << "," << y << " ";
    s_ << "\"/>\n";
  }
  void marker(double x, double y, const char* color) {
    s_ << "<circle cx=\"" << x << "\" cy=\"" << y << "\" r=\"4.5\" fill=\"" << color << "\" stroke=\"" << SURFACE
       << "\" stroke-width=\"2\"/>\n";
  }
  // Bar from baseline y0 up to y1; top corners rounded (4px) when round_top.
  void bar(double x, double w, double y0, double y1, const char* color, bool round_top) {
    double h = y0 - y1;
    if (h <= 0) return;
    double r = round_top ? std::min(4.0, std::min(w / 2, h)) : 0;
    s_ << "<path fill=\"" << color << "\" stroke=\"" << SURFACE << "\" stroke-width=\"2\" d=\"M" << x << "," << y0
       << " V" << y1 + r << " Q" << x << "," << y1 << " " << x + r << "," << y1 << " H" << x + w - r << " Q" << x + w
       << "," << y1 << " " << x + w << "," << y1 + r << " V" << y0 << " Z\"/>\n";
  }
  void swatch(double x, double y, const char* color) {
    s_ << "<rect x=\"" << x << "\" y=\"" << y << "\" width=\"12\" height=\"12\" rx=\"3\" fill=\"" << color << "\"/>\n";
  }

  void save(const std::string& path) {
    std::ofstream f(path, std::ios::trunc);
    if (!f) throw std::runtime_error("cannot write " + path);
    f << s_.str() << "</svg>\n";
  }

 private:
  std::ostringstream s_;
};

double nice_step(double range, int target) {
  double raw = range / target;
  double mag = std::pow(10, std::floor(std::log10(raw)));
  for (double m : {1.0, 2.0, 2.5, 5.0, 10.0})
    if (m * mag >= raw) return m * mag;
  return 10 * mag;
}

// One chart panel: a plot box with a linear y axis from 0, and an x axis that
// is categorical, linear or log.
struct Panel {
  Svg& svg;
  double x, y, w, h;  // plot area in pixels
  double xmin = 0, xmax = 1;
  bool xlog = false;
  double ymax = 1;

  double px(double v) const {
    if (xlog) return x + w * (std::log10(v) - std::log10(xmin)) / (std::log10(xmax) - std::log10(xmin));
    return x + w * (v - xmin) / (xmax - xmin);
  }
  double py(double v) const { return y + h - h * v / ymax; }

  // Title (bold first line, subtitle after), y grid + labels, axis labels.
  void frame(const std::string& title, const std::string& subtitle, const std::string& xlabel,
             const std::string& ylabel, const std::function<std::string(double)>& yfmt, bool ygrid = true) {
    svg.text(x - 52, y - 34, title, 13, INK, "start", "600");
    svg.text(x - 52, y - 16, subtitle, 11, INK2);
    double step = nice_step(ymax, 5);
    for (double v = 0; v <= ymax * 1.0001; v += step) {
      if (ygrid) svg.line(x, py(v), x + w, py(v), GRID, 0.8);
      svg.text(x - 8, py(v) + 4, yfmt(v), 10.5, INK2, "end");
    }
    svg.line(x, y + h, x + w, y + h, GRID, 1);
    if (!xlabel.empty()) svg.text(x + w / 2, y + h + 38, xlabel, 11, INK2, "middle");
    svg.text(x - 52, y + h / 2, ylabel, 11, INK2, "middle", "normal", -90);
  }
  void xtick(double v, const std::string& label) { svg.text(px(v), y + h + 17, label, 10.5, INK2, "middle"); }

  void series(const std::vector<double>& xs, const std::vector<double>& ys,
              const std::function<std::string(double, size_t)>& label) {
    std::vector<std::pair<double, double>> pts;
    for (size_t i = 0; i < xs.size(); i++) pts.emplace_back(px(xs[i]), py(ys[i]));
    svg.polyline(pts, SERIES[0], 2);
    for (size_t i = 0; i < pts.size(); i++) {
      svg.marker(pts[i].first, pts[i].second, SERIES[0]);
      // direct labels: first, last, and the peak
      size_t peak = std::max_element(ys.begin(), ys.end()) - ys.begin();
      if (i == 0 || i + 1 == pts.size() || i == peak || pts.size() <= 6) {
        std::string l = label(ys[i], i);
        double lift = 11 + 13.65 * std::count(l.begin(), l.end(), '\n');  // multi-line labels grow upwards
        svg.text(pts[i].first, pts[i].second - lift, l, 10.5, INK2, "middle");
      }
    }
  }
};

std::vector<const Json*> sweep(const Json& rows, const std::string& name, const std::string& sort_key) {
  std::vector<const Json*> out;
  for (size_t i = 0; i < rows.size(); i++)
    if (rows.at(i).get("sweep").str() == name) out.push_back(&rows.at(i));
  if (!sort_key.empty())
    std::sort(out.begin(), out.end(),
              [&](const Json* a, const Json* b) { return a->get(sort_key).num() < b->get(sort_key).num(); });
  return out;
}

double maxv(const std::vector<double>& v) { return v.empty() ? 1 : *std::max_element(v.begin(), v.end()); }

std::string int_label(double v) { return fmt("%.0f", v); }

}  // namespace

void plot_throughput(const Json& rows, const std::string& svg_path) {
  const int W = 1100, H = 760;
  Svg svg(W, H);
  const double pw = 430, ph = 245;
  const double cx[2] = {95, 95 + pw + 115}, cy[2] = {70, 70 + ph + 125};
  auto krec_label = [](double v, size_t) { return krec(v); };

  {  // partitions
    auto ps = sweep(rows, "partitions", "partitions");
    std::vector<double> xs, ys;
    for (auto* r : ps) {
      xs.push_back(r->get("partitions").num());
      ys.push_back(r->get("records_per_sec").num());
    }
    Panel p{svg, cx[0], cy[0], pw, ph};
    p.xmin = 0.5;
    p.xmax = maxv(xs) + 0.5;
    p.ymax = maxv(ys) * 1.2;
    p.frame("Throughput vs partition count", "RF=3 · acks=all · batch 500", "partitions", "records / s", krec);
    for (double v : xs) p.xtick(v, int_label(v));
    p.series(xs, ys, krec_label);
  }
  {  // replication factor, acks, fsync
    auto rs = sweep(rows, "replication", "");
    for (auto* r : sweep(rows, "idempotence", "")) rs.push_back(r);
    for (auto* r : sweep(rows, "fsync", "")) rs.push_back(r);
    std::vector<std::string> labels;
    std::vector<double> vals;
    for (auto* r : rs) {
      if (r->get("sweep").str() == "fsync") labels.push_back("RF=3 all\nfsync each");
      else if (r->get("sweep").str() == "idempotence") labels.push_back("RF=3 all\nno idemp.");
      else
        labels.push_back("RF=" + int_label(r->get("rf").num()) +
                         (r->get("acks").num() == -1 ? " all" : "\nacks=1"));
      vals.push_back(r->get("records_per_sec").num());
    }
    Panel p{svg, cx[1], cy[0], pw, ph};
    p.xmin = -0.5;
    p.xmax = vals.size() - 0.5;
    p.ymax = maxv(vals) * 1.2;
    p.frame("Replication, acks, idempotence, fsync", "6 partitions · batch 500", "", "records / s", krec);
    double band = pw / std::max<size_t>(1, vals.size());
    for (size_t i = 0; i < vals.size(); i++) {
      double bx = p.px(i) - band * 0.3;
      svg.bar(bx, band * 0.6, p.py(0), p.py(vals[i]), SERIES[0], true);
      svg.text(p.px(i), p.py(vals[i]) - 6, krec(vals[i]), 10.5, INK2, "middle");
      p.xtick(i, labels[i]);
    }
  }
  {  // batch size
    auto bs = sweep(rows, "batch", "batch");
    std::vector<double> xs, ys;
    for (auto* r : bs) {
      xs.push_back(r->get("batch").num());
      ys.push_back(r->get("records_per_sec").num());
    }
    Panel p{svg, cx[0], cy[1], pw, ph};
    p.xlog = true;
    p.xmin = xs.empty() ? 1 : xs.front() / 1.6;
    p.xmax = xs.empty() ? 10 : xs.back() * 1.6;
    p.ymax = maxv(ys) * 1.2;
    p.frame("Throughput vs producer batch size", "6 partitions · RF=3 · acks=all", "records per batch (log scale)",
            "records / s", krec);
    for (double v : xs) p.xtick(v, int_label(v));
    p.series(xs, ys, [](double v, size_t) { return v < 10000 ? fmt("%.1fk", v / 1000) : krec(v); });
  }
  {  // record size -> MB/s
    auto ss = sweep(rows, "record_size", "size");
    std::vector<double> xs, ys, rps;
    for (auto* r : ss) {
      xs.push_back(r->get("size").num());
      ys.push_back(r->get("mb_per_sec").num());
      rps.push_back(r->get("records_per_sec").num());
    }
    Panel p{svg, cx[1], cy[1], pw, ph};
    p.xlog = true;
    p.xmin = xs.empty() ? 1 : xs.front() / 1.8;
    p.xmax = xs.empty() ? 10 : xs.back() * 1.8;
    p.ymax = maxv(ys) * 1.35;
    p.frame("Bandwidth vs record size", "6 partitions · RF=3 · acks=all", "value size", "MB / s", int_label);
    for (double v : xs) p.xtick(v, int_label(v) + " B");
    p.series(xs, ys, [&](double v, size_t i) { return fmt("%.0f MB/s", v) + "\n" + krec(rps[i]) + " rec/s"; });
  }
  svg.save(svg_path);
  std::printf("wrote %s\n", svg_path.c_str());
}

void plot_recovery(const Json& rows, const std::string& svg_path) {
  std::map<int64_t, std::vector<const Json*>> by;
  for (size_t i = 0; i < rows.size(); i++)
    if (rows.at(i).has("total_ms")) by[rows.at(i).get("session_ms").i64()].push_back(&rows.at(i));
  if (by.empty()) throw std::runtime_error("no complete recovery trials");
  const char* keys[] = {"detection_ms", "election_ms", "catchup_ms"};
  const char* labels[] = {"detection (session timeout)", "election (Raft + broker learns)",
                          "catch-up (first committed write)"};

  std::vector<int64_t> sessions;
  std::vector<std::vector<double>> phase(3);
  std::vector<double> totals;
  for (auto& [s, trials] : by) {
    sessions.push_back(s);
    for (int k = 0; k < 3; k++) {
      std::vector<double> v;
      for (auto* t : trials) v.push_back(t->get(keys[k]).num());
      phase[k].push_back(median(v));
    }
    std::vector<double> tot;
    for (auto* t : trials) tot.push_back(t->get("total_ms").num());
    totals.push_back(median(tot));
  }
  double top = 0;
  for (size_t i = 0; i < sessions.size(); i++) top = std::max(top, phase[0][i] + phase[1][i] + phase[2][i]);

  Svg svg(820, 500);
  Panel p{svg, 95, 90, 690, 330};
  p.xmin = -0.5;
  p.xmax = sessions.size() - 0.5;
  p.ymax = top * 1.32;  // headroom for the legend row
  p.frame("Leader-failover recovery time",
          "median of " + std::to_string(by.begin()->second.size()) + " trials · SIGKILL the leader at 5000 rec/s",
          "broker session timeout (ms)", "ms from leader kill", int_label);
  double band = 690.0 / sessions.size();
  for (size_t i = 0; i < sessions.size(); i++) {
    double base = 0;
    double bx = p.px(i) - band * 0.275;
    for (int k = 0; k < 3; k++) {
      svg.bar(bx, band * 0.55, p.py(base), p.py(base + phase[k][i]), SERIES[k], k == 2);
      base += phase[k][i];
    }
    svg.text(p.px(i), p.py(base) - 7, fmt("%.2f s", totals[i] / 1000), 12, INK, "middle", "600");
    p.xtick(i, std::to_string(sessions[i]));
  }
  double lx = p.x - 52;  // legend row under the subtitle
  for (int k = 0; k < 3; k++) {
    svg.swatch(lx, p.y - 2, SERIES[k]);
    svg.text(lx + 18, p.y + 8, labels[k], 11, INK2);
    lx += 18 + 7.0 * std::char_traits<char>::length(labels[k]) + 22;
  }
  svg.save(svg_path);
  std::printf("wrote %s\n", svg_path.c_str());
}

}  // namespace elog::harness
