// elog-check: correctness checker (see harness/check.h for what it verifies).
//
//   elog-check --acks=a1.csv[,a2.csv] [--dump=dump.csv] [--consumed=c1.csv,c2.csv] [--json]
//
// Exit status 1 if any check fails.
#include <cstdio>
#include <exception>

#include "common/util.h"
#include "harness/check.h"

int main(int argc, char** argv) {
  elog::Flags flags(argc, argv);
  if (!flags.has("acks")) {
    std::fprintf(stderr, "usage: elog-check --acks=a1.csv[,a2.csv] [--dump=dump.csv] [--consumed=c1.csv,...] [--json]\n");
    return 2;
  }
  try {
    bool json = flags.has("json");
    auto r = elog::harness::check(elog::split(flags.get("acks"), ','), flags.get("dump"),
                                  elog::split(flags.get("consumed"), ','), json);
    if (json) std::printf("%s\n", r.dump().c_str());
    return r.get("ok").boolean() ? 0 : 1;
  } catch (const std::exception& e) {
    std::fprintf(stderr, "elog-check: %s\n", e.what());
    return 2;
  }
}
