// Correctness checker: compares what producers had acknowledged with what is
// in the log and what consumers processed.
//
//   durability  every acknowledged record is in the log at exactly the
//               (partition, offset) it was acknowledged with       [dump]
//   key order   for every (producer, key), the first occurrences of its
//               records in the log appear in send order            [dump]
//   delivery    every acknowledged record was processed by some consumer
//               (at-least-once: duplicates allowed, loss is not)   [consumed]
//   no gaps     per partition, consumers processed every offset from 0 up
//               to the highest one they reached                    [consumed]
//   ownership   in every generation, no partition was assigned to two
//               consumers                                          [consumed]
//
// Input formats (written by the tools):
//   producer ack log  producer,id,topic (first line), then
//                     ack,seq,key,partition,offset,send_ms,ack_ms | fail,...
//   admin dump        header, then partition,offset,epoch,key,value
//                     (value = "<producer>:<key>:<seq>:<padding>")
//   consumer log      rec,id,gen,topic,p,off,key,seq,ts | assign,id,gen,t-p;t-p;...
#pragma once

#include <string>
#include <vector>

#include "harness/json.h"

namespace elog::harness {

// Returns the report (ordered fields, "ok" last). Prints it unless quiet.
Json check(const std::vector<std::string>& ack_logs, const std::string& dump,
           const std::vector<std::string>& consumer_logs, bool quiet = false);

}  // namespace elog::harness
