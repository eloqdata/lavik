/*
 * Copyright (C) 2026 EloqData Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include <iostream>
#include <string>
#include <variant>

#include "lavik/db.h"

int main(int argc, char** argv) {
  if (argc != 2) {
    std::cerr << "Usage: embedded_example DATA_FILE\n";
    return 1;
  }
  auto db = lavik::DB::Open({.data_files = {argv[1]}});
  if (!db.ok()) {
    std::cerr << db.status() << '\n';
    return 1;
  }
  auto set = (*db)->Execute({"SET", "greeting", "hello"}, 3);
  if (!set.ok()) {
    std::cerr << set.status() << '\n';
    return 1;
  }
  if (auto* error = std::get_if<lavik::DBReply::Error>(&set->value)) {
    std::cerr << error->text << '\n';
    return 1;
  }
  auto get = (*db)->Execute({"GET", "greeting"}, 3);
  if (!get.ok()) {
    std::cerr << get.status() << '\n';
    return 1;
  }
  if (auto* value = std::get_if<std::string>(&get->value)) {
    std::cout << *value << '\n';
  } else {
    std::cerr << "GET did not return a string\n";
    return 1;
  }
  auto status = (*db)->Close();
  if (!status.ok()) {
    std::cerr << status << '\n';
    return 1;
  }
  return 0;
}
