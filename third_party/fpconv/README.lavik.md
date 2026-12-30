# fpconv

The C source, headers and Boost Software License 1.0 text are copied unchanged
from [Redis 7.2.17, deps/fpconv](https://github.com/redis/redis/tree/83937c51afb53e1c69661c8e1533e0e19b896fe1/deps/fpconv).

The RESP library uses the same decimal conversion as Redis for double replies
and Lua command arguments. Keep the source and cached powers together when
updating. The unrelated `third_party/lua/src/fpconv.c` handles JSON conversion.
