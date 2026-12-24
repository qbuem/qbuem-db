# For whoever works on qbuem-db

Drivers for databases on qbuem-stack. What each does for its users stands at the top of its header, and only
there. [llms.txt](llms.txt) has the rules for using them.

## Where things are

| | |
|---|---|
| `include/qbuem/db/` | the interface; `orm.hpp` and `migration/` are all in headers |
| `src/*_driver.cpp`, `src/redis_client.cpp` | the drivers |
| `src/detail/link.hpp`, `inbox.hpp` | what PostgreSQL and MySQL share: a connection, and what has come in |
| `src/detail/*_wire.hpp` | protocols, without any I/O: they are what is fuzzed |
| `tests/liar.hpp` | a server that sends anything |
| `tests/chaos_test.cpp` | a proxy that cuts connections |
| `tool/servers.sh` | the servers for the tests, in Docker |

## Rules

- English everywhere in the repository.
- Nothing may block a reactor: no name lookup, no disk, no lock that is held for long.
- A coroutine can be destroyed at any `co_await`. The connection must know then what is left to do:
  an answer to be skipped, a transaction to be undone. If it cannot, it is lost, not reused.
- Nothing from a server is trusted: lengths, numbers of columns, states. A wrong one loses the connection.
- An answer that did not come is `ConnectionLost`. Never send a statement again of which nobody knows whether
  it took effect.
- No allocation for each row. `bench/` counts them.
- Numbers in the README are measured, with the ones that are worse than those of others.

## Before a commit

```sh
eval "$(tool/servers.sh start)"
cmake -B build -DQBUEM_DB_WERROR=ON && cmake --build build -j && ctest --test-dir build
STACK=../qbuem-stack tool/check_headers.sh
STACK=../qbuem-stack tool/check_docs.py
STACK=../qbuem-stack tool/test_package.sh
CXX=clang++ STACK=../qbuem-stack fuzz/run_fuzz.sh
```

Also with `-DQBUEM_DB_SANITIZE=asan` and `=tsan`, and on Linux with `QBUEM_TEST_REACTOR=epoll` and `=io_uring`.

GCC 13 has an internal error if a list with strings, such as `std::vector<std::string>{"a"}`, stands in the same
expression as a `co_await`. Give it a name before.
