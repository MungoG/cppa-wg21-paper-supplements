# wg21-paper-supplements

Additional supplementary documents and files for reference by published WG21 papers.

## 2026-12-december

| Paper | Title | Supplement | Build Prerequisites |
|---|---|---|---|
| P4003R4 (and P4172R2) | A Minimal Coroutine Execution Model (and `counting_scope` sketch from ContextAwaitable for Coroutine-Native Byte-Oriented I/O) | [`p4003r4-context-awaitables.cpp`](2026-12-december/p4003r4-context-awaitables.cpp) | Standalone C++20 (optional C++23 with `NVIDIA/stdexec`) |
| P4014R3 | The Sender Sub-Language For Beginners | [`p4014r3-sender-sub-language.cpp`](2026-12-december/p4014r3-sender-sub-language.cpp) | C++23 with `NVIDIA/stdexec` (`main`, commit `208476fc` or later); CC0 1.0 Universal |
| P4089R2 | On the Diversity of Task Types: Why One `task` is Not Enough | [`p4089r2-task-diversity.cpp`](2026-12-december/p4089r2-task-diversity.cpp) | Standalone C++20 |
| P4286R0 | Why Coroutine Executors Have No Error Channel: From P2464R0 to C++26 | [`p4286r0-infallible-scheduling.cpp`](2026-12-december/p4286r0-infallible-scheduling.cpp) | Standalone C++20 |
| P4513R0 | One Continuation Handle at the Reactor Boundary | [`p4513r0-reactor-continuations.cpp`](2026-12-december/p4513r0-reactor-continuations.cpp) | Linux C++23 with `liburing`, `RobertLeahy/stdexec` (`jm_20261205`), Boost.Capy, and Boost.Corosio |

Build commands are documented at the top of each `.cpp` file.

## License

Unless an individual file header specifies otherwise, files in this repository are distributed under the Boost Software License, Version 1.0 (see [`LICENSE`](LICENSE)). Individual files may carry a separate dedication; in particular, `2026-12-december/p4014r3-sender-sub-language.cpp` is dedicated to the public domain under [CC0 1.0 Universal](https://creativecommons.org/publicdomain/zero/1.0/).
